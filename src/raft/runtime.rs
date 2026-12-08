use std::collections::HashMap;
use std::io::{BufRead, BufReader, Write};
use std::net::TcpListener;
use std::path::PathBuf;
use std::sync::{mpsc, Arc, Mutex};
use std::thread;
use std::time::Duration;

use crate::env::real::{RealClock, RealDisk, RealRng, TcpNetwork};
use crate::env::NodeId;

use super::bugs::BugFlags;
use super::node::RaftNode;
use super::types::{ClientOpKind, ClientRequest, KvResponse};

/// Runs a production Raft node over `TcpNetwork` + `RealDisk` + `RealClock` + `RealRng`,
/// plus a simple line-oriented TCP client protocol (`PUT k v sid seq`, `GET k`, `DEL k sid seq`).
pub fn run_tcp_node(
    id: NodeId,
    raft_listen_addr: &str,
    client_listen_addr: &str,
    peers: HashMap<NodeId, String>,
    data_dir: PathBuf,
    bugs: BugFlags,
) -> std::io::Result<()> {
    let (rpc_tx, rpc_rx) = mpsc::channel::<(NodeId, Vec<u8>)>();
    let (client_tx, client_rx) = mpsc::channel::<(ClientRequest, mpsc::Sender<KvResponse>)>();

    let peer_ids: Vec<NodeId> = peers.keys().copied().collect();
    let net = TcpNetwork::bind_and_start(raft_listen_addr, peers, rpc_tx)?;
    let disk = RealDisk::new(data_dir).map_err(|e| std::io::Error::new(std::io::ErrorKind::Other, e))?;
    let clock = RealClock::new();
    let rng = RealRng::new();

    let mut node = RaftNode::new(id, peer_ids, disk, clock, rng, bugs);

    // Client TCP server
    let client_listener = TcpListener::bind(client_listen_addr)?;
    let next_op_id = Arc::new(Mutex::new(1u64));
    thread::spawn(move || {
        for stream in client_listener.incoming().flatten() {
            let ctx = client_tx.clone();
            let op_counter = Arc::clone(&next_op_id);
            thread::spawn(move || {
                let mut writer = match stream.try_clone() {
                    Ok(s) => s,
                    Err(_) => return,
                };
                let reader = BufReader::new(stream);
                for line in reader.lines().flatten() {
                    let parts: Vec<&str> = line.split_whitespace().collect();
                    if parts.is_empty() {
                        continue;
                    }
                    let op_id = {
                        let mut g = op_counter.lock().unwrap();
                        let v = *g;
                        *g += 1;
                        v
                    };
                    let kind = match parts[0].to_uppercase().as_str() {
                        "PUT" if parts.len() >= 3 => {
                            let sid = parts.get(3).and_then(|s| s.parse().ok()).unwrap_or(op_id);
                            let seq = parts.get(4).and_then(|s| s.parse().ok()).unwrap_or(1);
                            ClientOpKind::Put {
                                key: parts[1].to_string(),
                                value: parts[2].to_string(),
                                session_id: sid,
                                seq_num: seq,
                            }
                        }
                        "GET" if parts.len() >= 2 => ClientOpKind::Get {
                            key: parts[1].to_string(),
                        },
                        "DEL" if parts.len() >= 2 => {
                            let sid = parts.get(2).and_then(|s| s.parse().ok()).unwrap_or(op_id);
                            let seq = parts.get(3).and_then(|s| s.parse().ok()).unwrap_or(1);
                            ClientOpKind::Delete {
                                key: parts[1].to_string(),
                                session_id: sid,
                                seq_num: seq,
                            }
                        }
                        _ => {
                            let _ = writeln!(writer, "ERR invalid_command");
                            continue;
                        }
                    };
                    let (resp_tx, resp_rx) = mpsc::channel();
                    if ctx.send((ClientRequest { op_id, kind }, resp_tx)).is_err() {
                        break;
                    }
                    match resp_rx.recv_timeout(Duration::from_secs(5)) {
                        Ok(KvResponse::Ok) => {
                            let _ = writeln!(writer, "OK");
                        }
                        Ok(KvResponse::Value(Some(v))) => {
                            let _ = writeln!(writer, "VALUE {v}");
                        }
                        Ok(KvResponse::Value(None)) => {
                            let _ = writeln!(writer, "NOT_FOUND");
                        }
                        Ok(KvResponse::NotLeader { leader_hint }) => {
                            let _ = writeln!(writer, "NOT_LEADER {:?}", leader_hint);
                        }
                        Ok(KvResponse::ConfigChangeInProgress) => {
                            let _ = writeln!(writer, "BUSY");
                        }
                        Ok(KvResponse::Error(e)) => {
                            let _ = writeln!(writer, "ERR {e}");
                        }
                        Err(_) => {
                            let _ = writeln!(writer, "TIMEOUT");
                        }
                    }
                }
            });
        }
    });

    let mut waiters: HashMap<u64, mpsc::Sender<KvResponse>> = HashMap::new();
    loop {
        while let Ok((from, payload)) = rpc_rx.try_recv() {
            node.on_message(from, &payload, &net);
        }
        while let Ok((req, resp_tx)) = client_rx.try_recv() {
            waiters.insert(req.op_id, resp_tx);
            node.on_client_request(req, &net);
        }
        node.tick(&net);
        for comp in node.drain_completions() {
            if let Some(tx) = waiters.remove(&comp.op_id) {
                let _ = tx.send(comp.response);
            }
        }
        thread::sleep(Duration::from_millis(2));
    }
}
