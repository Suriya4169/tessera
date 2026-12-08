use std::collections::BTreeMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

use tessera::env::sim::{DiskFaultConfig, SimClock, SimDisk, SimOutbox, SimRng};
use tessera::env::Disk;
use tessera::raft::bugs::BugFlags;
use tessera::raft::node::RaftNode;
use tessera::raft::types::{ClientOpKind, ClientRequest, KvResponse, Role};

fn make_cluster(
    n: u64,
    seed: u64,
) -> (
    Arc<AtomicU64>,
    BTreeMap<u64, RaftNode<SimDisk, SimClock, SimRng>>,
    SimOutbox,
) {
    let global_ns = Arc::new(AtomicU64::new(0));
    let root_rng = SimRng::new(seed);
    let peers: Vec<u64> = (1..=n).collect();
    let mut nodes = BTreeMap::new();
    for &id in &peers {
        let disk = SimDisk::new(DiskFaultConfig::default());
        let clock = SimClock::new(Arc::clone(&global_ns));
        let rng = root_rng.derive(id);
        nodes.insert(
            id,
            RaftNode::new(id, peers.clone(), disk, clock, rng, BugFlags::default()),
        );
    }
    (global_ns, nodes, SimOutbox::new())
}

fn step_cluster(
    global_ns: &Arc<AtomicU64>,
    nodes: &mut BTreeMap<u64, RaftNode<SimDisk, SimClock, SimRng>>,
    outbox: &SimOutbox,
    ticks: u64,
    step_ns: u64,
) {
    for _ in 0..ticks {
        let t = global_ns.fetch_add(step_ns, Ordering::Relaxed) + step_ns;
        let _ = t;
        for node in nodes.values_mut() {
            node.tick(outbox);
        }
        for (from, to, payload) in outbox.drain() {
            if let Some(target) = nodes.get_mut(&to) {
                target.on_message(from, &payload, outbox);
            }
        }
    }
}

fn find_leader(nodes: &BTreeMap<u64, RaftNode<SimDisk, SimClock, SimRng>>) -> Option<u64> {
    nodes
        .iter()
        .find(|(_, n)| n.role == Role::Leader)
        .map(|(&id, _)| id)
}

#[test]
fn raft_election_replication_and_read_index() {
    let (global_ns, mut nodes, outbox) = make_cluster(3, 101);
    step_cluster(&global_ns, &mut nodes, &outbox, 50, 10_000_000);
    let leader = find_leader(&nodes).expect("cluster should elect a leader");

    // Put k1=v1
    nodes.get_mut(&leader).unwrap().on_client_request(
        ClientRequest {
            op_id: 1,
            kind: ClientOpKind::Put {
                key: "k1".into(),
                value: "v1".into(),
                session_id: 1,
                seq_num: 1,
            },
        },
        &outbox,
    );
    step_cluster(&global_ns, &mut nodes, &outbox, 10, 10_000_000);
    let comps = nodes.get_mut(&leader).unwrap().drain_completions();
    assert!(comps.iter().any(|c| c.op_id == 1 && c.response == KvResponse::Ok));

    // Duplicate retry with same session_id & seq_num should return cached Ok without re-mutating
    nodes.get_mut(&leader).unwrap().on_client_request(
        ClientRequest {
            op_id: 2,
            kind: ClientOpKind::Put {
                key: "k1".into(),
                value: "v1_should_be_ignored".into(),
                session_id: 1,
                seq_num: 1,
            },
        },
        &outbox,
    );
    step_cluster(&global_ns, &mut nodes, &outbox, 10, 10_000_000);
    let comps2 = nodes.get_mut(&leader).unwrap().drain_completions();
    assert!(comps2.iter().any(|c| c.op_id == 2 && c.response == KvResponse::Ok));

    // ReadIndex Get k1 -> must return "v1"
    nodes.get_mut(&leader).unwrap().on_client_request(
        ClientRequest {
            op_id: 3,
            kind: ClientOpKind::Get { key: "k1".into() },
        },
        &outbox,
    );
    step_cluster(&global_ns, &mut nodes, &outbox, 10, 10_000_000);
    let comps3 = nodes.get_mut(&leader).unwrap().drain_completions();
    assert!(comps3
        .iter()
        .any(|c| c.op_id == 3 && c.response == KvResponse::Value(Some("v1".into()))));
}

#[test]
fn raft_snapshot_compaction_and_membership_change() {
    let (global_ns, mut nodes, outbox) = make_cluster(3, 202);
    for n in nodes.values_mut() {
        n.snapshot_threshold = 10;
    }
    step_cluster(&global_ns, &mut nodes, &outbox, 50, 10_000_000);
    let leader = find_leader(&nodes).expect("leader");

    for i in 1..=25u64 {
        nodes.get_mut(&leader).unwrap().on_client_request(
            ClientRequest {
                op_id: i,
                kind: ClientOpKind::Put {
                    key: format!("key{i}"),
                    value: format!("val{i}"),
                    session_id: 99,
                    seq_num: i,
                },
            },
            &outbox,
        );
        step_cluster(&global_ns, &mut nodes, &outbox, 4, 10_000_000);
    }
    assert!(
        nodes.get(&leader).unwrap().snapshot_index >= 20,
        "leader should have compacted log into a snapshot"
    );

    // Add node 4 via single-server membership change
    let disk4 = SimDisk::new(DiskFaultConfig::default());
    let clock4 = SimClock::new(Arc::clone(&global_ns));
    let rng4 = SimRng::new(202).derive(4);
    nodes.insert(
        4,
        RaftNode::new(4, vec![1, 2, 3, 4], disk4, clock4, rng4, BugFlags::default()),
    );

    nodes.get_mut(&leader).unwrap().on_client_request(
        ClientRequest {
            op_id: 100,
            kind: ClientOpKind::AddNode { node_id: 4 },
        },
        &outbox,
    );
    step_cluster(&global_ns, &mut nodes, &outbox, 40, 10_000_000);

    assert!(nodes.get(&4).unwrap().peers.contains(&4));
    assert_eq!(
        nodes.get(&4).unwrap().kv.get("key25"),
        Some("val25".to_string()),
        "new node 4 should catch up via InstallSnapshot + AppendEntries"
    );
}

#[test]
fn raft_wal_recovers_from_torn_tail_write() {
    let (global_ns, mut nodes, outbox) = make_cluster(3, 303);
    step_cluster(&global_ns, &mut nodes, &outbox, 50, 10_000_000);
    let leader = find_leader(&nodes).expect("leader");

    nodes.get_mut(&leader).unwrap().on_client_request(
        ClientRequest {
            op_id: 1,
            kind: ClientOpKind::Put {
                key: "a".into(),
                value: "1".into(),
                session_id: 1,
                seq_num: 1,
            },
        },
        &outbox,
    );
    step_cluster(&global_ns, &mut nodes, &outbox, 10, 10_000_000);

    // Append garbage (simulating a torn tail write) to follower's WAL and recover
    let follower_id = if leader == 1 { 2 } else { 1 };
    let follower = nodes.get_mut(&follower_id).unwrap();
    follower
        .storage
        .disk
        .append("raft_wal.log", &[0xde, 0xad, 0xbe, 0xef, 0x01])
        .unwrap();
    follower.storage.disk.fsync("raft_wal.log").unwrap();
    follower.recover();
    assert!(follower.last_log_index() >= 1);
}
