use std::collections::BTreeMap;

use super::types::{Command, KvResponse, LogEntry, RaftRpc, Snapshot};

/// Standard IEEE 802.3 CRC32 checksum.
pub fn crc32(data: &[u8]) -> u32 {
    let mut crc = 0xffff_ffffu32;
    for &b in data {
        crc ^= b as u32;
        for _ in 0..8 {
            let mask = (crc & 1).wrapping_neg();
            crc = (crc >> 1) ^ (0xedb8_8320 & mask);
        }
    }
    !crc
}

pub struct Writer {
    buf: Vec<u8>,
}

impl Writer {
    pub fn new() -> Self {
        Self { buf: Vec::new() }
    }

    pub fn into_bytes(self) -> Vec<u8> {
        self.buf
    }

    pub fn write_u8(&mut self, v: u8) {
        self.buf.push(v);
    }

    pub fn write_bool(&mut self, v: bool) {
        self.write_u8(if v { 1 } else { 0 });
    }

    pub fn write_u32(&mut self, v: u32) {
        self.buf.extend_from_slice(&v.to_le_bytes());
    }

    pub fn write_u64(&mut self, v: u64) {
        self.buf.extend_from_slice(&v.to_le_bytes());
    }

    pub fn write_str(&mut self, s: &str) {
        let bytes = s.as_bytes();
        self.write_u32(bytes.len() as u32);
        self.buf.extend_from_slice(bytes);
    }

    pub fn write_opt_u64(&mut self, v: Option<u64>) {
        match v {
            Some(x) => {
                self.write_u8(1);
                self.write_u64(x);
            }
            None => self.write_u8(0),
        }
    }
}

pub struct Reader<'a> {
    buf: &'a [u8],
    pos: usize,
}

impl<'a> Reader<'a> {
    pub fn new(buf: &'a [u8]) -> Self {
        Self { buf, pos: 0 }
    }

    pub fn remaining(&self) -> usize {
        self.buf.len().saturating_sub(self.pos)
    }

    pub fn read_u8(&mut self) -> Result<u8, String> {
        if self.pos >= self.buf.len() {
            return Err("unexpected EOF".into());
        }
        let v = self.buf[self.pos];
        self.pos += 1;
        Ok(v)
    }

    pub fn read_bool(&mut self) -> Result<bool, String> {
        Ok(self.read_u8()? != 0)
    }

    pub fn read_u32(&mut self) -> Result<u32, String> {
        if self.pos + 4 > self.buf.len() {
            return Err("unexpected EOF reading u32".into());
        }
        let v = u32::from_le_bytes(self.buf[self.pos..self.pos + 4].try_into().unwrap());
        self.pos += 4;
        Ok(v)
    }

    pub fn read_u64(&mut self) -> Result<u64, String> {
        if self.pos + 8 > self.buf.len() {
            return Err("unexpected EOF reading u64".into());
        }
        let v = u64::from_le_bytes(self.buf[self.pos..self.pos + 8].try_into().unwrap());
        self.pos += 8;
        Ok(v)
    }

    pub fn read_str(&mut self) -> Result<String, String> {
        let len = self.read_u32()? as usize;
        if self.pos + len > self.buf.len() {
            return Err("unexpected EOF reading str".into());
        }
        let s = std::str::from_utf8(&self.buf[self.pos..self.pos + len])
            .map_err(|_| "invalid utf8".to_string())?
            .to_string();
        self.pos += len;
        Ok(s)
    }

    pub fn read_opt_u64(&mut self) -> Result<Option<u64>, String> {
        if self.read_u8()? == 0 {
            Ok(None)
        } else {
            Ok(Some(self.read_u64()?))
        }
    }
}

pub fn encode_command(w: &mut Writer, cmd: &Command) {
    match cmd {
        Command::Noop => w.write_u8(0),
        Command::Put {
            key,
            value,
            session_id,
            seq_num,
        } => {
            w.write_u8(1);
            w.write_str(key);
            w.write_str(value);
            w.write_u64(*session_id);
            w.write_u64(*seq_num);
        }
        Command::Delete {
            key,
            session_id,
            seq_num,
        } => {
            w.write_u8(2);
            w.write_str(key);
            w.write_u64(*session_id);
            w.write_u64(*seq_num);
        }
        Command::AddNode { node_id } => {
            w.write_u8(3);
            w.write_u64(*node_id);
        }
        Command::RemoveNode { node_id } => {
            w.write_u8(4);
            w.write_u64(*node_id);
        }
    }
}

pub fn decode_command(r: &mut Reader) -> Result<Command, String> {
    match r.read_u8()? {
        0 => Ok(Command::Noop),
        1 => Ok(Command::Put {
            key: r.read_str()?,
            value: r.read_str()?,
            session_id: r.read_u64()?,
            seq_num: r.read_u64()?,
        }),
        2 => Ok(Command::Delete {
            key: r.read_str()?,
            session_id: r.read_u64()?,
            seq_num: r.read_u64()?,
        }),
        3 => Ok(Command::AddNode {
            node_id: r.read_u64()?,
        }),
        4 => Ok(Command::RemoveNode {
            node_id: r.read_u64()?,
        }),
        t => Err(format!("unknown command tag {t}")),
    }
}

pub fn encode_entry(w: &mut Writer, e: &LogEntry) {
    w.write_u64(e.term);
    w.write_u64(e.index);
    encode_command(w, &e.command);
}

pub fn decode_entry(r: &mut Reader) -> Result<LogEntry, String> {
    let term = r.read_u64()?;
    let index = r.read_u64()?;
    let command = decode_command(r)?;
    Ok(LogEntry {
        term,
        index,
        command,
    })
}

pub fn encode_kv_response(w: &mut Writer, resp: &KvResponse) {
    match resp {
        KvResponse::Ok => w.write_u8(0),
        KvResponse::Value(v) => {
            w.write_u8(1);
            match v {
                Some(s) => {
                    w.write_u8(1);
                    w.write_str(s);
                }
                None => w.write_u8(0),
            }
        }
        KvResponse::NotLeader { leader_hint } => {
            w.write_u8(2);
            w.write_opt_u64(*leader_hint);
        }
        KvResponse::ConfigChangeInProgress => w.write_u8(3),
        KvResponse::Error(e) => {
            w.write_u8(4);
            w.write_str(e);
        }
    }
}

pub fn decode_kv_response(r: &mut Reader) -> Result<KvResponse, String> {
    match r.read_u8()? {
        0 => Ok(KvResponse::Ok),
        1 => {
            let v = if r.read_u8()? == 1 {
                Some(r.read_str()?)
            } else {
                None
            };
            Ok(KvResponse::Value(v))
        }
        2 => Ok(KvResponse::NotLeader {
            leader_hint: r.read_opt_u64()?,
        }),
        3 => Ok(KvResponse::ConfigChangeInProgress),
        4 => Ok(KvResponse::Error(r.read_str()?)),
        t => Err(format!("unknown KvResponse tag {t}")),
    }
}

pub fn encode_snapshot(w: &mut Writer, snap: &Snapshot) {
    w.write_u64(snap.last_included_index);
    w.write_u64(snap.last_included_term);
    w.write_u32(snap.peers.len() as u32);
    for &p in &snap.peers {
        w.write_u64(p);
    }
    w.write_u32(snap.kv.len() as u32);
    for (k, v) in &snap.kv {
        w.write_str(k);
        w.write_str(v);
    }
    w.write_u32(snap.sessions.len() as u32);
    for (&sid, (seq, resp)) in &snap.sessions {
        w.write_u64(sid);
        w.write_u64(*seq);
        encode_kv_response(w, resp);
    }
}

pub fn decode_snapshot(r: &mut Reader) -> Result<Snapshot, String> {
    let last_included_index = r.read_u64()?;
    let last_included_term = r.read_u64()?;
    let peer_count = r.read_u32()? as usize;
    let mut peers = Vec::with_capacity(peer_count);
    for _ in 0..peer_count {
        peers.push(r.read_u64()?);
    }
    let kv_count = r.read_u32()? as usize;
    let mut kv = BTreeMap::new();
    for _ in 0..kv_count {
        let k = r.read_str()?;
        let v = r.read_str()?;
        kv.insert(k, v);
    }
    let sess_count = r.read_u32()? as usize;
    let mut sessions = BTreeMap::new();
    for _ in 0..sess_count {
        let sid = r.read_u64()?;
        let seq = r.read_u64()?;
        let resp = decode_kv_response(r)?;
        sessions.insert(sid, (seq, resp));
    }
    Ok(Snapshot {
        last_included_index,
        last_included_term,
        peers,
        kv,
        sessions,
    })
}

pub fn encode_rpc(rpc: &RaftRpc) -> Vec<u8> {
    let mut w = Writer::new();
    match rpc {
        RaftRpc::RequestVote {
            term,
            candidate_id,
            last_log_index,
            last_log_term,
        } => {
            w.write_u8(1);
            w.write_u64(*term);
            w.write_u64(*candidate_id);
            w.write_u64(*last_log_index);
            w.write_u64(*last_log_term);
        }
        RaftRpc::RequestVoteResponse { term, vote_granted } => {
            w.write_u8(2);
            w.write_u64(*term);
            w.write_bool(*vote_granted);
        }
        RaftRpc::AppendEntries {
            term,
            leader_id,
            prev_log_index,
            prev_log_term,
            entries,
            leader_commit,
            heartbeat_seq,
        } => {
            w.write_u8(3);
            w.write_u64(*term);
            w.write_u64(*leader_id);
            w.write_u64(*prev_log_index);
            w.write_u64(*prev_log_term);
            w.write_u32(entries.len() as u32);
            for e in entries {
                encode_entry(&mut w, e);
            }
            w.write_u64(*leader_commit);
            w.write_u64(*heartbeat_seq);
        }
        RaftRpc::AppendEntriesResponse {
            term,
            success,
            match_index,
            conflict_term,
            conflict_index,
            heartbeat_seq,
        } => {
            w.write_u8(4);
            w.write_u64(*term);
            w.write_bool(*success);
            w.write_u64(*match_index);
            w.write_opt_u64(*conflict_term);
            w.write_u64(*conflict_index);
            w.write_u64(*heartbeat_seq);
        }
        RaftRpc::InstallSnapshot {
            term,
            leader_id,
            snapshot,
        } => {
            w.write_u8(5);
            w.write_u64(*term);
            w.write_u64(*leader_id);
            encode_snapshot(&mut w, snapshot);
        }
        RaftRpc::InstallSnapshotResponse {
            term,
            last_included_index,
        } => {
            w.write_u8(6);
            w.write_u64(*term);
            w.write_u64(*last_included_index);
        }
    }
    w.into_bytes()
}

pub fn decode_rpc(bytes: &[u8]) -> Result<RaftRpc, String> {
    let mut r = Reader::new(bytes);
    match r.read_u8()? {
        1 => Ok(RaftRpc::RequestVote {
            term: r.read_u64()?,
            candidate_id: r.read_u64()?,
            last_log_index: r.read_u64()?,
            last_log_term: r.read_u64()?,
        }),
        2 => Ok(RaftRpc::RequestVoteResponse {
            term: r.read_u64()?,
            vote_granted: r.read_bool()?,
        }),
        3 => {
            let term = r.read_u64()?;
            let leader_id = r.read_u64()?;
            let prev_log_index = r.read_u64()?;
            let prev_log_term = r.read_u64()?;
            let count = r.read_u32()? as usize;
            let mut entries = Vec::with_capacity(count);
            for _ in 0..count {
                entries.push(decode_entry(&mut r)?);
            }
            let leader_commit = r.read_u64()?;
            let heartbeat_seq = r.read_u64()?;
            Ok(RaftRpc::AppendEntries {
                term,
                leader_id,
                prev_log_index,
                prev_log_term,
                entries,
                leader_commit,
                heartbeat_seq,
            })
        }
        4 => Ok(RaftRpc::AppendEntriesResponse {
            term: r.read_u64()?,
            success: r.read_bool()?,
            match_index: r.read_u64()?,
            conflict_term: r.read_opt_u64()?,
            conflict_index: r.read_u64()?,
            heartbeat_seq: r.read_u64()?,
        }),
        5 => Ok(RaftRpc::InstallSnapshot {
            term: r.read_u64()?,
            leader_id: r.read_u64()?,
            snapshot: decode_snapshot(&mut r)?,
        }),
        6 => Ok(RaftRpc::InstallSnapshotResponse {
            term: r.read_u64()?,
            last_included_index: r.read_u64()?,
        }),
        t => Err(format!("unknown RPC tag {t}")),
    }
}
