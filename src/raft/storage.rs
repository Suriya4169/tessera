use crate::env::{Disk, DiskError, NodeId};

use super::bugs::BugFlags;
use super::net_codec::{
    crc32, decode_entry, decode_snapshot, encode_entry, encode_snapshot, Reader, Writer,
};
use super::types::{LogEntry, Snapshot, Term};

const META_FILE: &str = "raft_meta.dat";
const META_TMP: &str = "raft_meta.tmp";
const WAL_FILE: &str = "raft_wal.log";
const SNAP_FILE: &str = "raft_snap.dat";
const SNAP_TMP: &str = "raft_snap.tmp";

#[derive(Debug, Clone, Default)]
pub struct PersistentState {
    pub current_term: Term,
    pub voted_for: Option<NodeId>,
    pub entries: Vec<LogEntry>,
    pub snapshot: Option<Snapshot>,
}

/// Manages durable Raft state (metadata, WAL entries, and snapshots) over the `Disk` trait.
/// All records are protected by CRC32 checksums so torn writes or bit flips are detected on recovery.
pub struct RaftStorage<D: Disk> {
    pub disk: D,
}

impl<D: Disk> RaftStorage<D> {
    pub fn new(disk: D) -> Self {
        Self { disk }
    }

    pub fn load(&mut self) -> Result<PersistentState, DiskError> {
        let mut state = PersistentState::default();

        if self.disk.exists(META_FILE) {
            let raw = self.disk.read_all(META_FILE)?;
            if raw.len() >= 13 {
                let expected_crc = u32::from_le_bytes(raw[0..4].try_into().unwrap());
                let body = &raw[4..];
                if crc32(body) == expected_crc {
                    let mut r = Reader::new(body);
                    if let (Ok(term), Ok(vf)) = (r.read_u64(), r.read_opt_u64()) {
                        state.current_term = term;
                        state.voted_for = vf;
                    }
                }
            }
        }

        if self.disk.exists(SNAP_FILE) {
            let raw = self.disk.read_all(SNAP_FILE)?;
            if raw.len() >= 4 {
                let expected_crc = u32::from_le_bytes(raw[0..4].try_into().unwrap());
                let body = &raw[4..];
                if crc32(body) == expected_crc {
                    let mut r = Reader::new(body);
                    if let Ok(snap) = decode_snapshot(&mut r) {
                        state.snapshot = Some(snap);
                    }
                }
            }
        }

        if self.disk.exists(WAL_FILE) {
            let raw = self.disk.read_all(WAL_FILE)?;
            let mut pos = 0usize;
            let mut valid_len = 0usize;
            while pos + 8 <= raw.len() {
                let len = u32::from_le_bytes(raw[pos..pos + 4].try_into().unwrap()) as usize;
                let expected_crc =
                    u32::from_le_bytes(raw[pos + 4..pos + 8].try_into().unwrap());
                if pos + 8 + len > raw.len() {
                    // Torn write at tail: stop and truncate to last valid record.
                    break;
                }
                let body = &raw[pos + 8..pos + 8 + len];
                if crc32(body) != expected_crc {
                    // Corrupted/torn tail record: stop here.
                    break;
                }
                let mut r = Reader::new(body);
                match decode_entry(&mut r) {
                    Ok(entry) => {
                        state.entries.push(entry);
                        pos += 8 + len;
                        valid_len = pos;
                    }
                    Err(_) => break,
                }
            }
            if valid_len < raw.len() {
                let _ = self.disk.truncate(WAL_FILE, valid_len as u64);
                let _ = self.disk.fsync(WAL_FILE);
            }
        }

        Ok(state)
    }

    pub fn save_meta(
        &mut self,
        current_term: Term,
        voted_for: Option<NodeId>,
        bugs: &BugFlags,
    ) -> Result<(), DiskError> {
        let mut w = Writer::new();
        w.write_u64(current_term);
        w.write_opt_u64(voted_for);
        let body = w.into_bytes();
        let checksum = crc32(&body);

        let mut frame = Vec::with_capacity(4 + body.len());
        frame.extend_from_slice(&checksum.to_le_bytes());
        frame.extend_from_slice(&body);

        if bugs.skip_fsync {
            // Write directly without fsyncing (vulnerable to crash loss).
            self.disk.write_at(META_FILE, 0, &frame)?;
            self.disk.truncate(META_FILE, frame.len() as u64)?;
            return Ok(());
        }

        self.disk.write_at(META_TMP, 0, &frame)?;
        self.disk.truncate(META_TMP, frame.len() as u64)?;
        self.disk.fsync(META_TMP)?;
        self.disk.atomic_rename(META_TMP, META_FILE)?;
        Ok(())
    }

    pub fn append_entries(&mut self, entries: &[LogEntry], bugs: &BugFlags) -> Result<(), DiskError> {
        if entries.is_empty() {
            return Ok(());
        }
        let mut batch = Vec::new();
        for e in entries {
            let mut w = Writer::new();
            encode_entry(&mut w, e);
            let body = w.into_bytes();
            let checksum = crc32(&body);
            batch.extend_from_slice(&(body.len() as u32).to_le_bytes());
            batch.extend_from_slice(&checksum.to_le_bytes());
            batch.extend_from_slice(&body);
        }
        self.disk.append(WAL_FILE, &batch)?;
        if !bugs.skip_fsync {
            self.disk.fsync(WAL_FILE)?;
        }
        Ok(())
    }

    pub fn rewrite_wal(&mut self, entries: &[LogEntry], bugs: &BugFlags) -> Result<(), DiskError> {
        let mut batch = Vec::new();
        for e in entries {
            let mut w = Writer::new();
            encode_entry(&mut w, e);
            let body = w.into_bytes();
            let checksum = crc32(&body);
            batch.extend_from_slice(&(body.len() as u32).to_le_bytes());
            batch.extend_from_slice(&checksum.to_le_bytes());
            batch.extend_from_slice(&body);
        }
        self.disk.write_at(WAL_FILE, 0, &batch)?;
        self.disk.truncate(WAL_FILE, batch.len() as u64)?;
        if !bugs.skip_fsync {
            self.disk.fsync(WAL_FILE)?;
        }
        Ok(())
    }

    pub fn save_snapshot(&mut self, snap: &Snapshot, bugs: &BugFlags) -> Result<(), DiskError> {
        let mut w = Writer::new();
        encode_snapshot(&mut w, snap);
        let body = w.into_bytes();
        let checksum = crc32(&body);
        let mut frame = Vec::with_capacity(4 + body.len());
        frame.extend_from_slice(&checksum.to_le_bytes());
        frame.extend_from_slice(&body);

        if bugs.skip_fsync {
            self.disk.write_at(SNAP_FILE, 0, &frame)?;
            self.disk.truncate(SNAP_FILE, frame.len() as u64)?;
            return Ok(());
        }

        self.disk.write_at(SNAP_TMP, 0, &frame)?;
        self.disk.truncate(SNAP_TMP, frame.len() as u64)?;
        self.disk.fsync(SNAP_TMP)?;
        self.disk.atomic_rename(SNAP_TMP, SNAP_FILE)?;
        Ok(())
    }
}
