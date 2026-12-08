use std::collections::HashMap;
use std::fs::{self, OpenOptions};
use std::io::{Read, Seek, SeekFrom, Write};
use std::net::{TcpListener, TcpStream, ToSocketAddrs};
use std::path::PathBuf;
use std::sync::{mpsc, Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use super::{Clock, Disk, DiskError, Network, NodeId, Rng, SimTime};

/// Production monotonic clock anchored at creation time.
#[derive(Debug, Clone)]
pub struct RealClock {
    start: Instant,
}

impl RealClock {
    pub fn new() -> Self {
        Self {
            start: Instant::now(),
        }
    }
}

impl Default for RealClock {
    fn default() -> Self {
        Self::new()
    }
}

impl Clock for RealClock {
    fn now_ns(&self) -> SimTime {
        self.start.elapsed().as_nanos() as u64
    }

    fn sleep_ns(&self, duration_ns: u64) {
        thread::sleep(Duration::from_nanos(duration_ns));
    }
}

/// Production RNG seeded from OS time + address-space entropy.
#[derive(Debug, Clone)]
pub struct RealRng {
    inner: super::sim::SimRng,
}

impl RealRng {
    pub fn new() -> Self {
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| d.as_nanos() as u64)
            .unwrap_or(0x1234_5678_9abc_def0);
        let stack_var = 0u64;
        let addr = (&stack_var as *const u64) as u64;
        let tid = format!("{:?}", thread::current().id());
        let mut hash = nanos ^ addr.rotate_left(17);
        for b in tid.bytes() {
            hash = hash.wrapping_mul(0x1000_0000_01b3) ^ (b as u64);
        }
        Self {
            inner: super::sim::SimRng::new(hash),
        }
    }
}

impl Default for RealRng {
    fn default() -> Self {
        Self::new()
    }
}

impl Rng for RealRng {
    fn next_u64(&mut self) -> u64 {
        self.inner.next_u64()
    }
}

/// Production filesystem-backed disk rooted at `base_dir`.
#[derive(Debug, Clone)]
pub struct RealDisk {
    base_dir: PathBuf,
}

impl RealDisk {
    pub fn new(base_dir: impl Into<PathBuf>) -> Result<Self, DiskError> {
        let base_dir = base_dir.into();
        fs::create_dir_all(&base_dir).map_err(|e| DiskError::Io(e.to_string()))?;
        Ok(Self { base_dir })
    }

    fn path_for(&self, file: &str) -> PathBuf {
        self.base_dir.join(file)
    }
}

impl Disk for RealDisk {
    fn write_at(&mut self, file: &str, offset: u64, data: &[u8]) -> Result<(), DiskError> {
        let path = self.path_for(file);
        if let Some(parent) = path.parent() {
            fs::create_dir_all(parent).map_err(|e| DiskError::Io(e.to_string()))?;
        }
        let mut f = OpenOptions::new()
            .create(true)
            .read(true)
            .write(true)
            .open(&path)
            .map_err(|e| DiskError::Io(e.to_string()))?;
        f.seek(SeekFrom::Start(offset))
            .map_err(|e| DiskError::Io(e.to_string()))?;
        f.write_all(data).map_err(|e| DiskError::Io(e.to_string()))?;
        Ok(())
    }

    fn append(&mut self, file: &str, data: &[u8]) -> Result<u64, DiskError> {
        let path = self.path_for(file);
        if let Some(parent) = path.parent() {
            fs::create_dir_all(parent).map_err(|e| DiskError::Io(e.to_string()))?;
        }
        let mut f = OpenOptions::new()
            .create(true)
            .append(true)
            .open(&path)
            .map_err(|e| DiskError::Io(e.to_string()))?;
        let offset = f
            .metadata()
            .map_err(|e| DiskError::Io(e.to_string()))?
            .len();
        f.write_all(data).map_err(|e| DiskError::Io(e.to_string()))?;
        Ok(offset)
    }

    fn read_all(&self, file: &str) -> Result<Vec<u8>, DiskError> {
        let path = self.path_for(file);
        fs::read(&path).map_err(|e| {
            if e.kind() == std::io::ErrorKind::NotFound {
                DiskError::NotFound(file.to_string())
            } else {
                DiskError::Io(e.to_string())
            }
        })
    }

    fn fsync(&mut self, file: &str) -> Result<(), DiskError> {
        let path = self.path_for(file);
        let f = OpenOptions::new()
            .read(true)
            .write(true)
            .open(&path)
            .map_err(|e| DiskError::Io(e.to_string()))?;
        f.sync_all().map_err(|e| DiskError::Io(e.to_string()))
    }

    fn truncate(&mut self, file: &str, len: u64) -> Result<(), DiskError> {
        let path = self.path_for(file);
        let f = OpenOptions::new()
            .write(true)
            .open(&path)
            .map_err(|e| DiskError::Io(e.to_string()))?;
        f.set_len(len).map_err(|e| DiskError::Io(e.to_string()))
    }

    fn atomic_rename(&mut self, from: &str, to: &str) -> Result<(), DiskError> {
        let src = self.path_for(from);
        let dst = self.path_for(to);
        if let Some(parent) = dst.parent() {
            fs::create_dir_all(parent).map_err(|e| DiskError::Io(e.to_string()))?;
        }
        fs::rename(&src, &dst).map_err(|e| DiskError::Io(e.to_string()))
    }

    fn exists(&self, file: &str) -> bool {
        self.path_for(file).exists()
    }

    fn remove(&mut self, file: &str) -> Result<(), DiskError> {
        let path = self.path_for(file);
        if path.exists() {
            fs::remove_file(&path).map_err(|e| DiskError::Io(e.to_string()))?;
        }
        Ok(())
    }
}

/// Production TCP network with length-prefixed frames: `[u32 len][u64 from_node][payload]`.
pub struct TcpNetwork {
    peers: Arc<Mutex<HashMap<NodeId, String>>>,
    conns: Arc<Mutex<HashMap<NodeId, TcpStream>>>,
}

impl TcpNetwork {
    pub fn bind_and_start(
        listen_addr: &str,
        peers: HashMap<NodeId, String>,
        inbound_tx: mpsc::Sender<(NodeId, Vec<u8>)>,
    ) -> std::io::Result<Self> {
        let listener = TcpListener::bind(listen_addr)?;
        thread::spawn(move || {
            for stream in listener.incoming().flatten() {
                let tx = inbound_tx.clone();
                thread::spawn(move || {
                    let mut stream = stream;
                    let _ = stream.set_nodelay(true);
                    loop {
                        let mut len_buf = [0u8; 4];
                        if stream.read_exact(&mut len_buf).is_err() {
                            break;
                        }
                        let len = u32::from_le_bytes(len_buf) as usize;
                        if len < 8 || len > 64 * 1024 * 1024 {
                            break;
                        }
                        let mut body = vec![0u8; len];
                        if stream.read_exact(&mut body).is_err() {
                            break;
                        }
                        let from = u64::from_le_bytes(body[..8].try_into().unwrap());
                        let payload = body[8..].to_vec();
                        if tx.send((from, payload)).is_err() {
                            break;
                        }
                    }
                });
            }
        });

        Ok(Self {
            peers: Arc::new(Mutex::new(peers)),
            conns: Arc::new(Mutex::new(HashMap::new())),
        })
    }

    pub fn update_peer(&self, id: NodeId, addr: String) {
        self.peers.lock().unwrap().insert(id, addr);
    }
}

impl Network for TcpNetwork {
    fn send(&self, from: NodeId, to: NodeId, payload: Vec<u8>) {
        let addr = match self.peers.lock().unwrap().get(&to).cloned() {
            Some(a) => a,
            None => return,
        };

        let mut frame = Vec::with_capacity(4 + 8 + payload.len());
        let total_len = (8 + payload.len()) as u32;
        frame.extend_from_slice(&total_len.to_le_bytes());
        frame.extend_from_slice(&from.to_le_bytes());
        frame.extend_from_slice(&payload);

        let mut conns = self.conns.lock().unwrap();
        if let Some(stream) = conns.get_mut(&to) {
            if stream.write_all(&frame).is_ok() {
                return;
            }
            conns.remove(&to);
        }

        if let Some(sock_addr) = addr.to_socket_addrs().ok().and_then(|mut it| it.next()) {
            if let Ok(mut stream) = TcpStream::connect_timeout(&sock_addr, Duration::from_millis(150)) {
                let _ = stream.set_nodelay(true);
                if stream.write_all(&frame).is_ok() {
                    conns.insert(to, stream);
                }
            }
        }
    }
}
