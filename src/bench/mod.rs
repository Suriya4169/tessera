use std::io::{BufRead, BufReader, Write};
use std::net::{TcpStream, ToSocketAddrs};
use std::time::{Duration, Instant};

use crate::sim::runner::{fuzz_seeds, SimScenarioConfig};

pub struct SimBenchResult {
    pub seeds: u64,
    pub threads: usize,
    pub elapsed_secs: f64,
    pub seeds_per_sec: f64,
}

pub fn bench_sim(seeds: u64, threads: usize) -> SimBenchResult {
    let cfg = SimScenarioConfig::default();
    let report = fuzz_seeds(1, seeds, threads, &cfg, false);
    let sps = if report.elapsed_secs > 0.0 {
        (report.total_run as f64) / report.elapsed_secs
    } else {
        0.0
    };
    SimBenchResult {
        seeds: report.total_run,
        threads,
        elapsed_secs: report.elapsed_secs,
        seeds_per_sec: sps,
    }
}

pub struct ClusterBenchResult {
    pub completed: u64,
    pub failed: u64,
    pub elapsed_secs: f64,
    pub throughput_ops_sec: f64,
    pub p50_ms: f64,
    pub p99_ms: f64,
}

/// Benchmarks a live TCP Raft cluster by sending sequential/pipelined PUT & GET operations,
/// following `NOT_LEADER` redirects automatically, and computing throughput + p50/p99 latency.
pub fn bench_cluster(addrs: &[String], ops: u64) -> ClusterBenchResult {
    let mut leader_idx = 0usize;
    let mut latencies_ns = Vec::with_capacity(ops as usize);
    let mut completed = 0u64;
    let mut failed = 0u64;
    let start = Instant::now();

    for i in 1..=ops {
        let t0 = Instant::now();
        let mut ok = false;
        for attempt in 0..addrs.len() {
            let idx = (leader_idx + attempt) % addrs.len();
            let sock_addr = match addrs[idx].to_socket_addrs().ok().and_then(|mut it| it.next()) {
                Some(a) => a,
                None => continue,
            };
            if let Ok(mut stream) = TcpStream::connect_timeout(&sock_addr, Duration::from_millis(500)) {
                let _ = stream.set_read_timeout(Some(Duration::from_secs(2)));
                let cmd = if i % 3 == 0 {
                    format!("GET bench_{}\n", i % 100)
                } else {
                    format!("PUT bench_{} val_{} {} 1\n", i % 100, i, i)
                };
                if stream.write_all(cmd.as_bytes()).is_ok() {
                    let mut reader = BufReader::new(stream);
                    let mut line = String::new();
                    if reader.read_line(&mut line).is_ok() {
                        if line.starts_with("OK") || line.starts_with("VALUE") || line.starts_with("NOT_FOUND") {
                            leader_idx = idx;
                            ok = true;
                            break;
                        }
                    }
                }
            }
        }
        if ok {
            completed += 1;
            latencies_ns.push(t0.elapsed().as_nanos() as u64);
        } else {
            failed += 1;
        }
    }

    let elapsed_secs = start.elapsed().as_secs_f64();
    latencies_ns.sort_unstable();
    let p50_ms = percentile(&latencies_ns, 0.50) / 1_000_000.0;
    let p99_ms = percentile(&latencies_ns, 0.99) / 1_000_000.0;
    let throughput_ops_sec = if elapsed_secs > 0.0 {
        (completed as f64) / elapsed_secs
    } else {
        0.0
    };

    ClusterBenchResult {
        completed,
        failed,
        elapsed_secs,
        throughput_ops_sec,
        p50_ms,
        p99_ms,
    }
}

fn percentile(sorted: &[u64], p: f64) -> f64 {
    if sorted.is_empty() {
        return 0.0;
    }
    let idx = ((sorted.len() as f64 - 1.0) * p).round() as usize;
    sorted[idx.min(sorted.len() - 1)] as f64
}
