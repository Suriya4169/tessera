use std::collections::HashMap;
use std::path::PathBuf;

use tessera::bench::{bench_cluster, bench_sim};
use tessera::devx::debugger::TimeTravelDebugger;
use tessera::devx::minimizer::minimize_seed;
use tessera::devx::triage::triage_failures;
use tessera::raft::bugs::BugFlags;
use tessera::raft::runtime::run_tcp_node;
use tessera::sim::runner::{fuzz_seeds, run_seed, SimScenarioConfig};

fn get_arg(args: &[String], flag: &str) -> Option<String> {
    args.windows(2)
        .find(|w| w[0] == flag)
        .map(|w| w[1].clone())
}

fn has_flag(args: &[String], flag: &str) -> bool {
    args.iter().any(|a| a == flag)
}

fn parse_cfg(args: &[String]) -> SimScenarioConfig {
    let mut cfg = SimScenarioConfig::default();
    if let Some(n) = get_arg(args, "--nodes").and_then(|s| s.parse().ok()) {
        cfg.num_nodes = n;
    }
    if let Some(ops) = get_arg(args, "--ops").and_then(|s| s.parse().ok()) {
        cfg.num_ops = ops;
    }
    if let Some(faults) = get_arg(args, "--faults").and_then(|s| s.parse().ok()) {
        cfg.num_faults = faults;
    }
    if let Some(b) = get_arg(args, "--bug") {
        cfg.bugs = BugFlags::from_name(&b).unwrap_or_else(|| {
            eprintln!("Unknown bug '{b}'. Valid: {:?}", BugFlags::all_names());
            std::process::exit(2);
        });
    }
    cfg
}

fn main() {
    let args: Vec<String> = std::env::args().collect();
    if args.len() < 2 {
        print_usage();
        return;
    }

    match args[1].as_str() {
        "sim" => {
            let seed = get_arg(&args, "--seed")
                .and_then(|s| s.parse().ok())
                .unwrap_or(1);
            let mut cfg = parse_cfg(&args);
            let export_html = get_arg(&args, "--export-html");
            cfg.record_snapshots = export_html.is_some();
            let outcome = run_seed(seed, &cfg);
            println!(
                "Seed {seed} | bug={} | passed={} | events={}",
                cfg.bugs.active_label(),
                outcome.passed,
                outcome.trace.entries.len()
            );
            if let Some(ref reason) = outcome.failure_reason {
                println!("Failure: {reason}");
            }
            if let Some(path) = export_html {
                std::fs::write(&path, outcome.trace.export_html()).expect("write html");
                println!("Exported timeline to {path}");
            }
            if !outcome.passed {
                std::process::exit(1);
            }
        }
        "fuzz" => {
            let start = get_arg(&args, "--start")
                .and_then(|s| s.parse().ok())
                .unwrap_or(1);
            let count = get_arg(&args, "--count")
                .and_then(|s| s.parse().ok())
                .unwrap_or(500);
            let threads = get_arg(&args, "--threads")
                .and_then(|s| s.parse().ok())
                .unwrap_or(4);
            let stop = has_flag(&args, "--stop-on-first");
            let cfg = parse_cfg(&args);
            let report = fuzz_seeds(start, count, threads, &cfg, stop);
            println!(
                "Fuzz complete: run={} passed={} failed={} elapsed={:.2}s ({:.1} seeds/s)",
                report.total_run,
                report.passed,
                report.failed,
                report.elapsed_secs,
                (report.total_run as f64) / report.elapsed_secs.max(0.001)
            );
            if let Some(seed) = report.first_failure_seed {
                println!(
                    "First failure: seed={seed} (after {:?} seeds): {:?}",
                    report.seeds_to_first_failure, report.first_failure_reason
                );
                std::process::exit(1);
            }
        }
        "minimize" => {
            let seed = get_arg(&args, "--seed")
                .and_then(|s| s.parse().ok())
                .unwrap_or(1);
            let cfg = parse_cfg(&args);
            match minimize_seed(seed, &cfg) {
                Some(res) => {
                    println!(
                        "Minimized seed {seed} in {} evals:\n  Faults: {} -> {}\n  Ops: {} -> {}\n  Reason: {:?}",
                        res.evaluations,
                        res.original_faults,
                        res.minimal_faults.len(),
                        res.original_ops,
                        res.minimal_ops.len(),
                        res.outcome.failure_reason
                    );
                    println!("Minimal faults: {:?}", res.minimal_faults);
                    println!("Minimal ops: {:?}", res.minimal_ops);
                }
                None => println!("Seed {seed} passed; nothing to minimize."),
            }
        }
        "debug" => {
            let seed = get_arg(&args, "--seed")
                .and_then(|s| s.parse().ok())
                .unwrap_or(1);
            let cfg = parse_cfg(&args);
            let mut dbg = TimeTravelDebugger::from_seed(seed, cfg);
            if let Some(path) = get_arg(&args, "--export-html") {
                std::fs::write(&path, dbg.trace.export_html()).expect("write html");
                println!("Exported HTML timeline to {path}");
                return;
            }
            if let Err(e) = dbg.run_repl() {
                eprintln!("Debugger error: {e}");
            }
        }
        "triage" => {
            let start = get_arg(&args, "--start")
                .and_then(|s| s.parse().ok())
                .unwrap_or(1);
            let count = get_arg(&args, "--count")
                .and_then(|s| s.parse().ok())
                .unwrap_or(200);
            let cfg = parse_cfg(&args);
            let mut minimized = Vec::new();
            for seed in start..(start + count) {
                let out = run_seed(seed, &cfg);
                if !out.passed {
                    if let Some(m) = minimize_seed(seed, &cfg) {
                        minimized.push(m);
                        if minimized.len() >= 5 {
                            break;
                        }
                    }
                }
            }
            let clusters = triage_failures(&minimized);
            println!("Found {} distinct bug cluster(s) across {} failing seeds:", clusters.len(), minimized.len());
            for c in clusters {
                println!(
                    "\n--- Cluster #{} (seeds={:?}, rep={}) ---\nFailure: {}\n{}",
                    c.cluster_id, c.seeds, c.representative_seed, c.failure_reason, c.suggestion
                );
            }
        }
        "bug-matrix" => {
            let max_seeds = get_arg(&args, "--max-seeds")
                .and_then(|s| s.parse().ok())
                .unwrap_or(2000);
            let threads = get_arg(&args, "--threads")
                .and_then(|s| s.parse().ok())
                .unwrap_or(4);
            println!("| Bug | Nodes | Seeds to Find | First Failing Seed | Elapsed (s) | Caught Invariant / Check |");
            println!("|---|---:|---:|---:|---:|---|");
            for &bug in BugFlags::all_names() {
                let mut cfg = SimScenarioConfig::default();
                cfg.bugs = BugFlags::from_name(bug).unwrap();
                cfg.num_nodes = if bug == "commit-prev-term" { 5 } else { 3 };
                cfg.num_ops = 45;
                cfg.num_faults = 12;
                let report = fuzz_seeds(1, max_seeds, threads, &cfg, true);
                println!(
                    "| `{}` | {} | {} | {} | {:.2} | {} |",
                    bug,
                    cfg.num_nodes,
                    report.seeds_to_first_failure.map(|x| x.to_string()).unwrap_or_else(|| "N/A".into()),
                    report.first_failure_seed.map(|x| x.to_string()).unwrap_or_else(|| "N/A".into()),
                    report.elapsed_secs,
                    report.first_failure_reason.unwrap_or_else(|| "Not caught".into())
                );
            }
        }
        "bench-sim" => {
            let seeds = get_arg(&args, "--seeds")
                .and_then(|s| s.parse().ok())
                .unwrap_or(500);
            let threads = get_arg(&args, "--threads")
                .and_then(|s| s.parse().ok())
                .unwrap_or(4);
            let res = bench_sim(seeds, threads);
            println!(
                "Simulated {} seeds on {} threads in {:.2}s => {:.1} seeds/sec",
                res.seeds, res.threads, res.elapsed_secs, res.seeds_per_sec
            );
        }
        "node" => {
            let id: u64 = get_arg(&args, "--id")
                .and_then(|s| s.parse().ok())
                .expect("--id required");
            let raft_addr = get_arg(&args, "--raft-addr").expect("--raft-addr required");
            let client_addr = get_arg(&args, "--client-addr").expect("--client-addr required");
            let data_dir = PathBuf::from(get_arg(&args, "--data-dir").unwrap_or_else(|| format!("./data_n{id}")));
            let peers_str = get_arg(&args, "--peers").expect("--peers id=addr,... required");
            let mut peers = HashMap::new();
            for item in peers_str.split(',') {
                let mut kv = item.splitn(2, '=');
                let pid: u64 = kv.next().unwrap().parse().expect("peer id");
                let addr = kv.next().unwrap().to_string();
                peers.insert(pid, addr);
            }
            let cfg = parse_cfg(&args);
            println!("Starting Tessera node {id} (raft={raft_addr}, client={client_addr})");
            run_tcp_node(id, &raft_addr, &client_addr, peers, data_dir, cfg.bugs)
                .expect("node exited with error");
        }
        "bench-cluster" => {
            let addrs_str = get_arg(&args, "--addrs").expect("--addrs host:port,... required");
            let addrs: Vec<String> = addrs_str.split(',').map(|s| s.to_string()).collect();
            let ops = get_arg(&args, "--ops")
                .and_then(|s| s.parse().ok())
                .unwrap_or(500);
            let res = bench_cluster(&addrs, ops);
            println!(
                "Cluster bench: completed={} failed={} elapsed={:.2}s throughput={:.1} ops/s p50={:.2}ms p99={:.2}ms",
                res.completed, res.failed, res.elapsed_secs, res.throughput_ops_sec, res.p50_ms, res.p99_ms
            );
        }
        _ => print_usage(),
    }
}

fn print_usage() {
    println!(
        "Tessera - Raft KV Store & Deterministic Simulation Framework\n\
         Subcommands:\n  \
           sim          --seed <S> [--bug <name>] [--export-html <file>]\n  \
           fuzz         --start <S> --count <N> [--threads <T>] [--bug <name>] [--stop-on-first]\n  \
           minimize     --seed <S> [--bug <name>]\n  \
           debug        --seed <S> [--bug <name>] [--export-html <file>]\n  \
           triage       --start <S> --count <N> [--bug <name>]\n  \
           bug-matrix   [--max-seeds <N>] [--threads <T>]\n  \
           bench-sim    [--seeds <N>] [--threads <T>]\n  \
           node         --id <ID> --raft-addr <A> --client-addr <A> --peers <id=addr,...>\n  \
           bench-cluster --addrs <host:port,...> --ops <N>"
    );
}
