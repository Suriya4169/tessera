# Tessera

**Tessera** is a Raft-based distributed key-value store paired with a deterministic simulation testing (DST) framework in pure Rust (zero external crate dependencies), inspired by FoundationDB and TigerBeetle.

The exact same `RaftNode` state machine runs in both:
- **Deterministic Simulation**: single-threaded discrete-event scheduler with virtual time, per-link network faults (drop, duplication, reordering, symmetric & asymmetric partitions), disk faults (un-fsynced write loss, torn writes, bit-flips), node crashes, and clock skew.
- **Production TCP Cluster**: real `TcpNetwork`, `RealDisk` (`fsync` + atomic rename), `RealClock`, and `RealRng`.

---

## Architecture

```mermaid
flowchart TB
    subgraph Core["Shared Consensus & KV Core (src/raft/)"]
        RN["RaftNode&lt;D, C, R&gt;"]
        KV["KvStateMachine + Session Table"]
        ST["RaftStorage (CRC32 WAL + Snapshots)"]
        RN --> KV
        RN --> ST
    end

    subgraph Env["Nondeterminism Boundaries (src/env/)"]
        CLK["Clock Trait"]
        NET["Network Trait"]
        DSK["Disk Trait"]
        RNG["Rng Trait"]
    end

    RN --> CLK
    RN --> NET
    RN --> DSK
    RN --> RNG

    subgraph Sim["Deterministic Simulator (src/sim/)"]
        SCH["EventScheduler (BinaryHeap, Virtual Time)"]
        SNW["SimNetwork + NetworkTopology"]
        SDK["SimDisk (pending vs durable + torn writes)"]
        SRG["SimRng (Xoshiro256++)"]
    end

    subgraph Prod["Production Runtime (src/env/real.rs)"]
        RCL["RealClock"]
        TCP["TcpNetwork (Length-Prefixed Framing)"]
        RDK["RealDisk (std::fs + sync_all)"]
        RRG["RealRng"]
    end

    CLK -.-> SCH
    NET -.-> SNW
    DSK -.-> SDK
    RNG -.-> SRG

    CLK -.-> RCL
    NET -.-> TCP
    DSK -.-> RDK
    RNG -.-> RRG

    subgraph Check["Correctness & DevX (src/check/, src/devx/)"]
        INV["Continuous Raft Invariants"]
        LIN["Wing & Gong / Lowe Linearizability Checker"]
        MIN["Delta-Debugging Trace Minimizer"]
        DBG["Time-Travel Debugger + HTML Timeline"]
        TRG["AI Failure Triage (Suggestion Only)"]
    end

    Sim --> INV
    Sim --> LIN
    INV --> MIN
    LIN --> MIN
    MIN --> DBG
    MIN --> TRG
```

---

## Why Deterministic Simulation Works

Distributed consensus bugs hide in rare intersections of timing, packet reordering, asymmetric network partitions, and partial disk writes. In real clusters, reproducing a race condition that occurs once in 1,000 runs is nearly impossible because OS thread scheduling, wall-clock timers, and TCP sockets introduce uncontrolled nondeterminism.

Tessera eliminates nondeterminism at the boundary:
1. **Single-threaded discrete-event loop**: All timers, packet deliveries, crashes, and client requests are ordered in a deterministic `BinaryHeap` keyed by `(virtual_time_ns, sequence_id)`.
2. **Seeded PRNG (`Xoshiro256++`)**: A single `u64` seed drives every election timeout, network jitter, packet drop, and fault schedule. Any failing seed reproduces bit-for-bit on every run.
3. **Simulated time & hardware**: Virtual time advances instantaneously between events (hundreds of simulated seconds per real second), and `SimDisk` models volatile page cache separately from durable storage so missing `fsync()` calls are caught immediately.

---

## Bug-Injection Results (Headline Result)

Tessera includes a `--bug <name>` flag that plants classic Raft and storage bugs. Running `tessera bug-matrix --max-seeds 2000 --threads 4` catches every planted bug deterministically:

| Bug | Nodes | Seeds to Find | First Failing Seed | Elapsed (s) | Caught Invariant / Check |
|---|---:|---:|---:|---:|---|
| `skip-fsync` | 3 | 2 | 2 | 0.01 | `Invariant [LeaderCompleteness]: leader n3 (term=2) missing committed entry idx=3 term=1 (has Some(2))` |
| `commit-prev-term` | 5 | 287 | 287 | 1.58 | `Invariant [StateMachineSafety]: conflicting committed entry at idx=5: n2 has term=1 vs recorded term=2` |
| `missing-term-check` | 3 | 1165 | 1165 | 3.67 | `Invariant [LeaderCompleteness]: leader n1 (term=3) missing committed entry idx=16 term=2 (has Some(3))` |
| `no-read-index-quorum` | 3 | 11 | 11 | 0.04 | `Linearizability violation on 'beta': no valid sequential interleaving for 15 operations on key 'beta'` |
| `non-idempotent-retry` | 3 | 37 | 37 | 0.11 | `Linearizability violation on 'beta': no valid sequential interleaving for 17 operations on key 'beta'` |

---

## Failure-Trace Walkthrough (Seed 287, `commit-prev-term`)

Running the delta-debugging minimizer on the Raft Figure 8 bug (`commit-prev-term`, seed 287):

```bash
tessera minimize --seed 287 --bug commit-prev-term --nodes 5 --ops 45 --faults 12
```

In **84 evaluations**, `ddmin` shrinks the failing schedule from **20 faults / 45 ops** down to **5 faults / 11 ops**:
1. `t=295.6ms`: `CrashNode(n1)` and `t=405.5ms`: `RestartNode(n1)` disrupt the initial term-1 leader.
2. `t=515.7ms`: `IsolateNode(n2)` partitions `n2` while `n2` holds an entry at `idx=5, term=1`.
3. `t=629.3ms`: `PartitionLink(n3 -> n4)` creates an asymmetric partition while a new term-2 leader replicates and commits `idx=5, term=2`.
4. `t=864.2ms`: `HealNode(n2)` reconnects `n2`; because `commit_prev_term` is enabled, `n2` (or a leader counting `term=1` replicas) commits the stale `term=1` entry at `idx=5`, triggering `Invariant [StateMachineSafety]: conflicting committed entry at idx=5: n2 has term=1 vs recorded term=2`.

You can step through this exact run in the time-travel debugger or export an interactive HTML timeline:
```bash
tessera debug --seed 287 --bug commit-prev-term --nodes 5 --ops 45 --faults 12 --export-html timeline.html
```

---

## Benchmarks

### Simulator Throughput (`tessera bench-sim --seeds 1000 --threads 4`)
- **454.3 seeds/sec** (1,000 full 3-node cluster simulations with faults + continuous invariants + Wing & Gong / Lowe linearizability checking in **2.20s** on 4 threads).

### Real-Cluster TCP Benchmarks (`--release`, full WAL `fsync` enabled)
| Cluster Size | Workload | Completed | Throughput | p50 Latency | p99 Latency |
|---|---|---:|---:|---:|---:|
| 3-node TCP | 200 sequential PUT/GET ops | 200 / 200 | 47.2 ops/s | 16.93 ms | 126.82 ms |
| 5-node TCP | 200 sequential PUT/GET ops | 199 / 200 | 40.6 ops/s | 19.33 ms | 182.08 ms |

To run via Docker Compose:
```bash
# 3-node cluster
docker compose -f docker/docker-compose.yml up --build

# 5-node cluster
docker compose -f docker/docker-compose.yml --profile five-node up --build
```

---

## CLI Quick Reference

```bash
tessera sim --seed 42 --export-html timeline.html
tessera fuzz --start 1 --count 1000 --threads 4
tessera bug-matrix --max-seeds 2000 --threads 4
tessera minimize --seed 287 --bug commit-prev-term --nodes 5 --ops 45 --faults 12
tessera debug --seed 287 --bug commit-prev-term --nodes 5
tessera triage --start 1 --count 200 --bug skip-fsync
```

---

## Limitations

- **Client Protocol**: The TCP runtime uses a simple line-oriented protocol (`PUT`/`GET`/`DEL`) without TLS or pipelined batching; throughput (~40–47 ops/s) is intentionally bound by per-op synchronous `fsync()` + round-trip latency rather than group-commit batching.
- **Membership Changes**: Implements single-server changes (`AddNode`/`RemoveNode`) rather than two-phase Joint Consensus (`C_old,new`).
- **Disk Model**: `SimDisk` models un-fsynced write loss, torn prefix writes, and bit-flips, but does not model OS-level `ENOSPC` or directory-entry reordering across multiple files.
- **Linearizability Checker**: Partitioning by key assumes single-key operations (`Put`/`Get`/`Delete`); multi-key transactions would require a global state space.
- **AI Triage**: Root-cause summaries are strictly non-authoritative suggestions; deterministic invariants and the linearizability checker remain the sole source of truth.
