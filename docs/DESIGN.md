# Tessera Design Document

## 1. Core Architectural Decisions

### 1.1 Event-Driven State Machine vs. Thread-per-Node
- **Decision**: `RaftNode<D, C, R>` is a synchronous, single-threaded, event-driven state machine (`tick`, `on_message`, `on_client_request`).
- **Rejected Alternative**: Spawning OS threads or async tasks per simulated node with mutexes/channels.
- **Rationale**: OS thread scheduling is nondeterministic across runs. An event-driven state machine driven by a single-threaded `BinaryHeap` discrete-event scheduler guarantees bit-for-bit reproducibility from a single `u64` seed, enables zero-overhead parallel seed fuzzing (`std::thread::scope`), and compiles into the exact same binary for production `TcpNetwork` + `RealDisk`.

### 1.2 Zero External Dependencies (Pure Rust `std`)
- **Decision**: Implement `Xoshiro256++`, `CRC32`, binary RPC/WAL codecs, Wing & Gong / Lowe linearizability checker, delta-debugging minimizer, TCP framing, and HTML timeline generator using only Rust `std`.
- **Rejected Alternative**: Pulling in `tokio`, `serde`, `bincode`, `clap`, or `rand`.
- **Rationale**: Zero external crates eliminate supply-chain/build-time overhead, prevent hidden nondeterminism (such as `HashMap` randomized `RandomState` iteration — we strictly use `BTreeMap`/`BTreeSet` in simulation), and keep the codebase self-contained and auditable.

### 1.3 Linearizable Reads: ReadIndex vs. Leader Lease
- **Decision**: **ReadIndex** (`commit_index` + heartbeat quorum confirmation).
- **Rejected Alternative**: **Leader Lease** (time-bounded local reads without network round-trip).
- **Tradeoff**: Leader Lease saves one RTT on reads but depends on bounded clock drift across nodes. Under `SimClock` clock skew (or real VM pauses/GC/NTP jumps), a lease can violate linearizability if an old leader's clock runs slow while a new leader is elected. ReadIndex trades 1 RTT of heartbeat quorum for strict linearizability independent of physical clock skew.

### 1.4 Membership Changes: Single-Server vs. Joint Consensus
- **Decision**: **Single-server membership changes** (`AddNode` / `RemoveNode`), gated so at most one uncommitted configuration change can exist in the log at a time.
- **Rejected Alternative**: Full two-phase Joint Consensus (`C_old,new`).
- **Rationale**: Ongaro proved single-server changes preserve the disjoint-quorum overlap invariant with substantially simpler recovery and snapshot logic.

### 1.5 Linearizability Checking: Key-Partitioned Wing & Gong / Lowe
- **Decision**: Partition the operation history by key and run Wing & Gong / Lowe DFS with `(BitMask, Option<String>)` memoization.
- **Rejected Alternative**: Global unpartitioned history search or Jepsen/Knossos in an external JVM process.
- **Rationale**: Single-key `Put`/`Get`/`Delete` operations commute across distinct keys. Partitioning reduces search complexity exponentially while keeping the checker in-process so every fuzzed seed is verified in milliseconds.

### 1.6 WAL & Metadata Durability
- **Decision**: CRC32-checksummed WAL records + atomic temp-file + `fsync` + `atomic_rename` for metadata and snapshots. On recovery, torn tail records fail CRC32 and are truncated cleanly.
- **Rejected Alternative**: Unchecksummed append-only files or in-memory state.
- **Rationale**: `SimDisk` models volatile page cache (`pending`) separately from `durable` storage and injects torn writes on crash; CRC32 + atomic rename is the minimum viable mechanism to survive crash-recovery cycles.
