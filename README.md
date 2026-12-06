# Ironledger

**A fault-tolerant, replicated double-entry ledger built from scratch in Rust**, featuring a custom LSM-tree storage engine, a pure I/O-free Raft consensus core, a deterministic `u128` double-entry state machine, a deterministic fault-injecting simulation harness, and a gRPC/TCP replicated node runtime ready for Linux and AWS deployment.

## Workspace Architecture (Phases 0–4)

| Crate | Purpose | Status |
|---|---|---|
| [`il-storage`](crates/il-storage) | LSM-tree storage engine: CRC32 WAL, configurable fsync, MemTable, SSTables with Bloom filters, LRU block cache, leveled compaction, atomic Manifest, crash recovery | Implemented & tested |
| [`il-raft`](crates/il-raft) | Pure, I/O-free Raft consensus: leader election, Pre-Vote, leader stickiness, log replication with fast conflict rollback, snapshots (`InstallSnapshot`), `ReadIndex`, batching & pipelining | Implemented & tested |
| [`il-ledger`](crates/il-ledger) | Double-entry ledger state machine: `u128` minor units, balance-limit flags, conservation invariants, idempotency, batched submission, two-phase transfers with deterministic expiry, paginated history, `ReplicatedLedgerNode` | Implemented & tested |
| [`il-sim`](crates/il-sim) | Deterministic simulation harness: seeded RNG, virtual clock, `FakeNetwork` (drops, delays, duplicates, partitions), `SimDisk` (torn writes, un-fsynced crash loss), continuous Raft + Ledger invariant oracle, seed shrinking & multi-core sweeps | Implemented & tested |
| [`il-proto`](crates/il-proto) | Protobuf gRPC definitions (`proto/ironledger.proto`), `tonic` service/client codecs, and versioned CRC32-checked binary node-to-node wire framing | Implemented & tested |
| [`il-node`](crates/il-node) | `ironledger-node` server binary wiring Tokio, Tonic gRPC, TCP Raft transport, `ReplicatedLedgerNode`, structured JSON logging, `/healthz`, `/readyz`, and Prometheus `/metrics` | Implemented & tested |
| [`il-client`](crates/il-client) | Typed Rust client SDK with automatic leader discovery, redirect-hint following, timeouts, and idempotent retries | Implemented & tested |
| [`il-cli`](crates/il-cli) | `ironledger-cli` for cluster status, account/transfer operations, history queries, and multi-worker load generation | Implemented & tested |

See [`deploy/`](deploy) for the multi-stage Linux `Dockerfile`, `docker-compose.yml` (3-node cluster + Prometheus), and [`deploy/aws/README.md`](deploy/aws/README.md) for AWS EC2/EBS multi-AZ deployment instructions.

## Architecture & Design Decisions

See [`docs/architecture.md`](docs/architecture.md), [`docs/benchmarks.md`](docs/benchmarks.md), and Architecture Decision Records:
- [ADR-0001: Pure-Core, I/O-at-the-Edges](docs/adr/0001-pure-core-io-edges.md)
- [ADR-0002: Leveled Compaction for the LSM Storage Engine](docs/adr/0002-leveled-compaction.md)
- [ADR-0003: `u128` Minor-Unit Arithmetic and `ReadIndex` for Banking](docs/adr/0003-u128-and-readindex.md)

## Bugs the Simulator Found

Deterministic simulation in `il-sim` caught three subtle distributed-systems and storage bugs before any networking code was written:

1. **`seed 10010` (5-node double-crash + snapshot suffix wipe):** When a lagging follower received `InstallSnapshot(last_included_index = 54)` after it had already persisted entries `55..=56` in the same term, `reset_to_snapshot` discarded those trailing entries, dropping replication below quorum and allowing a subsequent term to overwrite committed index 55. Fixed per Raft §7.1 to retain trailing entries when `(last_included_index, last_included_term)` matches the local log.
2. **`seed 408` (Snapshot metadata/payload skew):** `NeedSnapshotForPeer` paired an older persisted `snapshot_meta` with the live in-memory `LedgerState` (which had already applied newer log entries), causing a recovering follower to re-apply entries on top of a newer state. Fixed by serving the persisted `KEY_SNAPSHOT_DATA` matching `snapshot_meta`.
3. **`seed 5000` (Torn WAL tail + fail-stop persistence):** On WAL recovery, discarded torn tail bytes were left on disk ahead of subsequent appends, turning a trailing torn write into a mid-file CRC32 failure on the following restart; additionally, disk write errors during Raft persistence left mutated in-memory Raft state active. Fixed by truncating the WAL to `valid_bytes` on recovery (`StorageFile::truncate`) and fail-stop halting `ReplicatedLedgerNode` on storage write errors.

## Measured Results

- **10,000-seed simulation sweep (`full_sweep_10k`):** `10,000 / 10,000` seeds passed in `118.91 s` with zero Raft, state-machine, durability, or ledger-conservation violations.
- **Live 3-node networked cluster test (`cluster_e2e`):** Automatic election, follower redirect, linearizable `ReadIndex` queries, leader kill mid-load, automatic failover, and idempotent retry passed in `2.79 s`.
- **Storage benchmarks (`il-storage`, `FsyncPolicy::Never`):** `265.65 Kelem/s` batched writes (`100`-op batch), `4.48 µs` point `get` hits, `143.76 ns` Bloom-filtered misses. Full details in [`docs/benchmarks.md`](docs/benchmarks.md).

## Quickstart

```bash
# Format check & Clippy (0 warnings, unsafe_code forbidden in all core crates)
cargo fmt --all -- --check
cargo clippy --workspace --all-targets -- -D warnings

# Run all unit, property, crash-recovery, smoke simulation, and live 3-node cluster tests
cargo test --workspace

# Run multi-core deterministic simulation sweeps
cargo test -p il-sim --release -- --ignored pr_sweep --nocapture
cargo test -p il-sim --release -- --ignored full_sweep_10k --nocapture

# Launch a local 3-node cluster + Prometheus with Docker Compose
cd deploy && docker compose up --build

# Run LSM storage benchmarks
cargo bench -p il-storage --bench storage_bench
```

## License

Licensed under the [Apache License, Version 2.0](LICENSE).
