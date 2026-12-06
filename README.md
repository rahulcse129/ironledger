<p align="center">
  <img src="docs/assets/hero-banner.svg" alt="Ironledger 3D Banner" width="100%" />
</p>

<p align="center">
  <a href="LICENSE"><img src="https://img.shields.io/badge/License-Apache--2.0-blue.svg" alt="License: Apache-2.0"></a>
  <img src="https://img.shields.io/badge/Rust-stable%20%7C%20forbid(unsafe__code)-orange.svg" alt="Safe Rust">
  <img src="https://img.shields.io/badge/Consensus-Pure%20Raft%20%2B%20ReadIndex-0284c7.svg" alt="Raft Consensus">
  <img src="https://img.shields.io/badge/Storage-Leveled%20LSM%20from%20Scratch-059669.svg" alt="Leveled LSM">
  <img src="https://img.shields.io/badge/Simulation-10%2C000%2B%20Seeds%20Passed-7e22ce.svg" alt="10,000+ Simulation Seeds">
</p>

---

## Why Ironledger Exists

Payments and financial systems require an accounting core that **never loses acknowledged transfers**, **never double-applies retries**, and **preserves double-entry conservation** even when servers crash mid-`fsync` or networks partition. Building reconciliation on top of general-purpose databases and ad-hoc retry loops is where subtle balance bugs originate.

**Ironledger** is a fault-tolerant, replicated double-entry ledger built **from scratch in safe Rust**—with no external Raft or LSM crates—designed around three engineering rules:

1. **Zero `unsafe` in core crates:** `#![forbid(unsafe_code)]` across the entire workspace, checked by `clippy -- -D warnings`.
2. **Pure-core, I/O-at-the-edges ([ADR-0001](docs/adr/0001-pure-core-io-edges.md)):** `il-raft` and `il-ledger` contain zero sockets, threads, clocks, or filesystem calls—so the **exact same state machine** runs in both the single-threaded fault simulator (`il-sim`) and the multi-node Tokio/Tonic server (`il-node`).
3. **Institutional banking semantics ([ADR-0003](docs/adr/0003-u128-and-readindex.md)):** `u128` minor-unit integer arithmetic with `checked_add`/`checked_sub`, per-ledger debit/credit conservation invariants, deterministic two-phase transfer timeouts, and clock-skew-safe `ReadIndex` linearizable reads.

---

## Who Is Ironledger Useful For?

| Audience | What They Gain From Ironledger |
|---|---|
| **Fintech, Payments & Core Banking Teams** | A clean reference & foundation for double-entry settlement, idempotent retries, two-phase `Pending`/`Post`/`Void` holds, and `u128` multi-currency accounting that enforces $\sum \text{debits} = \sum \text{credits}$ at the consensus layer. |
| **Payment Service Developers (API Consumers)** | A typed Rust gRPC SDK (`il-client`) with automatic leader discovery, redirect handling (`x-ironledger-leader-addr`), and safe idempotency-key retries that never double-apply transfers. |
| **Distributed Systems & Rust Engineers** | A readable, `unsafe`-free (`#![forbid(unsafe_code)]`) blueprint for building an LSM-tree storage engine, a pure I/O-free Raft core, and deterministic simulation testing (inspired by FoundationDB & TigerBeetle VOPR) from scratch. |
| **Infrastructure & SRE Teams (AWS / Docker)** | A multi-node cluster runtime (`il-node`) with `/healthz`, `/readyz`, Prometheus `/metrics`, structured JSON logging for CloudWatch, and predictable `every-write` fsync behavior on AWS EBS `gp3`/`io2`. |
| **Engineering Recruiters & Technical Reviewers** | Verifiable proof of correctness—10,000+ chaos simulation seeds, concrete ADRs, reproducible bug postmortems (`seed 10010`, `408`, `5000`), Criterion micro-benchmarks, and live AWS cluster numbers. |

> **Scope note:** Ironledger is a systems/infrastructure ledger core and reference architecture, not a Turnkey regulated banking product (it does not include KYC, AML, or bank-rail connectors).

---

## System Architecture

<p align="center">
  <img src="docs/assets/architecture-3d.svg" alt="Ironledger 3D System Architecture" width="100%" />
</p>

### Workspace Crates

| Crate | Layer | Key Responsibilities |
|---|---|---|
| [`il-storage`](crates/il-storage) | Persistence | Custom leveled LSM-tree: CRC32 WAL, configurable `fsync`, `BTreeMap` MemTable, SSTables with deterministic Bloom filters, bounded LRU `BlockCache`, atomic `MANIFEST`, torn-tail crash recovery, and `StorageBackend` trait |
| [`il-raft`](crates/il-raft) | Consensus | Pure I/O-free Raft state machine: randomized elections, Pre-Vote & leader stickiness, log replication with fast conflict rollback, log compaction & `InstallSnapshot`, pipelined `AppendEntries`, and `ReadIndex` |
| [`il-ledger`](crates/il-ledger) | Accounting Core | Deterministic `u128` double-entry state machine: balance-limit flags, conservation invariant verifier, idempotency outcome cache, batched submission, two-phase transfers (`Pending`/`Post`/`Void`) with expiry, paginated history, and `ReplicatedLedgerNode` |
| [`il-sim`](crates/il-sim) | Verification | Single-threaded deterministic simulator: seeded RNG & virtual clock, `SimDisk` (un-fsynced crash loss, torn writes, I/O errors), `FakeNetwork` (drops, delays, duplicates, partitions), continuous invariant oracle, seed shrinker, and multi-core sweeps |
| [`il-proto`](crates/il-proto) | Wire Protocol | Canonical [`ironledger.proto`](crates/il-proto/proto/ironledger.proto), `prost` + `tonic` gRPC server/client codecs (no `protoc` required), leader redirect headers, and versioned CRC32-checked binary node-to-node TCP framing |
| [`il-node`](crates/il-node) | Server Runtime | `ironledger-node` binary: Tokio actor runtime, persistent TCP peer transport, monotonic leader-assigned timestamps, `/healthz`, `/readyz`, Prometheus `/metrics`, and structured JSON logs |
| [`il-client`](crates/il-client) | Client SDK | Typed async `IronledgerClient` with automatic leader discovery, redirect following (`x-ironledger-leader-addr`), per-attempt timeouts, and idempotent retries |
| [`il-cli`](crates/il-cli) | Operations & Load | `ironledger-cli` for cluster status, account/transfer operations, paginated history, and concurrent batched load generation |

---

## UML Diagrams

### 1. Core Domain & Trait Architecture (UML Class Diagram)

```mermaid
classDiagram
    class StorageBackend {
        <<trait>>
        +open_read(name) Result~File~
        +create_or_append(name) Result~File~
        +write_new(name, data, sync) Result
        +rename(from, to) Result
        +sync_dir() Result
    }
    class LocalFsStorage {
        -PathBuf root
    }
    class SimDisk {
        -DiskFaultConfig faults
        +crash()
        +inject_bit_flip(name, offset) bool
    }
    StorageBackend <|.. LocalFsStorage : implements
    StorageBackend <|.. SimDisk : implements

    class LsmEngine~B~ {
        -Manifest manifest
        -MemTable memtable
        -WalWriter wal
        -BlockCache block_cache
        +open(backend, config) Result
        +put(key, value) Result
        +get(key) Result~Option~
        +write_batch(ops) Result
        +flush() Result
        +maybe_compact() Result
    }
    LsmEngine --> StorageBackend : uses
    LsmEngine *-- WalWriter
    LsmEngine *-- MemTable
    LsmEngine *-- BlockCache
    LsmEngine *-- SstableReader

    class RaftCore {
        -Role role
        -HardState hard_state
        -RaftLog log
        -u64 commit_index
        -u64 last_applied
        +step(RaftInput) Vec~RaftAction~
        +compact_log(SnapshotMeta)
    }
    RaftCore *-- RaftLog

    class LedgerState {
        -BTreeMap~u128, Account~ accounts
        -BTreeMap~u128, Transfer~ transfers
        +apply_command(idx, ts, cmd) LedgerCommandOutput
        +verify_invariants() Result
        +lookup_account(id) Option~Account~
        +lookup_transfer(id) Option~Transfer~
    }
    LedgerState *-- Account
    LedgerState *-- Transfer

    class ReplicatedLedgerNode~B~ {
        -LsmEngine~B~ storage
        -RaftCore raft
        -LedgerState ledger
        -bool halted
        +open(backend, raft_cfg, lsm_cfg, snap_int) Result
        +propose(req_id, ts, cmd) Result~Vec~NodeEffect~~
        +step(RaftInput) Result~Vec~NodeEffect~~
    }
    ReplicatedLedgerNode *-- LsmEngine
    ReplicatedLedgerNode *-- RaftCore
    ReplicatedLedgerNode *-- LedgerState

    class IronledgerClient {
        -ClientConfig config
        +create_accounts(accounts) Result
        +create_transfers(transfers) Result
        +lookup_accounts(ids) Result
        +get_account_transfers(id, cursor, limit) Result
    }
    class IronledgerServer~T~ {
        -Arc~T~ inner
    }
    IronledgerClient --> IronledgerServer : gRPC / Protobuf
    IronledgerServer --> ReplicatedLedgerNode : drives via Tokio actor
```

### 2. Transfer Commit & Linearizable `ReadIndex` Flow (UML Sequence Diagram)

```mermaid
sequenceDiagram
    autonumber
    participant C as "il-client (SDK)"
    participant F as "Follower Node"
    participant L as "Leader Node"
    participant S as "LsmEngine (WAL+LSM)"

    C->>F: "CreateTransfers(batch, idempotency_ids)"
    F-->>C: "FAILED_PRECONDITION (x-ironledger-leader-addr)"
    C->>L: "CreateTransfers(batch, idempotency_ids)"
    L->>L: "RaftCore::step(Propose, monotonic_ts)"
    L->>S: "write_batch(AppendLog) + fsync BEFORE RPC"
    S-->>L: "Durable OK"
    L->>F: "AppendEntriesReq(prev_idx, entries, leader_commit)"
    F->>S: "write_batch(AppendLog) + fsync BEFORE reply"
    S-->>F: "Durable OK"
    F-->>L: "AppendEntriesResp(success=true, match_index)"
    L->>L: "Advance commit_index & LedgerState::apply_command"
    L-->>C: "CreateTransfersResponse(Applied / IdempotentApplied)"

    Note over C,F: "Linearizable Read via ReadIndex (No Clock Leases)"
    C->>L: "LookupAccounts(ids)"
    L->>F: "AppendEntriesReq(heartbeat_seq=N)"
    F-->>L: "AppendEntriesResp(heartbeat_seq=N)"
    L->>L: "ReadIndexReady -> query LedgerState"
    L-->>C: "LookupAccountsResponse(accounts)"
```

---

## How Transfers Stay Safe Under Failure

<p align="center">
  <img src="docs/assets/raft-flow-3d.svg" alt="End-to-End Deterministic Transfer Pipeline" width="100%" />
</p>

1. **Leader Discovery & Redirects:** Clients can contact any node via `il-client`. Non-leaders reject writes/reads with `FAILED_PRECONDITION` carrying `x-ironledger-leader-id` and `x-ironledger-leader-addr` metadata so the SDK routes straight to the leader.
2. **Durability Before Network Replies (`RF-3`):** `ReplicatedLedgerNode` executes all Raft persistence actions (`HardState`, `AppendLog`, `TruncateLogFrom`, `PersistSnapshot`) via `LsmEngine` **before** emitting any outbound RPCs. On storage write failure, the node halts fail-stop so un-persisted state never leaks to peers.
3. **Deterministic Ledger Apply (`LG-9`):** The ledger state machine never reads system clocks or randomness. The leader stamps a monotonic timestamp into the Raft log entry so every replica expires `Pending` transfers and computes identical state transitions.
4. **Double-Entry & Idempotency Invariants (`LG-4`, `LG-5`):**
   - Every ledger enforces $\sum \text{debits\_posted} = \sum \text{credits\_posted}$ and $\sum \text{debits\_pending} = \sum \text{credits\_pending}$.
   - Accounts enforce `DEBITS_MUST_NOT_EXCEED_CREDITS` / `CREDITS_MUST_NOT_EXCEED_DEBITS` across both posted and pending reserves.
   - Re-submitting an existing `TransferId` returns the original recorded outcome without ever double-applying.
5. **Linearizable Reads (`ReadIndex`, `RF-5`):** Rather than relying on physical clock leases (vulnerable to AWS EC2 pause/drift), leaders confirm quorum via a heartbeat round at `commit_index` before serving `LookupAccounts`, `LookupTransfers`, or `GetAccountTransfers`.

---

## Custom Leveled LSM Storage Engine (`il-storage`)

<p align="center">
  <img src="docs/assets/lsm-storage-3d.svg" alt="Ironledger 3D LSM Storage Engine" width="100%" />
</p>

- **Crash-Safe WAL:** Length-prefixed, CRC32-checksummed records with configurable `FsyncPolicy` (`EveryWrite`, `BatchRecords`, `IntervalBytes`, `Never`). On recovery, torn tail bytes are discarded and truncated (`StorageFile::truncate`) before new appends, while mid-file bit flips raise `StorageError::Corruption`.
- **SSTables + Bloom Filters + Block Cache:** Immutable 4 KiB checksummed data blocks, binary-searched index block, deterministic FNV-1a/SplitMix64 `BloomFilter`, 48-byte `ILST` footer, and bounded LRU `BlockCache`.
- **Leveled Compaction ([ADR-0002](docs/adr/0002-leveled-compaction.md)):** L0 tables merge into disjoint `L1..Ln` key ranges with safe tombstone garbage collection and atomic `MANIFEST` (`MANIFEST.tmp` + `fsync` + atomic `rename`).
- **Model-Verified:** Tested via `proptest` comparing arbitrary put/delete/flush/reopen sequences against `std::collections::BTreeMap`.

---

## Bugs the Deterministic Simulator Found

Running `il-sim` across thousands of seeded schedules caught **three real consensus and crash-recovery bugs** before writing a single line of networking code—each deterministically reproducible by seed:

| Seed | Failure Mode Found | Root Cause & Fix |
|---|---|---|
| **`10010`** | 5-node double-crash + `InstallSnapshot` violated Log Matching (`index 55`) | A follower that already held entries `55..=56` received `InstallSnapshot(54)` and called `reset_to_snapshot`, wiping its uncommitted/committed suffix and dropping replication below quorum. Fixed per Raft §7.1 to retain trailing entries when `(last_included_index, last_included_term)` matches the local log. |
| **`408`** | State machine divergence on follower restart (`index 29`) | `NeedSnapshotForPeer` paired an older persisted `snapshot_meta` (`27`) with the live in-memory `LedgerState` (already at `30`), causing recovering followers to re-apply entries on top of newer state. Fixed by serving the persisted `KEY_SNAPSHOT_DATA` matching `snapshot_meta`. |
| **`5000`** | Mid-file WAL CRC32 error after torn write + subsequent append | Recovery discarded torn WAL tail bytes in memory without truncating the file on disk, so later appends turned the trailing garbage into mid-file corruption; disk write errors also left in-memory Raft state mutated. Fixed by truncating WAL to `valid_bytes` on recovery and fail-stop halting `ReplicatedLedgerNode` on I/O errors. |

---

## Measured Results & Verification

### Live 3-Node AWS Cluster (`t4g.small`, Graviton2, `every-write` fsync)
Measured with `ironledger-cli load-gen --workers 4 --batch-size 50 --batches-per-worker 20` inside [`deploy/docker-compose.yml`](deploy/docker-compose.yml):

| Metric | Measured Value |
|---|---:|
| Committed Transfers | `4,000` (all 3 Raft nodes at `commit=82`, `applied=82`) |
| Sustained Throughput | **`9,245.3 tx/s`** (`432.65 ms` elapsed) |
| Batch Latency (`p50` / `p95` / `p99`) | `20.74 ms` / `29.55 ms` / `30.72 ms` |

### Deterministic Simulation & Storage Benchmarks

| Verification Suite | Measured Result |
|---|---|
| `full_sweep_10k` (`il-sim --release`) | **`10,000 / 10,000` seeds passed** in `118.91 s` (0 Raft, ledger, or durability violations) |
| `pr_sweep` (`il-sim --release`) | **`1,000 / 1,000` seeds passed** in `14.71 s` |
| `cluster_e2e` (`il-node`) | Live 3-node TCP/gRPC failover + idempotent retry passed in `2.84 s` |
| `lsm_write_batch/100` (`il-storage`, `FsyncPolicy::Never`) | **`265.65 Kelem/s`** (`376.44 µs` per 100-op batch) |
| `lsm_point_get_hit` / `miss_bloom` | **`4.48 µs`** hit / **`143.76 ns`** Bloom filter rejection |

Full details in [`docs/benchmarks.md`](docs/benchmarks.md).

---

## Quickstart

### 1. Run Tests, Clippy & Simulation Sweeps Locally

```bash
# Format & lint check (0 warnings, unsafe_code forbidden)
cargo fmt --all -- --check
cargo clippy --workspace --all-targets -- -D warnings

# Run all unit, property, crash-recovery, smoke simulation, and live 3-node cluster tests
cargo test --workspace

# Run multi-core deterministic simulation sweeps
cargo test -p il-sim --release -- --ignored pr_sweep --nocapture
cargo test -p il-sim --release -- --ignored full_sweep_10k --nocapture

# Run LSM storage benchmarks
cargo bench -p il-storage --bench storage_bench
```

### 2. Launch a 3-Node Cluster + Prometheus with Docker Compose

```bash
cd deploy
docker compose up -d --build
docker compose ps
```

Inspect cluster health, run transfers, and benchmark throughput:

```bash
# Check Raft leader & follower convergence
docker exec ironledger-node1 ironledger-cli \
  --endpoints http://node1:50051,http://node2:50051,http://node3:50051 status

# Create accounts & run a batched transfer workload
docker exec ironledger-node1 ironledger-cli \
  --endpoints http://node1:50051,http://node2:50051,http://node3:50051 \
  load-gen --workers 4 --batch-size 50 --batches-per-worker 20

# Prometheus metrics & readiness probes
curl -i http://localhost:9091/readyz
curl -s http://localhost:9091/metrics | head -n 20
```

### 3. Deploy to AWS EC2 (Multi-AZ or Single-Instance Showcase)
See [`deploy/aws/README.md`](deploy/aws/README.md) for dedicated EBS `gp3` volume mounting, VPC security group rules (`50051`, `6001`, `9090`), and multi-AZ deployment commands.

---

## Architecture Decision Records & Roadmap

- [Architecture Overview](docs/architecture.md)
- [ADR-0001: Pure-Core, I/O-at-the-Edges](docs/adr/0001-pure-core-io-edges.md)
- [ADR-0002: Leveled Compaction for the LSM Storage Engine](docs/adr/0002-leveled-compaction.md)
- [ADR-0003: `u128` Minor-Unit Arithmetic and `ReadIndex` for Banking](docs/adr/0003-u128-and-readindex.md)

**Future Stretch Roadmap:**
- Standalone `il-lincheck` (Wing & Gong / Porcupine linearizability checker on real cluster chaos logs)
- Grafana dashboard JSON + Kubernetes `StatefulSet` manifests for EKS
- Dynamic Raft cluster membership changes & cross-shard 2PC transfers

## License

Licensed under the [Apache License, Version 2.0](LICENSE).
