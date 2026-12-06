# Ironledger Architecture

## Overview

Ironledger is a fault-tolerant, Raft-replicated double-entry ledger built from scratch in Rust with zero `unsafe` code (`#![forbid(unsafe_code)]`) in all core crates.

```text
+-------------------------------------------------------------------------+
|                           Host / Runtime Layer                          |
|  Production (Linux / AWS EC2+EBS)          Simulation (il-sim)          |
|  - LocalFsStorage (O_SYNC / fsync)         - SimDisk (torn/crash/fault) |
|  - Tokio / Tonic / Node RPC (Phase 4)      - FakeNetwork (drop/part)    |
+------------------------------------+------------------------------------+
                                     |
                                     v
+-------------------------------------------------------------------------+
|                     il-ledger :: ReplicatedLedgerNode                   |
|  1. Pure RaftCore step(RaftInput) -> Vec<RaftAction>                    |
|  2. Persist HardState + Log + Snapshot to LsmEngine BEFORE SendMessage  |
|  3. Apply committed LedgerCommands deterministically to LedgerState     |
+--------------------+---------------------------------+------------------+
                     |                                 |
                     v                                 v
      +------------------------------+   +------------------------------+
      |           il-raft            |   |          il-storage          |
      | - Pure I/O-free state machine|   | - Append-only WAL + CRC32    |
      | - Pre-Vote & Stickiness      |   | - MemTable (BTreeMap)        |
      | - Log replication & snapshots|   | - Immutable SSTables + Bloom |
      | - Linearizable ReadIndex     |   | - Leveled Compaction         |
      | - Batching & pipelining      |   | - Atomic Manifest & LRU Cache|
      +------------------------------+   +------------------------------+
```

## Core Design Principles

1. **Pure-Core, I/O-at-the-Edges ([ADR-0001](adr/0001-pure-core-io-edges.md)):**
   `il-raft` and `il-ledger` never touch threads, clocks, sockets, or filesystems. They accept explicit events (`Tick`, `Message`, `Propose`, `ReadIndex`) and emit explicit actions (`PersistHardState`, `AppendLog`, `SendMessage`, `ApplyEntries`).
2. **Durability Before Network Response (RF-3):**
   `ReplicatedLedgerNode` executes every `PersistHardState`, `AppendLog`, `TruncateLogFrom`, and `PersistSnapshot` action through `il-storage::LsmEngine` before emitting any `SendMessage` RPC replies. If a disk failure or mid-fsync crash happens, no un-persisted vote or replication ACK ever leaves the node.
3. **Leveled Compaction ([ADR-0002](adr/0002-leveled-compaction.md)):**
   Predictable read tail latency and ~1.1x space amplification on AWS EBS volumes, using per-SSTable Bloom filters and a bounded LRU block cache.
4. **Institutional Double-Entry Accounting ([ADR-0003](adr/0003-u128-and-readindex.md)):**
   - All balances and transfer amounts use `u128` minor units with `checked_add` / `checked_sub` and zero floating point.
   - System-wide conservation per currency ledger (`sum(debits_posted) == sum(credits_posted)` and `sum(debits_pending) == sum(credits_pending)`).
   - Two-phase transfers (`Pending`, `PostPending`, `VoidPending`) with deterministic expiry driven strictly by leader-assigned log timestamps.
   - Idempotent retries via client-supplied `TransferId` / `AccountId` outcome caches.
   - `ReadIndex` for linearizable reads without physical clock lease assumptions.

## AWS Deployment Architecture (Target Production Topology)

- **Compute:** 3 or 5 nodes across separate Availability Zones (e.g., `us-east-1a/b/c`) running Linux x86_64/ARM64.
- **Storage:** Dedicated AWS EBS `gp3` or `io2` volume per node mounted at `/var/lib/ironledger` with `FsyncPolicy::EveryWrite`.
- **Network:** Private VPC subnet for Raft node-to-node RPC; private/NLB gRPC endpoint for payment service clients (Phase 4).
