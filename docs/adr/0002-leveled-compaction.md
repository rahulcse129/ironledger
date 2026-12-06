# ADR-0002: Leveled Compaction for the LSM Storage Engine

- **Status:** Accepted
- **Date:** 2026-12-05
- **Owners:** Rahul Pal

## Context

Ironledger's storage engine (`il-storage`) persists accounts, transfers, idempotency records, and Raft state. Financial and banking workloads perform frequent point lookups (balance checks, idempotency deduplication, account verification) and bounded range scans (account transfer history), while running on cloud block storage (e.g., AWS EBS gp3/io2) where predictable tail latency and bounded disk footprint matter.

## Decision

Use **Leveled Compaction** (L0 overlapping sorted runs flushed from MemTable -> L1..Ln non-overlapping key-range sorted SSTables with 10x level size ratio) rather than Size-Tiered Compaction.

## Alternatives Considered

- **Size-Tiered Compaction (STCS):** Lower write amplification during ingestion bursts, but suffers from high read amplification (checking many overlapping SSTables), up to 2x temporary space amplification during major compactions, and severe tail-latency spikes on AWS EBS volumes.

## Consequences

- **Predictable p99 read latency:** At most one SSTable per level (L1+) can contain a key, paired with per-SSTable Bloom filters and an LRU block cache.
- **Bounded space amplification (~1.1x):** Critical for keeping EBS volume sizing predictable in production.
- **Higher background write amplification:** Mitigated by configuring L0 compaction triggers and throttling background compaction batches.
