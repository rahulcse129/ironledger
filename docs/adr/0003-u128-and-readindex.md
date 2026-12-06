# ADR-0003: `u128` Minor-Unit Arithmetic and `ReadIndex` for Real-World Banking

- **Status:** Accepted
- **Date:** 2026-12-05
- **Owners:** Rahul Pal

## Context

Ironledger targets real-world banking and institutional settlement patterns running on multi-AZ AWS clusters. Two foundational choices govern financial correctness and consistency under cloud infrastructure quirks:
1. Numeric representation of monetary amounts and balances.
2. Linearizable read safety under leader elections and VM clock drift.

## Decision

1. **Amounts & Balances (`u128` minor units):** All amounts, debits, and credits use `u128` integer minor units with explicit `checked_add` / `checked_sub` arithmetic and zero floating-point types anywhere in the codebase.
2. **Linearizable Reads (`ReadIndex`):** Linearizable read requests record the current `commit_index` as `read_index` and confirm leadership via a heartbeat quorum round before serving the read, rather than relying on physical clock leader leases.
3. **Deterministic Time:** All ledger timestamps (transfer creation and two-phase transfer expiry) come strictly from the leader-assigned monotonic timestamp embedded in the Raft log entry.

## Alternatives Considered

- **`u64` amounts:** Can overflow when accumulating lifetime volume (`debits_posted` / `credits_posted`) in high-decimal currencies (e.g., 18-decimal tokenized assets or high-inflation currencies) or institutional clearing pools.
- **Leader Leases:** Avoid a heartbeat RTT on reads, but depend on bounded clock drift. Cloud VMs (e.g., AWS EC2 live migration, Xen/Nitro jitter, NTP step adjustments) can violate lease timing assumptions and cause stale reads.

## Consequences

- Zero possibility of silent overflow or rounding drift across all currencies and asset precisions.
- Strongly linearizable reads even under arbitrary clock skew or VM pauses, verified in `il-sim`.
- One quorum heartbeat round-trip per linearizable read batch (amortized via ReadIndex coalescing).
