# ADR-0001: Pure-Core, I/O-at-the-Edges Architecture

- **Status:** Accepted
- **Date:** 2026-12-05
- **Owners:** Rahul Pal

## Context

Distributed consensus (Raft) and ledger accounting bugs predominantly emerge under rare interleavings of network partitions, reordered RPCs, torn disk writes, and crashes mid-fsync. Testing these reliably against live sockets and real OS threads is slow and non-deterministic.

## Decision

`il-raft` and `il-ledger` are implemented as **pure, synchronous, I/O-free state machines** (`#![forbid(unsafe_code)]`). Inputs are explicit events (ticks, RPC messages, client proposals, storage completions) and outputs are explicit actions (outbound RPCs, WAL/snapshot persistence actions, committed state-machine applies, client responses).

All side effects sit behind trait boundaries (`Storage` in `il-storage`, `Clock`/`Rng`/`Network` in `il-sim` and future `il-node`), allowing the deterministic single-threaded simulator (`il-sim`) and the production Tokio/Linux runtime (`il-node`) to drive the exact same consensus and ledger code.

## Alternatives Considered

- **Embedded async I/O inside Raft:** Tightly couples consensus transitions to Tokio tasks, making deterministic seed-based replay nearly impossible.

## Consequences

- Deterministic replay by 64-bit seed across 10,000+ fault schedules on a single thread.
- Zero `unsafe` code in core crates.
- Slightly more explicit state plumbing between Raft actions and the runtime loop.
