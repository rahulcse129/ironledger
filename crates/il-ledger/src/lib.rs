//! `il-ledger`: Deterministic double-entry ledger state machine for Ironledger.
//!
//! Implements accounts, atomic `u128` minor-unit transfers, idempotency keys,
//! batched execution, two-phase transfers (`Pending`, `PostPending`, `VoidPending`)
//! with deterministic expiry, queries, and integration with `il-raft` and `il-storage`.

#![forbid(unsafe_code)]
#![warn(missing_docs)]

pub mod replicated;
pub mod state;
pub mod types;

pub use replicated::{NodeEffect, NodeError, ReplicatedLedgerNode};
pub use state::LedgerState;
pub use types::{
    Account, AccountBalance, AccountFlags, AccountId, AccountResult, CreateAccount, CreateTransfer,
    LedgerCode, LedgerCommand, LedgerCommandOutput, Transfer, TransferId, TransferKind,
    TransferResult, TransferState,
};
