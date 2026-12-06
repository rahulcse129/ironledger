//! `il-raft`: Pure, I/O-free Raft consensus core for Ironledger.
//!
//! All network messaging, WAL/snapshot persistence, and timers are modeled as
//! explicit [`RaftInput`] events and [`RaftAction`] outputs so the exact same
//! consensus engine runs inside `il-sim` and production runtimes.

#![forbid(unsafe_code)]
#![warn(missing_docs)]

pub mod core;
pub mod log;
pub mod types;

pub use crate::core::{RaftConfig, RaftCore};
pub use crate::log::RaftLog;
pub use crate::types::{
    AppendEntriesReq, AppendEntriesResp, EntryPayload, HardState, InstallSnapshotReq,
    InstallSnapshotResp, LogEntry, LogIndex, NodeId, RaftAction, RaftInput, RaftMessage,
    RejectReason, RequestVoteReq, RequestVoteResp, Role, Snapshot, SnapshotMeta, Term,
};
