//! Fundamental Raft data types, log entries, RPC messages, and action outputs.

use bytes::Bytes;
use serde::{Deserialize, Serialize};

/// Unique identifier for a Raft cluster node.
pub type NodeId = u64;

/// Raft election term.
pub type Term = u64;

/// Raft log index (1-based; 0 denotes no entry / empty log).
pub type LogIndex = u64;

/// Role of a node in the Raft state machine.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum Role {
    /// Passive follower receiving `AppendEntries` from a leader.
    Follower,
    /// Running a Pre-Vote round prior to incrementing term.
    PreCandidate,
    /// Active election candidate soliciting `RequestVote` grants.
    Candidate,
    /// Cluster leader replicating entries and serving linearizable reads.
    Leader,
}

/// Payload carried inside a Raft log entry.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum EntryPayload {
    /// Leader no-op entry appended immediately upon election to commit prior-term logs.
    Noop,
    /// Client command (e.g., serialized `LedgerCommand`) with leader-assigned timestamp.
    Command {
        /// Client request correlation ID for response routing.
        client_req_id: u64,
        /// Leader-assigned monotonic timestamp (nanoseconds/microseconds) for deterministic apply (LG-9).
        timestamp: u64,
        /// Opaque command bytes for the state machine.
        data: Bytes,
    },
}

/// A single entry in the Raft replicated log.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LogEntry {
    /// 1-based log index.
    pub index: LogIndex,
    /// Term in which the entry was created.
    pub term: Term,
    /// Entry payload.
    pub payload: EntryPayload,
}

/// Persistent Raft state that MUST be fsynced before responding to any RPC (RF-3).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default)]
pub struct HardState {
    /// Latest term this server has seen.
    pub current_term: Term,
    /// Candidate that received vote in `current_term` (if any).
    pub voted_for: Option<NodeId>,
}

/// Metadata identifying the boundary of the latest snapshot.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
pub struct SnapshotMeta {
    /// Highest log index included in the snapshot (0 if none).
    pub last_included_index: LogIndex,
    /// Term of `last_included_index` (0 if none).
    pub last_included_term: Term,
}

/// Full snapshot payload transferred via `InstallSnapshot` or persisted locally.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Snapshot {
    /// Snapshot index/term boundary.
    pub meta: SnapshotMeta,
    /// Serialized state-machine snapshot bytes.
    pub data: Bytes,
}

/// `RequestVote` RPC arguments (supports both Pre-Vote and standard elections).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct RequestVoteReq {
    /// Term of candidate (or `current_term + 1` during Pre-Vote).
    pub term: Term,
    /// Candidate requesting the vote.
    pub candidate_id: NodeId,
    /// Index of candidate's last log entry.
    pub last_log_index: LogIndex,
    /// Term of candidate's last log entry.
    pub last_log_term: Term,
    /// If `true`, this is a non-disruptive Pre-Vote probe (does not mutate recipient's term/voted_for).
    pub pre_vote: bool,
}

/// `RequestVote` RPC reply.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct RequestVoteResp {
    /// Current term of responder, for candidate to update itself.
    pub term: Term,
    /// `true` means candidate received vote (or pre-vote).
    pub vote_granted: bool,
    /// Mirrors whether this replies to a Pre-Vote probe.
    pub pre_vote: bool,
}

/// `AppendEntries` RPC arguments (also serves as heartbeat when `entries` is empty).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AppendEntriesReq {
    /// Leader's term.
    pub term: Term,
    /// Leader's node ID so followers can redirect clients.
    pub leader_id: NodeId,
    /// Index of log entry immediately preceding new ones.
    pub prev_log_index: LogIndex,
    /// Term of `prev_log_index` entry.
    pub prev_log_term: Term,
    /// Log entries to store (empty for heartbeat).
    pub entries: Vec<LogEntry>,
    /// Leader's `commit_index`.
    pub leader_commit: LogIndex,
    /// Monotonic heartbeat sequence used to confirm quorum for `ReadIndex`.
    pub heartbeat_seq: u64,
}

/// `AppendEntries` RPC reply with fast conflict-rollback hints.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct AppendEntriesResp {
    /// Current term of follower, for leader to update itself.
    pub term: Term,
    /// `true` if follower contained entry matching `prev_log_index` and `prev_log_term`.
    pub success: bool,
    /// Follower's highest matched log index on success (or hint on failure).
    pub match_index: LogIndex,
    /// On rejection: term of the conflicting entry at `prev_log_index` (if any).
    pub conflict_term: Option<Term>,
    /// On rejection: first index in follower's log with `conflict_term`, or follower's `last_log_index + 1`.
    pub conflict_index: LogIndex,
    /// Echoed `heartbeat_seq` from the request.
    pub heartbeat_seq: u64,
}

/// `InstallSnapshot` RPC arguments (single-chunk for pure core; transport handles chunking if needed).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct InstallSnapshotReq {
    /// Leader's term.
    pub term: Term,
    /// Leader's node ID.
    pub leader_id: NodeId,
    /// Snapshot metadata and payload.
    pub snapshot: Snapshot,
}

/// `InstallSnapshot` RPC reply.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct InstallSnapshotResp {
    /// Current term of follower.
    pub term: Term,
    /// Follower's snapshot boundary index after applying (for updating `match_index`).
    pub last_included_index: LogIndex,
}

/// Envelope for node-to-node Raft RPC messages.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum RaftMessage {
    /// Vote request (pre-vote or real vote).
    RequestVoteReq(RequestVoteReq),
    /// Vote response.
    RequestVoteResp(RequestVoteResp),
    /// Log replication / heartbeat request.
    AppendEntriesReq(AppendEntriesReq),
    /// Log replication / heartbeat response.
    AppendEntriesResp(AppendEntriesResp),
    /// Snapshot installation request.
    InstallSnapshotReq(InstallSnapshotReq),
    /// Snapshot installation response.
    InstallSnapshotResp(InstallSnapshotResp),
}

/// Reason a client proposal or read request was rejected by Raft.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum RejectReason {
    /// This node is not the leader; includes known leader hint if available.
    NotLeader {
        /// Known current leader ID, if any.
        leader_hint: Option<NodeId>,
    },
    /// Leader has not yet committed its initial no-op in the current term (transient).
    LeaderNotReady,
}

/// Discrete inputs accepted by the pure Raft state machine.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RaftInput {
    /// Advances logical time by 1 tick.
    Tick,
    /// Inbound RPC message from peer `from`.
    Message {
        /// Sending peer ID.
        from: NodeId,
        /// Decoded RPC message.
        msg: RaftMessage,
    },
    /// Client proposes a command (leader-only).
    Propose {
        /// Client correlation ID.
        client_req_id: u64,
        /// Leader-assigned deterministic timestamp.
        timestamp: u64,
        /// Serialized command payload.
        data: Bytes,
    },
    /// Client requests a linearizable read index via `ReadIndex` (RF-5).
    ReadIndex {
        /// Client correlation ID.
        read_id: u64,
    },
}

/// Pure side-effect actions emitted by the Raft state machine.
///
/// The driving runtime (real node or simulator) MUST execute persistence actions
/// (`PersistHardState`, `AppendLog`, `TruncateLogFrom`, `InstallSnapshot`)
/// durably BEFORE transmitting any `SendMessage` actions emitted in the same batch (RF-3).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RaftAction {
    /// Persist `HardState` (`current_term`, `voted_for`) durably (`fsync`).
    PersistHardState(HardState),
    /// Append log entries to durable storage (`fsync`).
    AppendLog(Vec<LogEntry>),
    /// Truncate log entries at and after `from_index` in durable storage (`fsync`).
    TruncateLogFrom(LogIndex),
    /// Persist and install a snapshot received from the leader, truncating superseded log entries.
    PersistSnapshot(Snapshot),
    /// Send a Raft RPC message to peer `to`.
    SendMessage {
        /// Destination node ID.
        to: NodeId,
        /// Outbound RPC payload.
        msg: RaftMessage,
    },
    /// Deliver newly committed log entries in order to the state machine.
    ApplyEntries(Vec<LogEntry>),
    /// Notify a client that its proposal or ReadIndex was rejected.
    RejectRequest {
        /// Client correlation ID (`client_req_id` or `read_id`).
        req_id: u64,
        /// Cause of rejection.
        reason: RejectReason,
    },
    /// Complete a linearizable `ReadIndex` request once `last_applied >= read_index`.
    ReadIndexReady {
        /// Client read correlation ID.
        read_id: u64,
        /// Linearizable commit index at which the read may safely execute.
        read_index: LogIndex,
    },
    /// Leader needs the host runtime to supply a serialized snapshot to send to lagging follower `to`.
    NeedSnapshotForPeer {
        /// Lagging follower that needs `InstallSnapshot`.
        to: NodeId,
    },
}
