//! Pure, I/O-free Raft consensus state machine (RF-9).

use std::collections::{BTreeMap, BTreeSet, HashMap};

use bytes::Bytes;

use crate::log::RaftLog;
use crate::types::{
    AppendEntriesReq, AppendEntriesResp, EntryPayload, HardState, InstallSnapshotReq,
    InstallSnapshotResp, LogEntry, LogIndex, NodeId, RaftAction, RaftInput, RaftMessage,
    RejectReason, RequestVoteReq, RequestVoteResp, Role, Snapshot, SnapshotMeta, Term,
};

/// Configuration for a [`RaftCore`] node.
#[derive(Debug, Clone)]
pub struct RaftConfig {
    /// Local node ID.
    pub id: NodeId,
    /// Full set of voting node IDs (must include `id`).
    pub voters: Vec<NodeId>,
    /// Minimum randomized election timeout in ticks.
    pub election_timeout_min: u64,
    /// Maximum randomized election timeout in ticks (exclusive upper bound).
    pub election_timeout_max: u64,
    /// Leader heartbeat interval in ticks.
    pub heartbeat_interval: u64,
    /// Maximum log entries packed into a single `AppendEntries` RPC (RF-7).
    pub max_append_entries: usize,
    /// Maximum unacknowledged pipelined log range ahead of `match_index` per peer (RF-7).
    pub max_inflight_entries: u64,
    /// Enable Pre-Vote phase before incrementing term (RF-6).
    pub pre_vote: bool,
    /// Reject `RequestVote` if a valid leader was heard from within `election_timeout_min` (RF-6).
    pub leader_stickiness: bool,
    /// Deterministic RNG seed for election timeout jitter.
    pub rng_seed: u64,
}

impl RaftConfig {
    /// Returns a sensible default configuration for `id` and `voters`.
    #[must_use]
    pub fn new(id: NodeId, voters: Vec<NodeId>) -> Self {
        Self {
            id,
            voters,
            election_timeout_min: 10,
            election_timeout_max: 20,
            heartbeat_interval: 3,
            max_append_entries: 64,
            max_inflight_entries: 256,
            pre_vote: true,
            leader_stickiness: true,
            rng_seed: 0x9e37_79b9_7f4a_7c15 ^ id,
        }
    }
}

#[derive(Debug, Clone)]
struct PeerProgress {
    next_index: LogIndex,
    match_index: LogIndex,
    /// Highest log index sent optimistically in flight (for pipelining).
    inflight_index: LogIndex,
    /// Highest heartbeat sequence acknowledged by this peer.
    last_ack_heartbeat_seq: u64,
    /// Pending snapshot request so we don't spam `NeedSnapshotForPeer` every tick.
    awaiting_snapshot: bool,
}

#[derive(Debug, Clone)]
struct PendingRead {
    read_id: u64,
    read_index: LogIndex,
    required_heartbeat_seq: u64,
}

/// Pure, synchronous, I/O-free Raft consensus state machine.
pub struct RaftCore {
    config: RaftConfig,
    peers: Vec<NodeId>,
    quorum: usize,
    role: Role,
    hard_state: HardState,
    log: RaftLog,
    commit_index: LogIndex,
    last_applied: LogIndex,
    leader_id: Option<NodeId>,
    noop_index_in_term: Option<LogIndex>,

    election_elapsed: u64,
    election_timeout: u64,
    heartbeat_elapsed: u64,
    ticks_since_leader_contact: u64,
    rng_state: u64,

    votes_received: BTreeSet<NodeId>,
    progress: HashMap<NodeId, PeerProgress>,

    next_heartbeat_seq: u64,
    pending_reads: Vec<PendingRead>,
}

impl RaftCore {
    /// Creates or recovers a `RaftCore` instance from durable `hard_state`, `snapshot`, and `entries`.
    #[must_use]
    pub fn new(
        config: RaftConfig,
        hard_state: HardState,
        snapshot: SnapshotMeta,
        entries: Vec<LogEntry>,
    ) -> Self {
        let mut voters = config.voters.clone();
        voters.sort_unstable();
        voters.dedup();
        assert!(
            voters.contains(&config.id),
            "node id {} must be present in voters {:?}",
            config.id,
            voters
        );

        let quorum = voters.len() / 2 + 1;
        let peers: Vec<NodeId> = voters.into_iter().filter(|&v| v != config.id).collect();
        let log = RaftLog::new(snapshot, entries);
        let commit_index = snapshot.last_included_index;
        let last_applied = snapshot.last_included_index;

        let mut core = Self {
            rng_state: config.rng_seed ^ (config.id.wrapping_mul(0x517c_c1b7_2722_0a95)),
            config,
            peers,
            quorum,
            role: Role::Follower,
            hard_state,
            log,
            commit_index,
            last_applied,
            leader_id: None,
            noop_index_in_term: None,
            election_elapsed: 0,
            election_timeout: 10,
            heartbeat_elapsed: 0,
            ticks_since_leader_contact: u64::MAX / 2,
            votes_received: BTreeSet::new(),
            progress: HashMap::new(),
            next_heartbeat_seq: 1,
            pending_reads: Vec::new(),
        };
        core.reset_election_timeout();
        core
    }

    /// Node identifier.
    #[must_use]
    pub fn id(&self) -> NodeId {
        self.config.id
    }

    /// Current Raft role.
    #[must_use]
    pub fn role(&self) -> Role {
        self.role
    }

    /// Current election term.
    #[must_use]
    pub fn current_term(&self) -> Term {
        self.hard_state.current_term
    }

    /// Current `HardState` (`current_term`, `voted_for`).
    #[must_use]
    pub fn hard_state(&self) -> &HardState {
        &self.hard_state
    }

    /// Known current leader ID, if any.
    #[must_use]
    pub fn leader_id(&self) -> Option<NodeId> {
        self.leader_id
    }

    /// Highest committed log index.
    #[must_use]
    pub fn commit_index(&self) -> LogIndex {
        self.commit_index
    }

    /// Highest log index emitted via [`RaftAction::ApplyEntries`].
    #[must_use]
    pub fn last_applied(&self) -> LogIndex {
        self.last_applied
    }

    /// Read-only access to the in-memory Raft log.
    #[must_use]
    pub fn log(&self) -> &RaftLog {
        &self.log
    }

    /// Per-peer replication lag (`last_index - match_index`) when leader, for observability (OB-2).
    #[must_use]
    pub fn replication_lag(&self) -> BTreeMap<NodeId, u64> {
        if self.role != Role::Leader {
            return BTreeMap::new();
        }
        let last = self.log.last_index();
        self.progress
            .iter()
            .map(|(&peer, p)| (peer, last.saturating_sub(p.match_index)))
            .collect()
    }

    /// Notifies Raft that the host state machine has taken a snapshot up to `meta`
    /// and truncates superseded log entries (RF-4).
    pub fn compact_log(&mut self, meta: SnapshotMeta) {
        self.log.compact_to(meta);
    }

    /// Supplies a serialized snapshot to send to lagging peer `to` in response to
    /// [`RaftAction::NeedSnapshotForPeer`].
    #[must_use]
    pub fn provide_snapshot_for_peer(&mut self, to: NodeId, snapshot: Snapshot) -> Vec<RaftAction> {
        if self.role != Role::Leader {
            return Vec::new();
        }
        if let Some(p) = self.progress.get_mut(&to) {
            p.awaiting_snapshot = false;
        }
        vec![RaftAction::SendMessage {
            to,
            msg: RaftMessage::InstallSnapshotReq(InstallSnapshotReq {
                term: self.hard_state.current_term,
                leader_id: self.config.id,
                snapshot,
            }),
        }]
    }

    /// Processes one discrete input and returns the ordered list of actions to execute.
    pub fn step(&mut self, input: RaftInput) -> Vec<RaftAction> {
        let mut actions = Vec::new();
        match input {
            RaftInput::Tick => self.handle_tick(&mut actions),
            RaftInput::Message { from, msg } => self.handle_message(from, msg, &mut actions),
            RaftInput::Propose {
                client_req_id,
                timestamp,
                data,
            } => self.handle_propose(client_req_id, timestamp, data, &mut actions),
            RaftInput::ReadIndex { read_id } => self.handle_read_index(read_id, &mut actions),
        }
        actions
    }

    fn next_rand_u64(&mut self) -> u64 {
        self.rng_state = self.rng_state.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = self.rng_state;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        z ^ (z >> 31)
    }

    fn reset_election_timeout(&mut self) {
        let min = self.config.election_timeout_min.max(1);
        let max = self.config.election_timeout_max.max(min + 1);
        let span = max - min;
        self.election_timeout = min + (self.next_rand_u64() % span);
        self.election_elapsed = 0;
    }

    fn handle_tick(&mut self, actions: &mut Vec<RaftAction>) {
        if self.role == Role::Leader {
            self.ticks_since_leader_contact = 0;
            self.heartbeat_elapsed += 1;
            if self.heartbeat_elapsed >= self.config.heartbeat_interval {
                self.heartbeat_elapsed = 0;
                self.broadcast_append_entries(actions);
            }
            return;
        }

        self.ticks_since_leader_contact = self.ticks_since_leader_contact.saturating_add(1);
        self.election_elapsed += 1;
        if self.election_elapsed >= self.election_timeout {
            if self.config.pre_vote && self.role == Role::Follower {
                self.start_pre_vote(actions);
            } else {
                self.start_election(actions);
            }
        }
    }

    fn start_pre_vote(&mut self, actions: &mut Vec<RaftAction>) {
        self.role = Role::PreCandidate;
        self.reset_election_timeout();
        self.votes_received.clear();
        self.votes_received.insert(self.config.id);

        if self.votes_received.len() >= self.quorum {
            self.start_election(actions);
            return;
        }

        let req = RequestVoteReq {
            term: self.hard_state.current_term + 1,
            candidate_id: self.config.id,
            last_log_index: self.log.last_index(),
            last_log_term: self.log.last_term(),
            pre_vote: true,
        };
        for &peer in &self.peers {
            actions.push(RaftAction::SendMessage {
                to: peer,
                msg: RaftMessage::RequestVoteReq(req),
            });
        }
    }

    fn start_election(&mut self, actions: &mut Vec<RaftAction>) {
        self.role = Role::Candidate;
        self.hard_state.current_term += 1;
        self.hard_state.voted_for = Some(self.config.id);
        self.leader_id = None;
        self.noop_index_in_term = None;
        self.reset_election_timeout();
        self.votes_received.clear();
        self.votes_received.insert(self.config.id);
        self.reject_all_pending_reads(actions);

        // Persist term and vote BEFORE sending RequestVote RPCs (RF-3).
        actions.push(RaftAction::PersistHardState(self.hard_state.clone()));

        if self.votes_received.len() >= self.quorum {
            self.become_leader(actions);
            return;
        }

        let req = RequestVoteReq {
            term: self.hard_state.current_term,
            candidate_id: self.config.id,
            last_log_index: self.log.last_index(),
            last_log_term: self.log.last_term(),
            pre_vote: false,
        };
        for &peer in &self.peers {
            actions.push(RaftAction::SendMessage {
                to: peer,
                msg: RaftMessage::RequestVoteReq(req),
            });
        }
    }

    fn become_leader(&mut self, actions: &mut Vec<RaftAction>) {
        self.role = Role::Leader;
        self.leader_id = Some(self.config.id);
        self.heartbeat_elapsed = 0;
        self.ticks_since_leader_contact = 0;
        self.votes_received.clear();

        let next_idx = self.log.last_index() + 1;
        self.progress.clear();
        for &peer in &self.peers {
            self.progress.insert(
                peer,
                PeerProgress {
                    next_index: next_idx,
                    match_index: 0,
                    inflight_index: 0,
                    last_ack_heartbeat_seq: 0,
                    awaiting_snapshot: false,
                },
            );
        }

        // Append a Noop entry in the new term so prior-term entries can commit
        // and ReadIndex can safely serve linearizable reads.
        let noop_entry = LogEntry {
            index: next_idx,
            term: self.hard_state.current_term,
            payload: EntryPayload::Noop,
        };
        self.log.push(noop_entry.clone());
        self.noop_index_in_term = Some(next_idx);
        actions.push(RaftAction::AppendLog(vec![noop_entry]));

        if self.quorum == 1 {
            self.advance_commit_index(actions);
        } else {
            self.broadcast_append_entries(actions);
        }
    }

    fn step_down(
        &mut self,
        new_term: Term,
        leader_hint: Option<NodeId>,
        actions: &mut Vec<RaftAction>,
    ) {
        let term_changed = new_term > self.hard_state.current_term;
        if term_changed {
            self.hard_state.current_term = new_term;
            self.hard_state.voted_for = None;
            actions.push(RaftAction::PersistHardState(self.hard_state.clone()));
        }
        self.role = Role::Follower;
        self.leader_id = leader_hint;
        self.noop_index_in_term = None;
        self.votes_received.clear();
        self.progress.clear();
        self.reject_all_pending_reads(actions);
    }

    fn reject_all_pending_reads(&mut self, actions: &mut Vec<RaftAction>) {
        for read in self.pending_reads.drain(..) {
            actions.push(RaftAction::RejectRequest {
                req_id: read.read_id,
                reason: RejectReason::NotLeader {
                    leader_hint: self.leader_id,
                },
            });
        }
    }

    fn handle_propose(
        &mut self,
        client_req_id: u64,
        timestamp: u64,
        data: Bytes,
        actions: &mut Vec<RaftAction>,
    ) {
        if self.role != Role::Leader {
            actions.push(RaftAction::RejectRequest {
                req_id: client_req_id,
                reason: RejectReason::NotLeader {
                    leader_hint: self.leader_id,
                },
            });
            return;
        }

        let entry = LogEntry {
            index: self.log.last_index() + 1,
            term: self.hard_state.current_term,
            payload: EntryPayload::Command {
                client_req_id,
                timestamp,
                data,
            },
        };
        self.log.push(entry.clone());
        actions.push(RaftAction::AppendLog(vec![entry]));

        if self.quorum == 1 {
            self.advance_commit_index(actions);
        } else {
            self.broadcast_append_entries(actions);
        }
    }

    fn handle_read_index(&mut self, read_id: u64, actions: &mut Vec<RaftAction>) {
        if self.role != Role::Leader {
            actions.push(RaftAction::RejectRequest {
                req_id: read_id,
                reason: RejectReason::NotLeader {
                    leader_hint: self.leader_id,
                },
            });
            return;
        }

        let noop_committed = self
            .noop_index_in_term
            .is_some_and(|idx| self.commit_index >= idx);
        if !noop_committed {
            actions.push(RaftAction::RejectRequest {
                req_id: read_id,
                reason: RejectReason::LeaderNotReady,
            });
            return;
        }

        let read_index = self.commit_index;
        if self.quorum == 1 {
            if self.last_applied >= read_index {
                actions.push(RaftAction::ReadIndexReady {
                    read_id,
                    read_index,
                });
            }
            return;
        }

        let hb_seq = self.next_heartbeat_seq;
        self.next_heartbeat_seq += 1;
        self.pending_reads.push(PendingRead {
            read_id,
            read_index,
            required_heartbeat_seq: hb_seq,
        });
        self.broadcast_append_entries_with_seq(hb_seq, actions);
    }

    fn handle_message(&mut self, from: NodeId, msg: RaftMessage, actions: &mut Vec<RaftAction>) {
        match msg {
            RaftMessage::RequestVoteReq(req) => self.on_request_vote_req(from, req, actions),
            RaftMessage::RequestVoteResp(resp) => self.on_request_vote_resp(from, resp, actions),
            RaftMessage::AppendEntriesReq(req) => self.on_append_entries_req(from, req, actions),
            RaftMessage::AppendEntriesResp(resp) => {
                self.on_append_entries_resp(from, resp, actions);
            }
            RaftMessage::InstallSnapshotReq(req) => {
                self.on_install_snapshot_req(from, req, actions);
            }
            RaftMessage::InstallSnapshotResp(resp) => {
                self.on_install_snapshot_resp(from, resp, actions);
            }
        }
    }

    fn on_request_vote_req(
        &mut self,
        from: NodeId,
        req: RequestVoteReq,
        actions: &mut Vec<RaftAction>,
    ) {
        // Leader stickiness (RF-6): ignore disruptive votes when a live leader was heard from recently.
        if self.config.leader_stickiness
            && (self.role == Role::Leader
                || self.ticks_since_leader_contact < self.config.election_timeout_min)
        {
            actions.push(RaftAction::SendMessage {
                to: from,
                msg: RaftMessage::RequestVoteResp(RequestVoteResp {
                    term: self.hard_state.current_term,
                    vote_granted: false,
                    pre_vote: req.pre_vote,
                }),
            });
            return;
        }

        if req.pre_vote {
            let term_ok = req.term > self.hard_state.current_term
                || (req.term == self.hard_state.current_term && self.role != Role::Leader);
            let log_ok = self
                .log
                .is_up_to_date(req.last_log_index, req.last_log_term);
            actions.push(RaftAction::SendMessage {
                to: from,
                msg: RaftMessage::RequestVoteResp(RequestVoteResp {
                    term: self.hard_state.current_term,
                    vote_granted: term_ok && log_ok,
                    pre_vote: true,
                }),
            });
            return;
        }

        if req.term > self.hard_state.current_term {
            self.step_down(req.term, None, actions);
        }

        let vote_granted = if req.term < self.hard_state.current_term {
            false
        } else {
            let can_vote = self.hard_state.voted_for.is_none()
                || self.hard_state.voted_for == Some(req.candidate_id);
            let log_ok = self
                .log
                .is_up_to_date(req.last_log_index, req.last_log_term);
            if can_vote && log_ok {
                if self.hard_state.voted_for != Some(req.candidate_id) {
                    self.hard_state.voted_for = Some(req.candidate_id);
                    actions.push(RaftAction::PersistHardState(self.hard_state.clone()));
                }
                self.reset_election_timeout();
                true
            } else {
                false
            }
        };

        actions.push(RaftAction::SendMessage {
            to: from,
            msg: RaftMessage::RequestVoteResp(RequestVoteResp {
                term: self.hard_state.current_term,
                vote_granted,
                pre_vote: false,
            }),
        });
    }

    fn on_request_vote_resp(
        &mut self,
        from: NodeId,
        resp: RequestVoteResp,
        actions: &mut Vec<RaftAction>,
    ) {
        if resp.term > self.hard_state.current_term {
            self.step_down(resp.term, None, actions);
            return;
        }

        if resp.pre_vote {
            if self.role != Role::PreCandidate || resp.term != self.hard_state.current_term {
                return;
            }
            if resp.vote_granted {
                self.votes_received.insert(from);
                if self.votes_received.len() >= self.quorum {
                    self.start_election(actions);
                }
            }
            return;
        }

        if self.role != Role::Candidate || resp.term != self.hard_state.current_term {
            return;
        }
        if resp.vote_granted {
            self.votes_received.insert(from);
            if self.votes_received.len() >= self.quorum {
                self.become_leader(actions);
            }
        }
    }

    fn on_append_entries_req(
        &mut self,
        from: NodeId,
        req: AppendEntriesReq,
        actions: &mut Vec<RaftAction>,
    ) {
        if req.term < self.hard_state.current_term {
            actions.push(RaftAction::SendMessage {
                to: from,
                msg: RaftMessage::AppendEntriesResp(AppendEntriesResp {
                    term: self.hard_state.current_term,
                    success: false,
                    match_index: 0,
                    conflict_term: None,
                    conflict_index: self.log.last_index() + 1,
                    heartbeat_seq: req.heartbeat_seq,
                }),
            });
            return;
        }

        if req.term > self.hard_state.current_term || self.role != Role::Follower {
            self.step_down(req.term, Some(req.leader_id), actions);
        } else {
            self.leader_id = Some(req.leader_id);
        }
        self.reset_election_timeout();
        self.ticks_since_leader_contact = 0;

        let snap_idx = self.log.snapshot_meta().last_included_index;
        if req.prev_log_index < snap_idx {
            // Entries at or below our snapshot are already committed; advance to entries > snap_idx.
            let tail: Vec<LogEntry> = req
                .entries
                .into_iter()
                .filter(|e| e.index > snap_idx)
                .collect();
            let last_new_index = tail.last().map_or(snap_idx, |e| e.index);
            if let Some(first) = tail.first() {
                if first.index == snap_idx + 1 {
                    self.merge_follower_entries(&tail, actions);
                }
            }
            let new_commit = req
                .leader_commit
                .min(last_new_index)
                .min(self.log.last_index());
            if new_commit > self.commit_index {
                self.commit_index = new_commit;
                self.emit_committed_applies(actions);
            }
            actions.push(RaftAction::SendMessage {
                to: from,
                msg: RaftMessage::AppendEntriesResp(AppendEntriesResp {
                    term: self.hard_state.current_term,
                    success: true,
                    match_index: last_new_index.min(self.log.last_index()),
                    conflict_term: None,
                    conflict_index: 0,
                    heartbeat_seq: req.heartbeat_seq,
                }),
            });
            return;
        }

        // Standard Raft Figure 2 log consistency check at prev_log_index.
        match self.log.term_at(req.prev_log_index) {
            None => {
                actions.push(RaftAction::SendMessage {
                    to: from,
                    msg: RaftMessage::AppendEntriesResp(AppendEntriesResp {
                        term: self.hard_state.current_term,
                        success: false,
                        match_index: 0,
                        conflict_term: None,
                        conflict_index: self.log.last_index() + 1,
                        heartbeat_seq: req.heartbeat_seq,
                    }),
                });
                return;
            }
            Some(term) if term != req.prev_log_term => {
                let conflict_index = self.log.first_index_of_term(term);
                actions.push(RaftAction::SendMessage {
                    to: from,
                    msg: RaftMessage::AppendEntriesResp(AppendEntriesResp {
                        term: self.hard_state.current_term,
                        success: false,
                        match_index: 0,
                        conflict_term: Some(term),
                        conflict_index,
                        heartbeat_seq: req.heartbeat_seq,
                    }),
                });
                return;
            }
            Some(_) => {}
        }

        let last_new_index = req.prev_log_index + req.entries.len() as u64;
        self.merge_follower_entries(&req.entries, actions);

        if req.leader_commit > self.commit_index {
            let new_commit = req
                .leader_commit
                .min(last_new_index)
                .min(self.log.last_index());
            if new_commit > self.commit_index {
                self.commit_index = new_commit;
                self.emit_committed_applies(actions);
            }
        }

        actions.push(RaftAction::SendMessage {
            to: from,
            msg: RaftMessage::AppendEntriesResp(AppendEntriesResp {
                term: self.hard_state.current_term,
                success: true,
                match_index: last_new_index.min(self.log.last_index()),
                conflict_term: None,
                conflict_index: 0,
                heartbeat_seq: req.heartbeat_seq,
            }),
        });
    }

    fn merge_follower_entries(&mut self, entries: &[LogEntry], actions: &mut Vec<RaftAction>) {
        let mut to_append = Vec::new();
        let mut truncated = false;

        for entry in entries {
            if !truncated {
                if let Some(existing_term) = self.log.term_at(entry.index) {
                    if existing_term == entry.term {
                        continue;
                    }
                    self.log.truncate_from(entry.index);
                    actions.push(RaftAction::TruncateLogFrom(entry.index));
                    truncated = true;
                }
            }
            self.log.push(entry.clone());
            to_append.push(entry.clone());
        }

        if !to_append.is_empty() {
            actions.push(RaftAction::AppendLog(to_append));
        }
    }

    fn on_append_entries_resp(
        &mut self,
        from: NodeId,
        resp: AppendEntriesResp,
        actions: &mut Vec<RaftAction>,
    ) {
        if resp.term > self.hard_state.current_term {
            self.step_down(resp.term, None, actions);
            return;
        }
        if self.role != Role::Leader || resp.term != self.hard_state.current_term {
            return;
        }

        let Some(p) = self.progress.get_mut(&from) else {
            return;
        };
        if resp.heartbeat_seq > p.last_ack_heartbeat_seq {
            p.last_ack_heartbeat_seq = resp.heartbeat_seq;
        }

        if resp.success {
            if resp.match_index > p.match_index {
                p.match_index = resp.match_index;
            }
            if resp.match_index + 1 > p.next_index {
                p.next_index = resp.match_index + 1;
            }
            let can_pipeline_more = p.next_index <= self.log.last_index();
            self.advance_commit_index(actions);
            self.check_pending_reads(actions);
            if can_pipeline_more {
                self.send_to_peer(from, 0, actions);
            }
        } else {
            let new_next = match resp.conflict_term {
                Some(cterm) => self
                    .log
                    .last_index_of_term(cterm)
                    .map_or(resp.conflict_index, |idx| idx + 1),
                None => resp.conflict_index,
            };
            p.next_index = new_next.clamp(p.match_index + 1, self.log.last_index() + 1);
            p.inflight_index = 0;
            self.check_pending_reads(actions);
            self.send_to_peer(from, 0, actions);
        }
    }

    fn on_install_snapshot_req(
        &mut self,
        from: NodeId,
        req: InstallSnapshotReq,
        actions: &mut Vec<RaftAction>,
    ) {
        if req.term < self.hard_state.current_term {
            actions.push(RaftAction::SendMessage {
                to: from,
                msg: RaftMessage::InstallSnapshotResp(InstallSnapshotResp {
                    term: self.hard_state.current_term,
                    last_included_index: self.log.snapshot_meta().last_included_index,
                }),
            });
            return;
        }

        if req.term > self.hard_state.current_term || self.role != Role::Follower {
            self.step_down(req.term, Some(req.leader_id), actions);
        } else {
            self.leader_id = Some(req.leader_id);
        }
        self.reset_election_timeout();
        self.ticks_since_leader_contact = 0;

        let snap_idx = req.snapshot.meta.last_included_index;
        if snap_idx > self.log.snapshot_meta().last_included_index {
            let meta = req.snapshot.meta;
            let retain_suffix =
                self.log.term_at(meta.last_included_index) == Some(meta.last_included_term);
            if retain_suffix {
                self.log.compact_to(meta);
            } else {
                self.log.reset_to_snapshot(meta);
            }
            if !retain_suffix || snap_idx > self.last_applied {
                actions.push(RaftAction::PersistSnapshot(req.snapshot));
                self.commit_index = self.commit_index.max(snap_idx);
                self.last_applied = self.last_applied.max(snap_idx);
            }
        }

        actions.push(RaftAction::SendMessage {
            to: from,
            msg: RaftMessage::InstallSnapshotResp(InstallSnapshotResp {
                term: self.hard_state.current_term,
                last_included_index: self.log.snapshot_meta().last_included_index,
            }),
        });
    }

    fn on_install_snapshot_resp(
        &mut self,
        from: NodeId,
        resp: InstallSnapshotResp,
        actions: &mut Vec<RaftAction>,
    ) {
        if resp.term > self.hard_state.current_term {
            self.step_down(resp.term, None, actions);
            return;
        }
        if self.role != Role::Leader || resp.term != self.hard_state.current_term {
            return;
        }
        if let Some(p) = self.progress.get_mut(&from) {
            p.awaiting_snapshot = false;
            p.match_index = p.match_index.max(resp.last_included_index);
            p.next_index = p.next_index.max(resp.last_included_index + 1);
            p.inflight_index = p.inflight_index.max(resp.last_included_index);
        }
        self.advance_commit_index(actions);
        self.send_to_peer(from, 0, actions);
    }

    fn broadcast_append_entries(&mut self, actions: &mut Vec<RaftAction>) {
        let seq = self.next_heartbeat_seq;
        self.next_heartbeat_seq += 1;
        self.broadcast_append_entries_with_seq(seq, actions);
    }

    fn broadcast_append_entries_with_seq(&mut self, hb_seq: u64, actions: &mut Vec<RaftAction>) {
        let peers = self.peers.clone();
        for peer in peers {
            self.send_to_peer(peer, hb_seq, actions);
        }
    }

    fn send_to_peer(&mut self, peer: NodeId, hb_seq: u64, actions: &mut Vec<RaftAction>) {
        let Some(p) = self.progress.get_mut(&peer) else {
            return;
        };

        let snap_idx = self.log.snapshot_meta().last_included_index;
        if p.next_index <= snap_idx {
            if !p.awaiting_snapshot {
                p.awaiting_snapshot = true;
                actions.push(RaftAction::NeedSnapshotForPeer { to: peer });
            }
            if hb_seq > 0 {
                // Still send an empty heartbeat at the snapshot boundary if possible or skip.
            }
            return;
        }

        // Pipelining guard (RF-7): limit unacknowledged log window unless sending an explicit heartbeat.
        let unacked = p.inflight_index.saturating_sub(p.match_index);
        let send_from = if hb_seq == 0 && unacked >= self.config.max_inflight_entries {
            return;
        } else {
            p.next_index
        };

        let prev_log_index = send_from - 1;
        let Some(prev_log_term) = self.log.term_at(prev_log_index) else {
            if !p.awaiting_snapshot {
                p.awaiting_snapshot = true;
                actions.push(RaftAction::NeedSnapshotForPeer { to: peer });
            }
            return;
        };

        let entries = self
            .log
            .slice_from(send_from, self.config.max_append_entries);
        if let Some(last) = entries.last() {
            p.next_index = last.index + 1;
            p.inflight_index = p.inflight_index.max(last.index);
        }

        actions.push(RaftAction::SendMessage {
            to: peer,
            msg: RaftMessage::AppendEntriesReq(AppendEntriesReq {
                term: self.hard_state.current_term,
                leader_id: self.config.id,
                prev_log_index,
                prev_log_term,
                entries,
                leader_commit: self.commit_index,
                heartbeat_seq: hb_seq,
            }),
        });
    }

    fn advance_commit_index(&mut self, actions: &mut Vec<RaftAction>) {
        let last_idx = self.log.last_index();
        let current_term = self.hard_state.current_term;

        let mut new_commit = self.commit_index;
        for idx in (self.commit_index + 1)..=last_idx {
            if self.log.term_at(idx) != Some(current_term) {
                // Raft §5.4.2: never commit prior-term entries directly by counting replicas.
                continue;
            }
            let replicated = 1 + self
                .progress
                .values()
                .filter(|p| p.match_index >= idx)
                .count();
            if replicated >= self.quorum {
                new_commit = idx;
            }
        }

        if new_commit > self.commit_index {
            self.commit_index = new_commit;
            self.emit_committed_applies(actions);
        }
    }

    fn emit_committed_applies(&mut self, actions: &mut Vec<RaftAction>) {
        if self.commit_index <= self.last_applied {
            return;
        }
        let entries = self
            .log
            .slice_range(self.last_applied + 1, self.commit_index);
        if let Some(last) = entries.last() {
            self.last_applied = last.index;
            actions.push(RaftAction::ApplyEntries(entries));
        }
        self.check_pending_reads(actions);
    }

    fn check_pending_reads(&mut self, actions: &mut Vec<RaftAction>) {
        if self.pending_reads.is_empty() || self.role != Role::Leader {
            return;
        }
        let mut ready = Vec::new();
        let mut remaining = Vec::new();

        for read in self.pending_reads.drain(..) {
            let acked = 1 + self
                .progress
                .values()
                .filter(|p| p.last_ack_heartbeat_seq >= read.required_heartbeat_seq)
                .count();
            if acked >= self.quorum && self.last_applied >= read.read_index {
                ready.push(read);
            } else {
                remaining.push(read);
            }
        }
        self.pending_reads = remaining;
        for read in ready {
            actions.push(RaftAction::ReadIndexReady {
                read_id: read.read_id,
                read_index: read.read_index,
            });
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn single_node_elects_commits_and_serves_read_index() {
        let mut core = RaftCore::new(
            RaftConfig::new(1, vec![1]),
            HardState::default(),
            SnapshotMeta::default(),
            Vec::new(),
        );
        let mut leader = false;
        for _ in 0..30 {
            let _ = core.step(RaftInput::Tick);
            if core.role() == Role::Leader {
                leader = true;
                break;
            }
        }
        assert!(leader);
        assert_eq!(core.commit_index(), 1);
        assert_eq!(core.last_applied(), 1);

        let actions = core.step(RaftInput::Propose {
            client_req_id: 42,
            timestamp: 1000,
            data: Bytes::from_static(b"transfer"),
        });
        assert!(actions
            .iter()
            .any(|a| matches!(a, RaftAction::ApplyEntries(e) if e.len() == 1)));

        let read_actions = core.step(RaftInput::ReadIndex { read_id: 7 });
        assert!(read_actions.contains(&RaftAction::ReadIndexReady {
            read_id: 7,
            read_index: 2,
        }));
    }

    #[test]
    fn partitioned_node_pre_vote_does_not_disrupt_term() {
        let mut follower = RaftCore::new(
            RaftConfig::new(2, vec![1, 2, 3]),
            HardState {
                current_term: 5,
                voted_for: Some(1),
            },
            SnapshotMeta::default(),
            Vec::new(),
        );
        // Simulate receiving recent heartbeat from leader 1.
        let _ = follower.step(RaftInput::Message {
            from: 1,
            msg: RaftMessage::AppendEntriesReq(AppendEntriesReq {
                term: 5,
                leader_id: 1,
                prev_log_index: 0,
                prev_log_term: 0,
                entries: Vec::new(),
                leader_commit: 0,
                heartbeat_seq: 1,
            }),
        });

        // Partitioned node 3 asks for Pre-Vote with term 6.
        let actions = follower.step(RaftInput::Message {
            from: 3,
            msg: RaftMessage::RequestVoteReq(RequestVoteReq {
                term: 6,
                candidate_id: 3,
                last_log_index: 0,
                last_log_term: 0,
                pre_vote: true,
            }),
        });
        assert_eq!(follower.current_term(), 5);
        assert!(actions.contains(&RaftAction::SendMessage {
            to: 3,
            msg: RaftMessage::RequestVoteResp(RequestVoteResp {
                term: 5,
                vote_granted: false,
                pre_vote: true,
            }),
        }));
    }
}
