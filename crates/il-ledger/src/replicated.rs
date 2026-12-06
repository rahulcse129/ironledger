//! Replicated ledger node wiring [`il_raft::RaftCore`], [`LedgerState`], and
//! [`il_storage::LsmEngine`] behind [`StorageBackend`].
//!
//! Used identically by the deterministic simulator (`il-sim`) and production
//! runtimes (`il-node`).

use bytes::Bytes;
use il_raft::{
    EntryPayload, HardState, LogEntry, LogIndex, NodeId, RaftAction, RaftConfig, RaftCore,
    RaftInput, RaftMessage, RejectReason, Role, Snapshot, SnapshotMeta,
};
use il_storage::{LsmConfig, LsmEngine, StorageBackend, StorageError, WriteOp};
use thiserror::Error;

use crate::state::LedgerState;
use crate::types::{LedgerCommand, LedgerCommandOutput};

const KEY_HARD_STATE: &[u8] = b"raft:hard_state";
const KEY_SNAPSHOT_META: &[u8] = b"raft:snapshot_meta";
const KEY_SNAPSHOT_DATA: &[u8] = b"raft:snapshot_data";
const PREFIX_LOG: &[u8] = b"raft:log:";

fn log_key(index: LogIndex) -> Vec<u8> {
    let mut k = Vec::with_capacity(PREFIX_LOG.len() + 8);
    k.extend_from_slice(PREFIX_LOG);
    k.extend_from_slice(&index.to_be_bytes());
    k
}

/// Errors returned by [`ReplicatedLedgerNode`].
#[derive(Debug, Error)]
pub enum NodeError {
    /// Underlying LSM storage or disk error.
    #[error("storage error: {0}")]
    Storage(#[from] StorageError),
    /// Serialization error.
    #[error("codec error: {0}")]
    Codec(#[from] bincode::Error),
    /// Node halted after an unrecoverable persistence error and must be reopened.
    #[error("node halted after storage failure; reopen from durable storage")]
    Halted,
}

/// Outbound effects produced by [`ReplicatedLedgerNode::step`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum NodeEffect {
    /// Outbound Raft RPC to send over the network (only emitted AFTER durable persistence).
    SendMessage {
        /// Destination peer ID.
        to: NodeId,
        /// RPC message.
        msg: RaftMessage,
    },
    /// Client command committed and applied to [`LedgerState`].
    CommandCommitted {
        /// Client correlation ID.
        client_req_id: u64,
        /// Per-item batch result.
        output: LedgerCommandOutput,
    },
    /// Client proposal or `ReadIndex` rejected by Raft.
    RequestRejected {
        /// Client correlation ID.
        req_id: u64,
        /// Rejection reason (including `leader_hint`).
        reason: RejectReason,
    },
    /// Linearizable `ReadIndex` barrier satisfied; safe to serve queries from [`LedgerState`].
    ReadIndexReady {
        /// Client read correlation ID.
        read_id: u64,
        /// Commit index at which linearizability holds.
        read_index: LogIndex,
    },
}

/// Integrated Raft + Storage + Double-Entry Ledger node.
pub struct ReplicatedLedgerNode<B: StorageBackend> {
    storage: LsmEngine<B>,
    raft: RaftCore,
    ledger: LedgerState,
    snapshot_interval: u64,
    halted: bool,
}

impl<B: StorageBackend> ReplicatedLedgerNode<B> {
    /// Opens or recovers a replicated ledger node from `backend`.
    pub fn open(
        backend: B,
        raft_config: RaftConfig,
        lsm_config: LsmConfig,
        snapshot_interval: u64,
    ) -> Result<Self, NodeError> {
        let storage = LsmEngine::open(backend, lsm_config)?;

        let hard_state: HardState = match storage.get(KEY_HARD_STATE)? {
            Some(bytes) => bincode::deserialize(&bytes)?,
            None => HardState::default(),
        };

        let snapshot_meta: SnapshotMeta = match storage.get(KEY_SNAPSHOT_META)? {
            Some(bytes) => bincode::deserialize(&bytes)?,
            None => SnapshotMeta::default(),
        };

        let ledger: LedgerState = match storage.get(KEY_SNAPSHOT_DATA)? {
            Some(bytes) => LedgerState::from_snapshot_bytes(&bytes)?,
            None => LedgerState::new(),
        };

        let mut entries = Vec::new();
        for (_, val) in storage.scan_prefix(PREFIX_LOG, 0)? {
            let entry: LogEntry = bincode::deserialize(&val)?;
            if entry.index > snapshot_meta.last_included_index {
                entries.push(entry);
            }
        }
        entries.sort_by_key(|e| e.index);

        let raft = RaftCore::new(raft_config, hard_state, snapshot_meta, entries);

        Ok(Self {
            storage,
            raft,
            ledger,
            snapshot_interval,
            halted: false,
        })
    }

    /// Node ID.
    #[must_use]
    pub fn id(&self) -> NodeId {
        self.raft.id()
    }

    /// Current Raft role.
    #[must_use]
    pub fn role(&self) -> Role {
        self.raft.role()
    }

    /// Current known leader ID.
    #[must_use]
    pub fn leader_id(&self) -> Option<NodeId> {
        self.raft.leader_id()
    }

    /// Read-only access to the Raft core (for simulation invariant checks & telemetry).
    #[must_use]
    pub fn raft(&self) -> &RaftCore {
        &self.raft
    }

    /// Read-only access to the double-entry ledger state machine.
    #[must_use]
    pub fn ledger(&self) -> &LedgerState {
        &self.ledger
    }

    /// Read-only access to the underlying LSM storage engine.
    #[must_use]
    pub fn storage(&self) -> &LsmEngine<B> {
        &self.storage
    }

    /// Proposes a [`LedgerCommand`] through Raft.
    pub fn propose(
        &mut self,
        client_req_id: u64,
        timestamp: u64,
        cmd: &LedgerCommand,
    ) -> Result<Vec<NodeEffect>, NodeError> {
        let data = Bytes::from(bincode::serialize(cmd)?);
        self.step(RaftInput::Propose {
            client_req_id,
            timestamp,
            data,
        })
    }

    /// Drives one [`RaftInput`] step, durably persisting Raft state BEFORE emitting
    /// outbound network messages (RF-3), and applying committed ledger commands.
    pub fn step(&mut self, input: RaftInput) -> Result<Vec<NodeEffect>, NodeError> {
        if self.halted {
            return Err(NodeError::Halted);
        }
        let actions = self.raft.step(input);
        let mut effects = Vec::new();
        let mut outbound = Vec::new();
        let mut write_ops = Vec::new();

        // Phase 1: Gather and execute all durability actions first (RF-3).
        for action in &actions {
            match action {
                RaftAction::PersistHardState(hs) => {
                    write_ops.push(WriteOp::Put {
                        key: Bytes::from_static(KEY_HARD_STATE),
                        value: Bytes::from(bincode::serialize(hs)?),
                    });
                }
                RaftAction::AppendLog(entries) => {
                    for entry in entries {
                        write_ops.push(WriteOp::Put {
                            key: Bytes::from(log_key(entry.index)),
                            value: Bytes::from(bincode::serialize(entry)?),
                        });
                    }
                }
                RaftAction::TruncateLogFrom(from_idx) => {
                    let last = self.raft.log().last_index().max(*from_idx);
                    for idx in *from_idx..=last + 64 {
                        let k = log_key(idx);
                        if self.storage.get(&k)?.is_some() {
                            write_ops.push(WriteOp::Delete {
                                key: Bytes::from(k),
                            });
                        } else if idx > *from_idx {
                            break;
                        }
                    }
                }
                RaftAction::PersistSnapshot(snap) => {
                    let restored = LedgerState::from_snapshot_bytes(&snap.data)?;
                    write_ops.push(WriteOp::Put {
                        key: Bytes::from_static(KEY_SNAPSHOT_META),
                        value: Bytes::from(bincode::serialize(&snap.meta)?),
                    });
                    write_ops.push(WriteOp::Put {
                        key: Bytes::from_static(KEY_SNAPSHOT_DATA),
                        value: snap.data.clone(),
                    });
                    for (k, _) in self.storage.scan_prefix(PREFIX_LOG, 0)? {
                        let should_delete = if k.len() == PREFIX_LOG.len() + 8 {
                            let idx = u64::from_be_bytes(
                                k[PREFIX_LOG.len()..].try_into().expect("8-byte log index"),
                            );
                            idx <= snap.meta.last_included_index
                                || self.raft.log().entry_at(idx).is_none()
                        } else {
                            true
                        };
                        if should_delete {
                            write_ops.push(WriteOp::Delete { key: k });
                        }
                    }
                    self.ledger = restored;
                }
                _ => {}
            }
        }

        if !write_ops.is_empty() {
            // If disk fails or crashes here, halt the node so un-persisted memory never leaks to peers!
            if let Err(err) = self.storage.write_batch(&write_ops) {
                self.halted = true;
                return Err(NodeError::Storage(err));
            }
        }

        // Phase 2: Apply committed entries, queue outbound messages, and handle snapshot requests.
        for action in actions {
            match action {
                RaftAction::PersistHardState(_)
                | RaftAction::AppendLog(_)
                | RaftAction::TruncateLogFrom(_)
                | RaftAction::PersistSnapshot(_) => {}
                RaftAction::SendMessage { to, msg } => {
                    outbound.push(NodeEffect::SendMessage { to, msg });
                }
                RaftAction::ApplyEntries(entries) => {
                    for entry in entries {
                        if let EntryPayload::Command {
                            client_req_id,
                            timestamp,
                            data,
                        } = entry.payload
                        {
                            let cmd: LedgerCommand = bincode::deserialize(&data)?;
                            let output = self.ledger.apply_command(entry.index, timestamp, &cmd);
                            effects.push(NodeEffect::CommandCommitted {
                                client_req_id,
                                output,
                            });
                        }
                    }
                    if let Err(err) = self.maybe_take_snapshot() {
                        self.halted = true;
                        return Err(err);
                    }
                }
                RaftAction::RejectRequest { req_id, reason } => {
                    effects.push(NodeEffect::RequestRejected { req_id, reason });
                }
                RaftAction::ReadIndexReady {
                    read_id,
                    read_index,
                } => {
                    effects.push(NodeEffect::ReadIndexReady {
                        read_id,
                        read_index,
                    });
                }
                RaftAction::NeedSnapshotForPeer { to } => {
                    let meta = self.raft.log().snapshot_meta();
                    // Load the exact snapshot bytes persisted for `meta` so `meta` and `data`
                    // always correspond to the same log index (never mix old `meta` with live `self.ledger`).
                    let data = match self.storage.get(KEY_SNAPSHOT_DATA)? {
                        Some(bytes) => bytes,
                        None => Bytes::from(self.ledger.to_snapshot_bytes()?),
                    };
                    let snap_actions = self
                        .raft
                        .provide_snapshot_for_peer(to, Snapshot { meta, data });
                    for a in snap_actions {
                        if let RaftAction::SendMessage { to, msg } = a {
                            outbound.push(NodeEffect::SendMessage { to, msg });
                        }
                    }
                }
            }
        }

        effects.extend(outbound);
        Ok(effects)
    }

    fn maybe_take_snapshot(&mut self) -> Result<(), NodeError> {
        if self.snapshot_interval == 0 {
            return Ok(());
        }
        let applied = self.raft.last_applied();
        let snap_idx = self.raft.log().snapshot_meta().last_included_index;
        if applied.saturating_sub(snap_idx) < self.snapshot_interval {
            return Ok(());
        }
        let Some(term) = self.raft.log().term_at(applied) else {
            return Ok(());
        };
        let meta = SnapshotMeta {
            last_included_index: applied,
            last_included_term: term,
        };
        let data = Bytes::from(self.ledger.to_snapshot_bytes()?);

        let mut ops = vec![
            WriteOp::Put {
                key: Bytes::from_static(KEY_SNAPSHOT_META),
                value: Bytes::from(bincode::serialize(&meta)?),
            },
            WriteOp::Put {
                key: Bytes::from_static(KEY_SNAPSHOT_DATA),
                value: data,
            },
        ];
        for (k, _) in self.storage.scan_prefix(PREFIX_LOG, 0)? {
            if k.len() == PREFIX_LOG.len() + 8 {
                let idx =
                    u64::from_be_bytes(k[PREFIX_LOG.len()..].try_into().expect("8-byte log index"));
                if idx <= applied {
                    ops.push(WriteOp::Delete { key: k });
                }
            }
        }
        self.storage.write_batch(&ops)?;
        self.raft.compact_log(meta);
        Ok(())
    }
}
