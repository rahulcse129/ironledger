//! Single-threaded deterministic cluster simulator and invariant oracle (SM-1..SM-7).

use std::collections::{BTreeMap, BTreeSet};

use il_ledger::{
    AccountFlags, AccountResult, CreateAccount, CreateTransfer, LedgerCommand, LedgerCommandOutput,
    NodeEffect, ReplicatedLedgerNode, TransferKind, TransferResult, TransferState,
};
use il_raft::{LogEntry, LogIndex, NodeId, RaftConfig, RaftInput, Role, Term};
use il_storage::LsmConfig;
use rand::rngs::SmallRng;
use rand::{Rng, SeedableRng};
use thiserror::Error;

use crate::disk::{DiskFaultConfig, SimDisk};
use crate::network::{FakeNetwork, NetworkFaultConfig};

/// Configuration for a deterministic simulation run.
#[derive(Debug, Clone)]
pub struct SimConfig {
    /// Number of Raft nodes in the cluster (typically 3 or 5).
    pub num_nodes: usize,
    /// Number of active chaos ticks before the healing/convergence phase.
    pub chaos_ticks: u64,
    /// Number of fault-free ticks after chaos to verify convergence and durability.
    pub heal_ticks: u64,
    /// Probability per tick of crashing a live node (if fewer than `max_crashed_nodes` are down).
    pub crash_prob_per_tick: f64,
    /// Probability per tick of restarting a crashed node.
    pub restart_prob_per_tick: f64,
    /// Maximum number of simultaneously crashed nodes (keeps testing within fault tolerance or beyond).
    pub max_crashed_nodes: usize,
    /// Probability per tick of injecting a network partition (and healing on another tick).
    pub partition_prob_per_tick: f64,
    /// Probability per tick that a simulated client submits a batch of transfers.
    pub client_tx_prob_per_tick: f64,
    /// Snapshot compaction interval (in committed log entries) to exercise `InstallSnapshot`.
    pub snapshot_interval: u64,
    /// Network fault parameters.
    pub network: NetworkFaultConfig,
    /// Disk fault parameters.
    pub disk: DiskFaultConfig,
}

impl Default for SimConfig {
    fn default() -> Self {
        Self {
            num_nodes: 3,
            chaos_ticks: 220,
            heal_ticks: 120,
            crash_prob_per_tick: 0.02,
            restart_prob_per_tick: 0.15,
            max_crashed_nodes: 1,
            partition_prob_per_tick: 0.03,
            client_tx_prob_per_tick: 0.45,
            snapshot_interval: 25,
            network: NetworkFaultConfig::default(),
            disk: DiskFaultConfig {
                write_error_prob: 0.0,
                torn_write_prob: 0.0,
                sync_error_prob: 0.0,
                crash_torn_tail_prob: 0.6,
            },
        }
    }
}

/// Violation detected during a deterministic simulation run.
#[derive(Debug, Error, Clone, PartialEq, Eq)]
pub enum SimViolation {
    /// Two distinct nodes became Leader in the same Raft term (Election Safety).
    #[error("seed {seed} tick {tick}: election safety violated in term {term}: nodes {first} and {second} both elected leader")]
    MultipleLeadersInTerm {
        /// Reproducing seed.
        seed: u64,
        /// Tick when detected.
        tick: u64,
        /// Term with multiple leaders.
        term: Term,
        /// First leader node ID.
        first: NodeId,
        /// Second leader node ID.
        second: NodeId,
    },

    /// Two nodes disagreed on the log entry at `(index, term)` (Log Matching).
    #[error("seed {seed} tick {tick}: log matching violated at index {index} term {term} between nodes {node_a} and {node_b}")]
    LogMismatch {
        /// Reproducing seed.
        seed: u64,
        /// Tick when detected.
        tick: u64,
        /// Conflicting log index.
        index: LogIndex,
        /// Conflicting term.
        term: Term,
        /// First node ID.
        node_a: NodeId,
        /// Second node ID.
        node_b: NodeId,
    },

    /// Two nodes diverged in their committed ledger state at the same `last_applied` index (State Machine Safety).
    #[error("seed {seed} tick {tick}: state machine divergence at applied index {index} between nodes {node_a} and {node_b}")]
    StateMachineDivergence {
        /// Reproducing seed.
        seed: u64,
        /// Tick when detected.
        tick: u64,
        /// Applied index where states diverged.
        index: LogIndex,
        /// First node ID.
        node_a: NodeId,
        /// Second node ID.
        node_b: NodeId,
    },

    /// Double-entry conservation or balance-limit flag invariant failed (LG-4).
    #[error("seed {seed} tick {tick}: ledger invariant violated on node {node}: {detail}")]
    LedgerInvariant {
        /// Reproducing seed.
        seed: u64,
        /// Tick when detected.
        tick: u64,
        /// Node ID.
        node: NodeId,
        /// Detailed failure description.
        detail: String,
    },

    /// An acknowledged transfer was lost after cluster healing/recovery (Durability).
    #[error("seed {seed}: acknowledged transfer {transfer_id} missing from leader {leader}")]
    LostAcknowledgedTransfer {
        /// Reproducing seed.
        seed: u64,
        /// Lost transfer ID.
        transfer_id: u128,
        /// Leader ID at end of heal phase.
        leader: NodeId,
    },

    /// Cluster failed to elect a leader or converge during the fault-free heal phase.
    #[error("seed {seed}: cluster failed to elect a leader after {heal_ticks} heal ticks")]
    NoLeaderAfterHeal {
        /// Reproducing seed.
        seed: u64,
        /// Configured heal ticks.
        heal_ticks: u64,
    },

    /// Node recovery failed unexpectedly on restart.
    #[error("seed {seed} tick {tick}: node {node} failed to recover on restart: {detail}")]
    RecoveryFailed {
        /// Reproducing seed.
        seed: u64,
        /// Tick when restart failed.
        tick: u64,
        /// Node ID.
        node: NodeId,
        /// Error message.
        detail: String,
    },
}

/// Summary of a completed simulation run.
#[derive(Debug, Clone)]
pub struct SimReport {
    /// Seed used for this run.
    pub seed: u64,
    /// Total ticks simulated.
    pub total_ticks: u64,
    /// Number of client transfer requests submitted.
    pub submitted_transfers: usize,
    /// Number of transfers acknowledged as `Applied` to the client.
    pub acknowledged_transfers: usize,
    /// Number of node crashes injected.
    pub crashes_injected: usize,
    /// Number of network partition events injected.
    pub partitions_injected: usize,
}

struct SimNode {
    id: NodeId,
    disk: SimDisk,
    node: Option<ReplicatedLedgerNode<SimDisk>>,
    raft_cfg: RaftConfig,
    lsm_cfg: LsmConfig,
}

/// Result of a multi-seed sweep (SM-7).
#[derive(Debug, Clone)]
pub struct SweepResult {
    /// Total seeds executed.
    pub total_seeds: u64,
    /// Seeds that passed all invariants.
    pub passed: u64,
    /// First failing seed and violation, if any.
    pub first_failure: Option<(u64, SimViolation)>,
}

/// Executes a single deterministic simulation run for `seed` and `config`.
pub fn run_simulation(seed: u64, config: &SimConfig) -> Result<SimReport, SimViolation> {
    let mut rng = SmallRng::seed_from_u64(seed);
    let voters: Vec<NodeId> = (1..=config.num_nodes as u64).collect();
    let mut network = FakeNetwork::new(config.network.clone());

    let mut nodes: Vec<SimNode> = voters
        .iter()
        .map(|&id| {
            let disk = SimDisk::new(seed ^ id.wrapping_mul(0x9e37_79b9), config.disk.clone());
            let mut raft_cfg = RaftConfig::new(id, voters.clone());
            raft_cfg.rng_seed = seed ^ (id * 1_000_003);
            let lsm_cfg = LsmConfig {
                memtable_flush_bytes: 1024,
                l0_compaction_trigger: 3,
                l1_max_bytes: 4096,
                level_size_multiplier: 2,
                num_levels: 4,
                target_sstable_bytes: 2048,
                block_size: 256,
                bloom_bits_per_key: 10,
                block_cache_bytes: 8192,
                fsync_policy: il_storage::FsyncPolicy::EveryWrite,
            };
            let node = ReplicatedLedgerNode::open(
                disk.clone(),
                raft_cfg.clone(),
                lsm_cfg.clone(),
                config.snapshot_interval,
            )
            .expect("fresh node open");
            SimNode {
                id,
                disk,
                node: Some(node),
                raft_cfg,
                lsm_cfg,
            }
        })
        .collect();

    let mut term_leaders: BTreeMap<Term, NodeId> = BTreeMap::new();
    let mut committed_log_oracle: BTreeMap<LogIndex, (Term, LogEntry)> = BTreeMap::new();
    let mut applied_state_hashes: BTreeMap<LogIndex, Vec<u8>> = BTreeMap::new();

    let mut next_req_id: u64 = 1;
    let mut next_transfer_id: u128 = 100;
    let mut accounts_initialized = false;
    let mut init_req_id: Option<u64> = None;

    let mut pending_client_transfers: BTreeMap<u64, Vec<CreateTransfer>> = BTreeMap::new();
    let mut acked_transfers: BTreeMap<u128, CreateTransfer> = BTreeMap::new();
    let mut created_pending_ids: Vec<u128> = Vec::new();
    let mut last_committed_tx: Option<CreateTransfer> = None;

    let mut crashes_injected = 0usize;
    let mut partitions_injected = 0usize;
    let mut submitted_transfers = 0usize;

    let total_ticks = config.chaos_ticks + config.heal_ticks;

    for tick in 0..total_ticks {
        let in_chaos = tick < config.chaos_ticks;
        if !in_chaos && tick == config.chaos_ticks {
            // Enter fault-free heal phase: heal partitions and restart all crashed nodes.
            network.heal_all();
            for sn in &mut nodes {
                sn.disk.set_faults_enabled(false);
                if sn.node.is_none() {
                    let recovered = ReplicatedLedgerNode::open(
                        sn.disk.clone(),
                        sn.raft_cfg.clone(),
                        sn.lsm_cfg.clone(),
                        config.snapshot_interval,
                    )
                    .map_err(|e| SimViolation::RecoveryFailed {
                        seed,
                        tick,
                        node: sn.id,
                        detail: e.to_string(),
                    })?;
                    sn.node = Some(recovered);
                }
            }
        }

        // 1. Fault injection during chaos ticks.
        if in_chaos {
            // Network partition toggle.
            if rng.gen_bool(config.partition_prob_per_tick) {
                if network.is_partitioned() {
                    network.heal_all();
                } else {
                    let victim = voters[rng.gen_range(0..voters.len())];
                    network.isolate_node(victim, &voters);
                    partitions_injected += 1;
                }
            }

            // Node crash & restart.
            let crashed_count = nodes.iter().filter(|n| n.node.is_none()).count();
            for sn in &mut nodes {
                if sn.node.is_some()
                    && crashed_count < config.max_crashed_nodes
                    && rng.gen_bool(config.crash_prob_per_tick)
                {
                    sn.node = None;
                    sn.disk.crash();
                    crashes_injected += 1;
                    break;
                } else if sn.node.is_none() && rng.gen_bool(config.restart_prob_per_tick) {
                    sn.disk.set_faults_enabled(false);
                    let recovered = ReplicatedLedgerNode::open(
                        sn.disk.clone(),
                        sn.raft_cfg.clone(),
                        sn.lsm_cfg.clone(),
                        config.snapshot_interval,
                    )
                    .map_err(|e| SimViolation::RecoveryFailed {
                        seed,
                        tick,
                        node: sn.id,
                        detail: e.to_string(),
                    })?;
                    sn.disk.set_faults_enabled(true);
                    sn.node = Some(recovered);
                }
            }
        }

        // 2. Advance ticks on all live nodes.
        let mut outbound_effects: Vec<(NodeId, Vec<NodeEffect>)> = Vec::new();
        for sn in &mut nodes {
            if let Some(node) = &mut sn.node {
                if let Ok(effs) = node.step(RaftInput::Tick) {
                    outbound_effects.push((sn.id, effs));
                } else {
                    sn.node = None;
                    sn.disk.crash();
                    crashes_injected += 1;
                }
            }
        }

        // 3. Deliver ready network messages.
        let ready_packets = network.drain_ready(tick);
        for pkt in ready_packets {
            if let Some(sn) = nodes.iter_mut().find(|n| n.id == pkt.to) {
                if let Some(node) = &mut sn.node {
                    if let Ok(effs) = node.step(RaftInput::Message {
                        from: pkt.from,
                        msg: pkt.msg,
                    }) {
                        outbound_effects.push((sn.id, effs));
                    } else {
                        sn.node = None;
                        sn.disk.crash();
                        crashes_injected += 1;
                    }
                }
            }
        }

        // 4. Simulated client submits account init or random ledger transfers to a leader.
        let virtual_ts = 1_000_000 + tick * 1_000;
        let active_leader_idx = nodes
            .iter()
            .position(|sn| sn.node.as_ref().is_some_and(|n| n.role() == Role::Leader));

        if let Some(l_idx) = active_leader_idx {
            if !accounts_initialized && init_req_id.is_none() {
                let req_id = next_req_id;
                next_req_id += 1;
                let init_cmd = LedgerCommand::CreateAccounts(vec![
                    CreateAccount {
                        id: 1,
                        ledger: 840,
                        flags: AccountFlags::NONE,
                        user_data: 0,
                    },
                    CreateAccount {
                        id: 2,
                        ledger: 840,
                        flags: AccountFlags::DEBITS_MUST_NOT_EXCEED_CREDITS,
                        user_data: 0,
                    },
                    CreateAccount {
                        id: 3,
                        ledger: 840,
                        flags: AccountFlags::DEBITS_MUST_NOT_EXCEED_CREDITS,
                        user_data: 0,
                    },
                    CreateAccount {
                        id: 4,
                        ledger: 840,
                        flags: AccountFlags::DEBITS_MUST_NOT_EXCEED_CREDITS,
                        user_data: 0,
                    },
                ]);
                let sn = &mut nodes[l_idx];
                if let Some(node) = &mut sn.node {
                    if let Ok(effs) = node.propose(req_id, virtual_ts, &init_cmd) {
                        init_req_id = Some(req_id);
                        outbound_effects.push((sn.id, effs));
                    } else {
                        sn.node = None;
                        sn.disk.crash();
                        crashes_injected += 1;
                    }
                }
            } else if accounts_initialized
                && tick < config.chaos_ticks + (config.heal_ticks / 2)
                && rng.gen_bool(config.client_tx_prob_per_tick)
            {
                let req_id = next_req_id;
                next_req_id += 1;

                let tx = if let (true, Some(prev)) = (rng.gen_bool(0.15), &last_committed_tx) {
                    // Idempotent retry of a previously committed transfer!
                    prev.clone()
                } else if !created_pending_ids.is_empty() && rng.gen_bool(0.25) {
                    let pid = created_pending_ids.remove(0);
                    let id = next_transfer_id;
                    next_transfer_id += 1;
                    let kind = if rng.gen_bool(0.6) {
                        TransferKind::PostPending {
                            pending_id: pid,
                            amount: None,
                        }
                    } else {
                        TransferKind::VoidPending { pending_id: pid }
                    };
                    CreateTransfer {
                        id,
                        debit_account_id: 0,
                        credit_account_id: 0,
                        amount: 0,
                        ledger: 0,
                        kind,
                        user_data: tick as u128,
                    }
                } else {
                    let id = next_transfer_id;
                    next_transfer_id += 1;
                    let from = rng.gen_range(1u128..=4);
                    let mut to = rng.gen_range(1u128..=4);
                    if to == from {
                        to = (from % 4) + 1;
                    }
                    let amount = rng.gen_range(1u128..=250);
                    let kind = if rng.gen_bool(0.25) {
                        TransferKind::Pending { timeout: 20_000 }
                    } else {
                        TransferKind::SinglePhase
                    };
                    CreateTransfer {
                        id,
                        debit_account_id: from,
                        credit_account_id: to,
                        amount,
                        ledger: 840,
                        kind,
                        user_data: tick as u128,
                    }
                };

                submitted_transfers += 1;
                let cmd = LedgerCommand::CreateTransfers(vec![tx.clone()]);
                let sn = &mut nodes[l_idx];
                if let Some(node) = &mut sn.node {
                    if let Ok(effs) = node.propose(req_id, virtual_ts, &cmd) {
                        pending_client_transfers.insert(req_id, vec![tx]);
                        outbound_effects.push((sn.id, effs));
                    } else {
                        sn.node = None;
                        sn.disk.crash();
                        crashes_injected += 1;
                    }
                }
            }
        }

        // 5. Process outbound messages and client commit notifications.
        for (sender_id, effects) in outbound_effects {
            for eff in effects {
                match eff {
                    NodeEffect::SendMessage { to, msg } => {
                        network.send(tick, sender_id, to, msg, &mut rng, in_chaos);
                    }
                    NodeEffect::CommandCommitted {
                        client_req_id,
                        output,
                    } => {
                        if Some(client_req_id) == init_req_id {
                            if let LedgerCommandOutput::Accounts(res) = output {
                                if res.iter().all(|r| {
                                    matches!(
                                        r,
                                        AccountResult::Created | AccountResult::IdempotentOk
                                    )
                                }) {
                                    accounts_initialized = true;
                                }
                            }
                        } else if let Some(txs) = pending_client_transfers.remove(&client_req_id) {
                            if let LedgerCommandOutput::Transfers(results) = output {
                                for (tx, res) in txs.into_iter().zip(results) {
                                    if res == TransferResult::Applied {
                                        if matches!(tx.kind, TransferKind::Pending { .. }) {
                                            created_pending_ids.push(tx.id);
                                        }
                                        last_committed_tx = Some(tx.clone());
                                        acked_transfers.insert(tx.id, tx);
                                    }
                                }
                            }
                        }
                    }
                    NodeEffect::RequestRejected { req_id, .. } => {
                        if Some(req_id) == init_req_id {
                            init_req_id = None;
                        }
                        pending_client_transfers.remove(&req_id);
                    }
                    NodeEffect::ReadIndexReady { .. } => {}
                }
            }
        }

        // 6. Continuous invariant checks (SM-6).
        verify_cluster_invariants(
            seed,
            tick,
            &nodes,
            &mut term_leaders,
            &mut committed_log_oracle,
            &mut applied_state_hashes,
        )?;
    }

    // 7. Post-heal convergence & durability check.
    let leader = nodes
        .iter()
        .filter_map(|sn| sn.node.as_ref())
        .find(|n| n.role() == Role::Leader)
        .ok_or(SimViolation::NoLeaderAfterHeal {
            seed,
            heal_ticks: config.heal_ticks,
        })?;

    for tx in acked_transfers.values() {
        let Some(stored) = leader.ledger().lookup_transfer(tx.id) else {
            return Err(SimViolation::LostAcknowledgedTransfer {
                seed,
                transfer_id: tx.id,
                leader: leader.id(),
            });
        };
        if matches!(tx.kind, TransferKind::SinglePhase) {
            assert_eq!(stored.state, TransferState::Posted);
        }
    }

    Ok(SimReport {
        seed,
        total_ticks,
        submitted_transfers,
        acknowledged_transfers: acked_transfers.len(),
        crashes_injected,
        partitions_injected,
    })
}

fn verify_cluster_invariants(
    seed: u64,
    tick: u64,
    nodes: &[SimNode],
    term_leaders: &mut BTreeMap<Term, NodeId>,
    committed_log_oracle: &mut BTreeMap<LogIndex, (Term, LogEntry)>,
    applied_state_hashes: &mut BTreeMap<LogIndex, Vec<u8>>,
) -> Result<(), SimViolation> {
    let live_nodes: Vec<&ReplicatedLedgerNode<SimDisk>> =
        nodes.iter().filter_map(|sn| sn.node.as_ref()).collect();

    for node in &live_nodes {
        let raft = node.raft();

        // 1. Election safety: at most 1 leader per term.
        if raft.role() == Role::Leader {
            let term = raft.current_term();
            if let Some(&prev_leader) = term_leaders.get(&term) {
                if prev_leader != node.id() {
                    return Err(SimViolation::MultipleLeadersInTerm {
                        seed,
                        tick,
                        term,
                        first: prev_leader,
                        second: node.id(),
                    });
                }
            } else {
                term_leaders.insert(term, node.id());
            }
        }

        // 2. Committed log matching against global oracle.
        let first_in_mem = raft.log().first_index();
        for idx in first_in_mem..=raft.commit_index() {
            if let Some(entry) = raft.log().entry_at(idx) {
                if let Some((oracle_term, oracle_entry)) = committed_log_oracle.get(&idx) {
                    if *oracle_term != entry.term || oracle_entry != entry {
                        return Err(SimViolation::LogMismatch {
                            seed,
                            tick,
                            index: idx,
                            term: entry.term,
                            node_a: 0,
                            node_b: node.id(),
                        });
                    }
                } else {
                    committed_log_oracle.insert(idx, (entry.term, entry.clone()));
                }
            }
        }

        // 3. State machine determinism / safety across replicas at identical applied index.
        let applied = node.ledger().last_applied_index();
        if applied > 0 {
            let snap = node
                .ledger()
                .to_snapshot_bytes()
                .expect("ledger snapshot serialization");
            if let Some(expected_snap) = applied_state_hashes.get(&applied) {
                if expected_snap != &snap {
                    return Err(SimViolation::StateMachineDivergence {
                        seed,
                        tick,
                        index: applied,
                        node_a: 0,
                        node_b: node.id(),
                    });
                }
            } else {
                applied_state_hashes.insert(applied, snap);
            }
        }

        // 4. Double-entry conservation & balance-limit invariants.
        if let Err(detail) = node.ledger().verify_invariants() {
            return Err(SimViolation::LedgerInvariant {
                seed,
                tick,
                node: node.id(),
                detail,
            });
        }
    }

    // 5. Pairwise log-matching check across live nodes for uncommitted shared (index, term) pairs.
    for i in 0..live_nodes.len() {
        for j in (i + 1)..live_nodes.len() {
            let a = live_nodes[i].raft();
            let b = live_nodes[j].raft();
            let start = a.log().first_index().max(b.log().first_index());
            let end = a.log().last_index().min(b.log().last_index());
            for idx in start..=end {
                if let (Some(ea), Some(eb)) = (a.log().entry_at(idx), b.log().entry_at(idx)) {
                    if ea.term == eb.term && ea != eb {
                        return Err(SimViolation::LogMismatch {
                            seed,
                            tick,
                            index: idx,
                            term: ea.term,
                            node_a: a.id(),
                            node_b: b.id(),
                        });
                    }
                }
            }
        }
    }

    Ok(())
}

/// Attempts to shrink a failing configuration by binary-searching the smallest
/// `chaos_ticks` window that still triggers a [`SimViolation`] for `seed` (SM-5).
#[must_use]
pub fn shrink_failing_seed(seed: u64, initial: &SimConfig) -> Option<(SimConfig, SimViolation)> {
    let first_err = run_simulation(seed, initial).err()?;
    let mut lo = 1u64;
    let mut hi = initial.chaos_ticks;
    let mut best = (initial.clone(), first_err);

    while lo < hi {
        let mid = lo + (hi - lo) / 2;
        let mut candidate = initial.clone();
        candidate.chaos_ticks = mid;
        match run_simulation(seed, &candidate) {
            Err(v) => {
                best = (candidate, v);
                hi = mid;
            }
            Ok(_) => {
                lo = mid + 1;
            }
        }
    }
    Some(best)
}

/// Multi-threaded deterministic seed-sweep runner (SM-7).
#[must_use]
pub fn sweep_seeds(start_seed: u64, count: u64, threads: usize, config: &SimConfig) -> SweepResult {
    let threads = threads.max(1);
    if threads == 1 || count < 8 {
        for offset in 0..count {
            let seed = start_seed + offset;
            if let Err(v) = run_simulation(seed, config) {
                return SweepResult {
                    total_seeds: offset + 1,
                    passed: offset,
                    first_failure: Some((seed, v)),
                };
            }
        }
        return SweepResult {
            total_seeds: count,
            passed: count,
            first_failure: None,
        };
    }

    let chunk = count.div_ceil(threads as u64);
    let results: Vec<SweepResult> = std::thread::scope(|s| {
        let mut handles = Vec::new();
        for t in 0..threads as u64 {
            let s_start = start_seed + t * chunk;
            if s_start >= start_seed + count {
                break;
            }
            let s_count = (start_seed + count - s_start).min(chunk);
            let cfg = config.clone();
            handles.push(s.spawn(move || sweep_seeds(s_start, s_count, 1, &cfg)));
        }
        handles
            .into_iter()
            .map(|h| h.join().expect("sweep worker panicked"))
            .collect()
    });

    let mut total_seeds = 0;
    let mut passed = 0;
    let mut first_failure = None;
    for r in results {
        total_seeds += r.total_seeds;
        passed += r.passed;
        if first_failure.is_none() && r.first_failure.is_some() {
            first_failure = r.first_failure;
        }
    }

    SweepResult {
        total_seeds,
        passed,
        first_failure,
    }
}

/// Helper verifying `BTreeSet` import doesn't warn; kept for deterministic ordering invariants.
#[allow(dead_code)]
fn _unused_set_marker() -> BTreeSet<u64> {
    BTreeSet::new()
}
