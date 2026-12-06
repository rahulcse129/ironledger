//! Deterministic fault-injecting simulated network (SM-2).
//!
//! Injects message delay, drop, duplication, reordering, and asymmetric/symmetric
//! node partitions driven purely by a seeded [`SmallRng`].

use std::collections::{BTreeMap, BTreeSet};

use il_raft::{NodeId, RaftMessage};
use rand::rngs::SmallRng;
use rand::Rng;

/// Network fault-injection parameters.
#[derive(Debug, Clone)]
pub struct NetworkFaultConfig {
    /// Minimum delivery delay in ticks (must be >= 1).
    pub min_delay_ticks: u64,
    /// Maximum delivery delay in ticks (inclusive).
    pub max_delay_ticks: u64,
    /// Probability `[0.0, 1.0]` of dropping a packet.
    pub drop_prob: f64,
    /// Probability `[0.0, 1.0]` of duplicating a delivered packet with extra jitter.
    pub dup_prob: f64,
}

impl Default for NetworkFaultConfig {
    fn default() -> Self {
        Self {
            min_delay_ticks: 1,
            max_delay_ticks: 3,
            drop_prob: 0.05,
            dup_prob: 0.02,
        }
    }
}

/// An in-flight simulated network packet.
#[derive(Debug, Clone)]
pub struct Packet {
    /// Sender node ID.
    pub from: NodeId,
    /// Recipient node ID.
    pub to: NodeId,
    /// Raft RPC payload.
    pub msg: RaftMessage,
}

/// Deterministic virtual network queue.
pub struct FakeNetwork {
    config: NetworkFaultConfig,
    in_flight: BTreeMap<(u64, u64), Packet>,
    next_seq: u64,
    blocked_links: BTreeSet<(NodeId, NodeId)>,
}

impl FakeNetwork {
    /// Creates an empty simulated network.
    #[must_use]
    pub fn new(config: NetworkFaultConfig) -> Self {
        Self {
            config,
            in_flight: BTreeMap::new(),
            next_seq: 0,
            blocked_links: BTreeSet::new(),
        }
    }

    /// Blocks directed traffic `from -> to`.
    pub fn block_link(&mut self, from: NodeId, to: NodeId) {
        self.blocked_links.insert((from, to));
    }

    /// Isolates `node` symmetrically from all `all_nodes`.
    pub fn isolate_node(&mut self, node: NodeId, all_nodes: &[NodeId]) {
        for &other in all_nodes {
            if other != node {
                self.blocked_links.insert((node, other));
                self.blocked_links.insert((other, node));
            }
        }
    }

    /// Heals all network partitions.
    pub fn heal_all(&mut self) {
        self.blocked_links.clear();
    }

    /// Returns `true` if any partition is currently active.
    #[must_use]
    pub fn is_partitioned(&self) -> bool {
        !self.blocked_links.is_empty()
    }

    /// Enqueues a packet at `now_tick`, applying drops, partitions, random delay,
    /// reordering, and duplication.
    pub fn send(
        &mut self,
        now_tick: u64,
        from: NodeId,
        to: NodeId,
        msg: RaftMessage,
        rng: &mut SmallRng,
        faults_enabled: bool,
    ) {
        if self.blocked_links.contains(&(from, to)) {
            return;
        }
        if faults_enabled && self.config.drop_prob > 0.0 && rng.gen_bool(self.config.drop_prob) {
            return;
        }

        let min_d = self.config.min_delay_ticks.max(1);
        let max_d = self.config.max_delay_ticks.max(min_d);
        let delay = if faults_enabled {
            rng.gen_range(min_d..=max_d)
        } else {
            min_d
        };

        let seq = self.next_seq;
        self.next_seq += 1;
        self.in_flight.insert(
            (now_tick + delay, seq),
            Packet {
                from,
                to,
                msg: msg.clone(),
            },
        );

        if faults_enabled && self.config.dup_prob > 0.0 && rng.gen_bool(self.config.dup_prob) {
            let dup_delay = delay + rng.gen_range(1..=max_d);
            let dup_seq = self.next_seq;
            self.next_seq += 1;
            self.in_flight
                .insert((now_tick + dup_delay, dup_seq), Packet { from, to, msg });
        }
    }

    /// Drains all packets scheduled to arrive at or before `now_tick`.
    /// Packets still blocked by an active partition at delivery time are dropped.
    pub fn drain_ready(&mut self, now_tick: u64) -> Vec<Packet> {
        let mut ready = Vec::new();
        let keys: Vec<(u64, u64)> = self
            .in_flight
            .range(..=(now_tick, u64::MAX))
            .map(|(k, _)| *k)
            .collect();

        for key in keys {
            if let Some(pkt) = self.in_flight.remove(&key) {
                if !self.blocked_links.contains(&(pkt.from, pkt.to)) {
                    ready.push(pkt);
                }
            }
        }
        ready
    }
}
