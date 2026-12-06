//! Prometheus metrics and lightweight HTTP `/healthz`, `/readyz`, and `/metrics`
//! endpoints for `il-node` (OB-2, OB-3).

use std::collections::BTreeMap;
use std::fmt::Write as _;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use il_raft::NodeId;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;
use tracing::{debug, warn};

const LATENCY_BUCKETS_SECS: &[f64] = &[0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 1.0];

/// Thread-safe Prometheus telemetry registry for a single `il-node` instance.
#[derive(Debug)]
pub struct NodeMetrics {
    node_id: NodeId,
    is_leader: AtomicBool,
    has_leader: AtomicBool,
    current_term: AtomicU64,
    commit_index: AtomicU64,
    last_applied: AtomicU64,
    leader_changes_total: AtomicU64,
    transfers_total: AtomicU64,
    accounts_total: AtomicU64,
    compactions_total: AtomicU64,
    memtable_bytes: AtomicU64,
    latency_buckets: [AtomicU64; 9],
    latency_inf: AtomicU64,
    latency_sum_micros: AtomicU64,
    latency_count: AtomicU64,
    replication_lag: Mutex<BTreeMap<NodeId, u64>>,
}

impl NodeMetrics {
    /// Creates a new metrics registry for `node_id`.
    #[must_use]
    pub fn new(node_id: NodeId) -> Arc<Self> {
        Arc::new(Self {
            node_id,
            is_leader: AtomicBool::new(false),
            has_leader: AtomicBool::new(false),
            current_term: AtomicU64::new(0),
            commit_index: AtomicU64::new(0),
            last_applied: AtomicU64::new(0),
            leader_changes_total: AtomicU64::new(0),
            transfers_total: AtomicU64::new(0),
            accounts_total: AtomicU64::new(0),
            compactions_total: AtomicU64::new(0),
            memtable_bytes: AtomicU64::new(0),
            latency_buckets: std::array::from_fn(|_| AtomicU64::new(0)),
            latency_inf: AtomicU64::new(0),
            latency_sum_micros: AtomicU64::new(0),
            latency_count: AtomicU64::new(0),
            replication_lag: Mutex::new(BTreeMap::new()),
        })
    }

    /// Updates Raft state gauges.
    pub fn update_raft_state(
        &self,
        is_leader: bool,
        has_leader: bool,
        term: u64,
        commit_index: u64,
        last_applied: u64,
        lag: BTreeMap<NodeId, u64>,
    ) {
        self.is_leader.store(is_leader, Ordering::Relaxed);
        self.has_leader.store(has_leader, Ordering::Relaxed);
        self.current_term.store(term, Ordering::Relaxed);
        self.commit_index.store(commit_index, Ordering::Relaxed);
        self.last_applied.store(last_applied, Ordering::Relaxed);
        if let Ok(mut guard) = self.replication_lag.lock() {
            *guard = lag;
        }
    }

    /// Updates LSM storage gauges.
    pub fn update_storage_stats(&self, compactions: u64, memtable_bytes: usize) {
        self.compactions_total.store(compactions, Ordering::Relaxed);
        self.memtable_bytes
            .store(memtable_bytes as u64, Ordering::Relaxed);
    }

    /// Increments observed leader changes.
    pub fn inc_leader_changes(&self) {
        self.leader_changes_total.fetch_add(1, Ordering::Relaxed);
    }

    /// Increments committed transfer counter.
    pub fn add_transfers(&self, count: u64) {
        self.transfers_total.fetch_add(count, Ordering::Relaxed);
    }

    /// Increments created account counter.
    pub fn add_accounts(&self, count: u64) {
        self.accounts_total.fetch_add(count, Ordering::Relaxed);
    }

    /// Records a single proposal commit latency in microseconds.
    #[allow(clippy::cast_precision_loss)]
    pub fn observe_commit_latency_micros(&self, micros: u64) {
        let secs = (micros as f64) / 1_000_000.0;
        for (idx, bound) in LATENCY_BUCKETS_SECS.iter().enumerate() {
            if secs <= *bound {
                self.latency_buckets[idx].fetch_add(1, Ordering::Relaxed);
            }
        }
        self.latency_inf.fetch_add(1, Ordering::Relaxed);
        self.latency_sum_micros.fetch_add(micros, Ordering::Relaxed);
        self.latency_count.fetch_add(1, Ordering::Relaxed);
    }

    /// Returns `true` when the node observes an active cluster leader.
    #[must_use]
    pub fn is_ready(&self) -> bool {
        self.has_leader.load(Ordering::Relaxed)
    }

    /// Formats all gauges, counters, and histograms in Prometheus text exposition format.
    #[must_use]
    #[allow(clippy::cast_precision_loss)]
    pub fn render_prometheus(&self) -> String {
        let mut out = String::with_capacity(2048);
        let id = self.node_id;

        let _ = writeln!(
            out,
            "# HELP ironledger_is_leader Whether this node is currently Raft leader (1=yes, 0=no)."
        );
        let _ = writeln!(out, "# TYPE ironledger_is_leader gauge");
        let _ = writeln!(
            out,
            "ironledger_is_leader{{node=\"{id}\"}} {}",
            u8::from(self.is_leader.load(Ordering::Relaxed))
        );

        let _ = writeln!(out, "# HELP ironledger_raft_term Current Raft term.");
        let _ = writeln!(out, "# TYPE ironledger_raft_term gauge");
        let _ = writeln!(
            out,
            "ironledger_raft_term{{node=\"{id}\"}} {}",
            self.current_term.load(Ordering::Relaxed)
        );

        let _ = writeln!(out, "# HELP ironledger_commit_index Raft commit index.");
        let _ = writeln!(out, "# TYPE ironledger_commit_index gauge");
        let _ = writeln!(
            out,
            "ironledger_commit_index{{node=\"{id}\"}} {}",
            self.commit_index.load(Ordering::Relaxed)
        );

        let _ = writeln!(out, "# HELP ironledger_last_applied Raft applied index.");
        let _ = writeln!(out, "# TYPE ironledger_last_applied gauge");
        let _ = writeln!(
            out,
            "ironledger_last_applied{{node=\"{id}\"}} {}",
            self.last_applied.load(Ordering::Relaxed)
        );

        let _ = writeln!(
            out,
            "# HELP ironledger_leader_changes_total Total leader transitions observed."
        );
        let _ = writeln!(out, "# TYPE ironledger_leader_changes_total counter");
        let _ = writeln!(
            out,
            "ironledger_leader_changes_total{{node=\"{id}\"}} {}",
            self.leader_changes_total.load(Ordering::Relaxed)
        );

        let _ = writeln!(
            out,
            "# HELP ironledger_transfers_total Total transfer commands committed."
        );
        let _ = writeln!(out, "# TYPE ironledger_transfers_total counter");
        let _ = writeln!(
            out,
            "ironledger_transfers_total{{node=\"{id}\"}} {}",
            self.transfers_total.load(Ordering::Relaxed)
        );

        let _ = writeln!(
            out,
            "# HELP ironledger_accounts_total Total account commands committed."
        );
        let _ = writeln!(out, "# TYPE ironledger_accounts_total counter");
        let _ = writeln!(
            out,
            "ironledger_accounts_total{{node=\"{id}\"}} {}",
            self.accounts_total.load(Ordering::Relaxed)
        );

        let _ = writeln!(
            out,
            "# HELP ironledger_storage_compactions_total Total LSM leveled compactions."
        );
        let _ = writeln!(out, "# TYPE ironledger_storage_compactions_total counter");
        let _ = writeln!(
            out,
            "ironledger_storage_compactions_total{{node=\"{id}\"}} {}",
            self.compactions_total.load(Ordering::Relaxed)
        );

        let _ = writeln!(
            out,
            "# HELP ironledger_memtable_bytes Current active MemTable size in bytes."
        );
        let _ = writeln!(out, "# TYPE ironledger_memtable_bytes gauge");
        let _ = writeln!(
            out,
            "ironledger_memtable_bytes{{node=\"{id}\"}} {}",
            self.memtable_bytes.load(Ordering::Relaxed)
        );

        let _ = writeln!(
            out,
            "# HELP ironledger_replication_lag Follower replication lag in log entries."
        );
        let _ = writeln!(out, "# TYPE ironledger_replication_lag gauge");
        if let Ok(lag) = self.replication_lag.lock() {
            for (peer, entries) in &*lag {
                let _ = writeln!(
                    out,
                    "ironledger_replication_lag{{node=\"{id}\",peer=\"{peer}\"}} {entries}"
                );
            }
        }

        let _ = writeln!(
            out,
            "# HELP ironledger_commit_latency_seconds Proposal commit latency histogram."
        );
        let _ = writeln!(out, "# TYPE ironledger_commit_latency_seconds histogram");
        for (idx, bound) in LATENCY_BUCKETS_SECS.iter().enumerate() {
            let _ = writeln!(
                out,
                "ironledger_commit_latency_seconds_bucket{{node=\"{id}\",le=\"{bound}\"}} {}",
                self.latency_buckets[idx].load(Ordering::Relaxed)
            );
        }
        let inf = self.latency_inf.load(Ordering::Relaxed);
        let _ = writeln!(
            out,
            "ironledger_commit_latency_seconds_bucket{{node=\"{id}\",le=\"+Inf\"}} {inf}"
        );
        let sum_secs = (self.latency_sum_micros.load(Ordering::Relaxed) as f64) / 1_000_000.0;
        let _ = writeln!(
            out,
            "ironledger_commit_latency_seconds_sum{{node=\"{id}\"}} {sum_secs:.6}"
        );
        let _ = writeln!(
            out,
            "ironledger_commit_latency_seconds_count{{node=\"{id}\"}} {}",
            self.latency_count.load(Ordering::Relaxed)
        );

        out
    }
}

/// Runs a lightweight HTTP/1.1 observability server for `/healthz`, `/readyz`, and `/metrics`.
pub async fn serve_http_observability(
    listener: TcpListener,
    metrics: Arc<NodeMetrics>,
    mut shutdown: tokio::sync::watch::Receiver<bool>,
) {
    loop {
        tokio::select! {
            _ = shutdown.changed() => {
                if *shutdown.borrow() {
                    break;
                }
            }
            accepted = listener.accept() => {
                match accepted {
                    Ok((mut stream, _addr)) => {
                        let metrics = Arc::clone(&metrics);
                        tokio::spawn(async move {
                            let mut buf = [0u8; 1024];
                            let Ok(n) = stream.read(&mut buf).await else { return; };
                            if n == 0 {
                                return;
                            }
                            let req = String::from_utf8_lossy(&buf[..n]);
                            let path = req
                                .lines()
                                .next()
                                .and_then(|line| line.split_whitespace().nth(1))
                                .unwrap_or("/");

                            let (status, content_type, body) = match path {
                                "/healthz" => ("200 OK", "text/plain", "ok\n".to_string()),
                                "/readyz" => {
                                    if metrics.is_ready() {
                                        ("200 OK", "text/plain", "ready\n".to_string())
                                    } else {
                                        ("503 Service Unavailable", "text/plain", "no leader\n".to_string())
                                    }
                                }
                                "/metrics" => (
                                    "200 OK",
                                    "text/plain; version=0.0.4",
                                    metrics.render_prometheus(),
                                ),
                                _ => ("404 Not Found", "text/plain", "not found\n".to_string()),
                            };

                            let resp = format!(
                                "HTTP/1.1 {status}\r\nContent-Type: {content_type}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                                body.len()
                            );
                            if let Err(e) = stream.write_all(resp.as_bytes()).await {
                                debug!(error = %e, "observability write error");
                            }
                        });
                    }
                    Err(e) => {
                        warn!(error = %e, "observability accept failed");
                        break;
                    }
                }
            }
        }
    }
}
