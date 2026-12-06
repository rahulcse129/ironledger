//! `ironledger-node` server binary entrypoint.

#![forbid(unsafe_code)]
#![warn(missing_docs)]

use std::net::SocketAddr;
use std::path::PathBuf;
use std::time::Duration;

use clap::Parser;
use il_node::{start_node, NodeConfig, PeerSpec};
use il_storage::{FsyncPolicy, LsmConfig};
use tracing_subscriber::EnvFilter;

#[derive(Debug, Parser)]
#[command(
    name = "ironledger-node",
    about = "Ironledger replicated double-entry ledger node"
)]
struct Args {
    /// Local Raft node ID (1-based).
    #[arg(long, env = "IRONLEDGER_NODE_ID")]
    node_id: u64,

    /// Comma-separated cluster peer list: `id@raft_host:port@http://grpc_host:port`.
    #[arg(long, env = "IRONLEDGER_PEERS")]
    peers: String,

    /// gRPC listen address for client API.
    #[arg(long, env = "IRONLEDGER_GRPC_LISTEN", default_value = "0.0.0.0:50051")]
    grpc_listen: SocketAddr,

    /// Internal TCP listen address for node-to-node Raft RPC.
    #[arg(long, env = "IRONLEDGER_RAFT_LISTEN", default_value = "0.0.0.0:6001")]
    raft_listen: SocketAddr,

    /// HTTP listen address for `/healthz`, `/readyz`, and `/metrics`.
    #[arg(long, env = "IRONLEDGER_HTTP_LISTEN", default_value = "0.0.0.0:9090")]
    http_listen: SocketAddr,

    /// Directory for WAL, SSTables, and Manifest.
    #[arg(
        long,
        env = "IRONLEDGER_DATA_DIR",
        default_value = "/var/lib/ironledger"
    )]
    data_dir: PathBuf,

    /// WAL fsync policy (`every-write`, `batch:N`, `never`).
    #[arg(long, env = "IRONLEDGER_FSYNC", default_value = "every-write")]
    fsync: String,

    /// Raft tick interval in milliseconds.
    #[arg(long, env = "IRONLEDGER_TICK_MS", default_value_t = 50)]
    tick_ms: u64,

    /// Snapshot compaction interval in committed log entries.
    #[arg(long, env = "IRONLEDGER_SNAPSHOT_INTERVAL", default_value_t = 1000)]
    snapshot_interval: u64,

    /// Emit JSON structured logs (recommended for AWS CloudWatch / ECS / EKS).
    #[arg(long, env = "IRONLEDGER_JSON_LOGS", default_value_t = false)]
    json_logs: bool,
}

fn parse_peers(raw: &str) -> Result<Vec<PeerSpec>, String> {
    let mut specs = Vec::new();
    for part in raw.split(',').map(str::trim).filter(|s| !s.is_empty()) {
        let fields: Vec<&str> = part.split('@').collect();
        if fields.len() != 3 {
            return Err(format!(
                "invalid peer spec '{part}'; expected id@raft_addr@http://grpc_addr"
            ));
        }
        let id: u64 = fields[0]
            .parse()
            .map_err(|e| format!("invalid peer id '{}': {e}", fields[0]))?;
        specs.push(PeerSpec {
            id,
            raft_addr: fields[1].to_string(),
            grpc_addr: fields[2].to_string(),
        });
    }
    if specs.is_empty() {
        return Err("at least one peer must be configured".to_string());
    }
    Ok(specs)
}

fn parse_fsync(raw: &str) -> Result<FsyncPolicy, String> {
    if raw.eq_ignore_ascii_case("every-write") {
        Ok(FsyncPolicy::EveryWrite)
    } else if raw.eq_ignore_ascii_case("never") {
        Ok(FsyncPolicy::Never)
    } else if let Some(n) = raw.strip_prefix("batch:") {
        let count: usize = n
            .parse()
            .map_err(|e| format!("invalid batch fsync count '{n}': {e}"))?;
        Ok(FsyncPolicy::BatchRecords(count))
    } else {
        Err(format!(
            "invalid fsync policy '{raw}'; expected every-write, batch:N, or never"
        ))
    }
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let args = Args::parse();

    let env_filter = EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info"));
    if args.json_logs {
        tracing_subscriber::fmt()
            .with_env_filter(env_filter)
            .json()
            .init();
    } else {
        tracing_subscriber::fmt().with_env_filter(env_filter).init();
    }

    let peers = parse_peers(&args.peers)?;
    let fsync_policy = parse_fsync(&args.fsync)?;
    let lsm_config = LsmConfig {
        fsync_policy,
        ..LsmConfig::default()
    };

    let running = start_node(NodeConfig {
        node_id: args.node_id,
        peers,
        grpc_listen_addr: args.grpc_listen,
        raft_listen_addr: args.raft_listen,
        http_listen_addr: args.http_listen,
        data_dir: args.data_dir,
        tick_interval: Duration::from_millis(args.tick_ms),
        snapshot_interval: args.snapshot_interval,
        lsm_config,
    })
    .await?;

    tokio::signal::ctrl_c().await?;
    running.shutdown().await;
    Ok(())
}
