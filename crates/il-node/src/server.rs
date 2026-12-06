//! Tokio node runtime wiring [`ReplicatedLedgerNode`], gRPC [`IronledgerServer`],
//! [`PeerTransport`], and [`NodeMetrics`].

use std::collections::HashMap;
use std::future::Future;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::pin::Pin;
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use il_ledger::{
    Account, CreateAccount, CreateTransfer, LedgerCommand, LedgerCommandOutput, NodeEffect,
    ReplicatedLedgerNode, Transfer,
};
use il_proto::{
    encode_account_result, encode_transfer_result, not_leader_status, AccountProto,
    CreateAccountsRequest, CreateAccountsResponse, CreateTransfersRequest, CreateTransfersResponse,
    GetAccountTransfersRequest, GetAccountTransfersResponse, GetClusterStatusRequest,
    GetClusterStatusResponse, IronledgerServer, IronledgerService, LookupAccountsRequest,
    LookupAccountsResponse, LookupTransfersRequest, LookupTransfersResponse, NodeEnvelope,
    TransferProto,
};
use il_raft::{NodeId, RaftConfig, RaftInput, RejectReason, Role};
use il_storage::{LocalFsStorage, LsmConfig};
use tokio::net::TcpListener;
use tokio::sync::{mpsc, oneshot, watch};
use tokio::task::JoinHandle;
use tonic::{Request, Response, Status};
use tracing::{error, info, warn};

use crate::metrics::{serve_http_observability, NodeMetrics};
use crate::transport::PeerTransport;

/// Peer definition in the static cluster topology.
#[derive(Debug, Clone)]
pub struct PeerSpec {
    /// Raft node ID.
    pub id: NodeId,
    /// `host:port` for node-to-node TCP Raft RPC.
    pub raft_addr: String,
    /// `http://host:port` for client gRPC redirects.
    pub grpc_addr: String,
}

/// Configuration for launching an Ironledger server node.
#[derive(Debug, Clone)]
pub struct NodeConfig {
    /// Local Raft node ID.
    pub node_id: NodeId,
    /// Full cluster topology (must include `node_id`).
    pub peers: Vec<PeerSpec>,
    /// Socket address to bind the gRPC client API server (`0.0.0.0:50051`).
    pub grpc_listen_addr: SocketAddr,
    /// Socket address to bind the internal Raft TCP listener (`0.0.0.0:6001`).
    pub raft_listen_addr: SocketAddr,
    /// Socket address to bind the HTTP `/healthz`, `/readyz`, `/metrics` server (`0.0.0.0:9090`).
    pub http_listen_addr: SocketAddr,
    /// Local storage directory for WAL, SSTables, and Manifest.
    pub data_dir: PathBuf,
    /// Raft tick interval (default 50 ms).
    pub tick_interval: Duration,
    /// Snapshot compaction interval in log entries (`0` disables periodic snapshots).
    pub snapshot_interval: u64,
    /// LSM storage configuration.
    pub lsm_config: LsmConfig,
}

enum ReadQuery {
    Accounts {
        ids: Vec<u128>,
        reply: oneshot::Sender<Result<Vec<Account>, Status>>,
    },
    Transfers {
        ids: Vec<u128>,
        reply: oneshot::Sender<Result<Vec<Transfer>, Status>>,
    },
    AccountTransfers {
        account_id: u128,
        cursor: Option<(u64, u128)>,
        limit: usize,
        reply: oneshot::Sender<Result<Vec<Transfer>, Status>>,
    },
}

enum ActorCmd {
    Propose {
        cmd: LedgerCommand,
        reply: oneshot::Sender<Result<LedgerCommandOutput, Status>>,
    },
    Read {
        query: ReadQuery,
    },
    Status {
        reply: oneshot::Sender<GetClusterStatusResponse>,
    },
}

/// Running node handle supporting clean shutdown and inspection of bound addresses.
pub struct RunningNode {
    /// Bound gRPC client endpoint address.
    pub grpc_addr: SocketAddr,
    /// Bound internal Raft TCP address.
    pub raft_addr: SocketAddr,
    /// Bound HTTP observability address.
    pub http_addr: SocketAddr,
    /// Prometheus telemetry handle.
    pub metrics: Arc<NodeMetrics>,
    shutdown_tx: watch::Sender<bool>,
    tasks: Vec<JoinHandle<()>>,
}

impl RunningNode {
    /// Signals graceful shutdown and awaits background server tasks.
    pub async fn shutdown(self) {
        let _ = self.shutdown_tx.send(true);
        for task in self.tasks {
            let _ = task.await;
        }
    }
}

/// Starts an Ironledger server node, binding gRPC, Raft TCP, and HTTP observability listeners.
pub async fn start_node(
    config: NodeConfig,
) -> Result<RunningNode, Box<dyn std::error::Error + Send + Sync>> {
    let voters: Vec<NodeId> = config.peers.iter().map(|p| p.id).collect();
    let mut raft_cfg = RaftConfig::new(config.node_id, voters);
    raft_cfg.election_timeout_min = 8;
    raft_cfg.election_timeout_max = 16;
    raft_cfg.heartbeat_interval = 2;

    let peer_raft_addrs: HashMap<NodeId, String> = config
        .peers
        .iter()
        .map(|p| (p.id, p.raft_addr.clone()))
        .collect();
    let peer_grpc_addrs: HashMap<NodeId, String> = config
        .peers
        .iter()
        .map(|p| (p.id, p.grpc_addr.clone()))
        .collect();

    let storage_backend = LocalFsStorage::open(&config.data_dir)?;
    let ledger_node = ReplicatedLedgerNode::open(
        storage_backend,
        raft_cfg,
        config.lsm_config.clone(),
        config.snapshot_interval,
    )?;

    let raft_listener = TcpListener::bind(config.raft_listen_addr).await?;
    let actual_raft_addr = raft_listener.local_addr()?;

    let grpc_listener = TcpListener::bind(config.grpc_listen_addr).await?;
    let actual_grpc_addr = grpc_listener.local_addr()?;

    let http_listener = TcpListener::bind(config.http_listen_addr).await?;
    let actual_http_addr = http_listener.local_addr()?;

    let metrics = NodeMetrics::new(config.node_id);
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let (inbound_tx, inbound_rx) = mpsc::channel::<NodeEnvelope>(2048);
    let (actor_tx, actor_rx) = mpsc::channel::<ActorCmd>(2048);

    let transport = PeerTransport::start(
        config.node_id,
        raft_listener,
        &peer_raft_addrs,
        inbound_tx,
        &shutdown_rx,
    );

    let actor_metrics = Arc::clone(&metrics);
    let actor_shutdown = shutdown_rx.clone();
    let tick_interval = config.tick_interval;
    let actor_task = tokio::spawn(async move {
        run_node_actor(
            ledger_node,
            transport,
            peer_grpc_addrs,
            actor_metrics,
            tick_interval,
            inbound_rx,
            actor_rx,
            actor_shutdown,
        )
        .await;
    });

    let http_metrics = Arc::clone(&metrics);
    let http_shutdown = shutdown_rx.clone();
    let http_task = tokio::spawn(async move {
        serve_http_observability(http_listener, http_metrics, http_shutdown).await;
    });

    let grpc_service = GrpcHandler {
        actor_tx,
        metrics: Arc::clone(&metrics),
    };
    let mut grpc_shutdown = shutdown_rx.clone();
    let incoming = TcpListenerStream::new(grpc_listener);
    let grpc_task = tokio::spawn(async move {
        let server = tonic::transport::Server::builder()
            .add_service(IronledgerServer::new(grpc_service))
            .serve_with_incoming_shutdown(incoming, async move {
                while !*grpc_shutdown.borrow() {
                    if grpc_shutdown.changed().await.is_err() {
                        break;
                    }
                }
            });
        if let Err(e) = server.await {
            error!(error = %e, "gRPC server exited with error");
        }
    });

    info!(
        node_id = config.node_id,
        %actual_grpc_addr,
        %actual_raft_addr,
        %actual_http_addr,
        "Ironledger node started"
    );

    Ok(RunningNode {
        grpc_addr: actual_grpc_addr,
        raft_addr: actual_raft_addr,
        http_addr: actual_http_addr,
        metrics,
        shutdown_tx,
        tasks: vec![actor_task, http_task, grpc_task],
    })
}

struct TcpListenerStream {
    listener: TcpListener,
}

impl TcpListenerStream {
    fn new(listener: TcpListener) -> Self {
        Self { listener }
    }
}

impl tonic::codegen::tokio_stream::Stream for TcpListenerStream {
    type Item = Result<tokio::net::TcpStream, std::io::Error>;

    fn poll_next(
        self: Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Option<Self::Item>> {
        match self.listener.poll_accept(cx) {
            std::task::Poll::Ready(Ok((stream, _))) => {
                let _ = stream.set_nodelay(true);
                std::task::Poll::Ready(Some(Ok(stream)))
            }
            std::task::Poll::Ready(Err(e)) => std::task::Poll::Ready(Some(Err(e))),
            std::task::Poll::Pending => std::task::Poll::Pending,
        }
    }
}

struct PendingProposal {
    started: Instant,
    reply: oneshot::Sender<Result<LedgerCommandOutput, Status>>,
}

#[allow(clippy::too_many_arguments)]
async fn run_node_actor(
    mut node: ReplicatedLedgerNode<LocalFsStorage>,
    transport: PeerTransport,
    peer_grpc_addrs: HashMap<NodeId, String>,
    metrics: Arc<NodeMetrics>,
    tick_interval: Duration,
    mut inbound_rx: mpsc::Receiver<NodeEnvelope>,
    mut cmd_rx: mpsc::Receiver<ActorCmd>,
    mut shutdown: watch::Receiver<bool>,
) {
    let mut ticker = tokio::time::interval(tick_interval);
    let mut next_req_id: u64 = 1;
    let mut next_read_id: u64 = 1;
    let mut last_ts: u64 = 0;
    let mut prev_leader: Option<NodeId> = None;

    let mut pending_proposals: HashMap<u64, PendingProposal> = HashMap::new();
    let mut pending_reads: HashMap<u64, ReadQuery> = HashMap::new();

    loop {
        tokio::select! {
            _ = shutdown.changed() => {
                if *shutdown.borrow() {
                    break;
                }
            }
            _ = ticker.tick() => {
                match node.step(RaftInput::Tick) {
                    Ok(effs) => {
                        dispatch_effects(
                            &node,
                            effs,
                            &transport,
                            &peer_grpc_addrs,
                            &metrics,
                            &mut pending_proposals,
                            &mut pending_reads,
                        );
                    }
                    Err(e) => {
                        error!(node = node.id(), error = %e, "fatal storage/node error during tick");
                        break;
                    }
                }
            }
            Some(env) = inbound_rx.recv() => {
                match node.step(RaftInput::Message { from: env.from, msg: env.msg }) {
                    Ok(effs) => {
                        dispatch_effects(
                            &node,
                            effs,
                            &transport,
                            &peer_grpc_addrs,
                            &metrics,
                            &mut pending_proposals,
                            &mut pending_reads,
                        );
                    }
                    Err(e) => {
                        error!(node = node.id(), error = %e, "fatal storage/node error on inbound RPC");
                        break;
                    }
                }
            }
            Some(cmd) = cmd_rx.recv() => {
                match cmd {
                    ActorCmd::Propose { cmd: ledger_cmd, reply } => {
                        if node.role() != Role::Leader {
                            let lid = node.leader_id();
                            let laddr = lid.and_then(|id| peer_grpc_addrs.get(&id)).map(String::as_str);
                            let _ = reply.send(Err(not_leader_status(lid, laddr)));
                            continue;
                        }
                        let req_id = next_req_id;
                        next_req_id += 1;
                        let now_ns = SystemTime::now()
                            .duration_since(UNIX_EPOCH)
                            .unwrap_or_default()
                            .as_nanos() as u64;
                        let ts = now_ns.max(last_ts + 1);
                        last_ts = ts;

                        pending_proposals.insert(req_id, PendingProposal {
                            started: Instant::now(),
                            reply,
                        });
                        match node.propose(req_id, ts, &ledger_cmd) {
                            Ok(effs) => {
                                dispatch_effects(
                                    &node,
                                    effs,
                                    &transport,
                                    &peer_grpc_addrs,
                                    &metrics,
                                    &mut pending_proposals,
                                    &mut pending_reads,
                                );
                            }
                            Err(e) => {
                                if let Some(p) = pending_proposals.remove(&req_id) {
                                    let _ = p.reply.send(Err(Status::internal(e.to_string())));
                                }
                                error!(node = node.id(), error = %e, "fatal error proposing command");
                                break;
                            }
                        }
                    }
                    ActorCmd::Read { query } => {
                        if node.role() != Role::Leader {
                            let lid = node.leader_id();
                            let laddr = lid.and_then(|id| peer_grpc_addrs.get(&id)).map(String::as_str);
                            reply_read_err(query, not_leader_status(lid, laddr));
                            continue;
                        }
                        let read_id = next_read_id;
                        next_read_id += 1;
                        pending_reads.insert(read_id, query);
                        match node.step(RaftInput::ReadIndex { read_id }) {
                            Ok(effs) => {
                                dispatch_effects(
                                    &node,
                                    effs,
                                    &transport,
                                    &peer_grpc_addrs,
                                    &metrics,
                                    &mut pending_proposals,
                                    &mut pending_reads,
                                );
                            }
                            Err(e) => {
                                if let Some(q) = pending_reads.remove(&read_id) {
                                    reply_read_err(q, Status::internal(e.to_string()));
                                }
                                break;
                            }
                        }
                    }
                    ActorCmd::Status { reply } => {
                        let lid = node.leader_id();
                        let laddr = lid
                            .and_then(|id| peer_grpc_addrs.get(&id))
                            .cloned()
                            .unwrap_or_default();
                        let resp = GetClusterStatusResponse {
                            node_id: node.id(),
                            role: format!("{:?}", node.role()),
                            current_term: node.raft().current_term(),
                            leader_id: lid.unwrap_or(0),
                            leader_grpc_addr: laddr,
                            commit_index: node.raft().commit_index(),
                            last_applied: node.raft().last_applied(),
                            account_count: node.ledger().account_count() as u64,
                            transfer_count: node.ledger().transfer_count() as u64,
                        };
                        let _ = reply.send(resp);
                    }
                }
            }
        }

        // Update observability gauges and fail stale pending proposals if leadership was lost.
        let cur_leader = node.leader_id();
        if cur_leader != prev_leader {
            if cur_leader.is_some() {
                metrics.inc_leader_changes();
            }
            prev_leader = cur_leader;
        }
        if node.role() != Role::Leader && !pending_proposals.is_empty() {
            let laddr = cur_leader
                .and_then(|id| peer_grpc_addrs.get(&id))
                .map(String::as_str);
            for (_, p) in pending_proposals.drain() {
                let _ = p.reply.send(Err(not_leader_status(cur_leader, laddr)));
            }
        }

        metrics.update_raft_state(
            node.role() == Role::Leader,
            cur_leader.is_some(),
            node.raft().current_term(),
            node.raft().commit_index(),
            node.raft().last_applied(),
            node.raft().replication_lag(),
        );
        let st = node.storage().stats();
        metrics.update_storage_stats(st.compactions_completed, st.memtable_bytes);
    }

    // Fail any in-flight client requests cleanly on shutdown.
    for (_, p) in pending_proposals.drain() {
        let _ = p.reply.send(Err(Status::unavailable("node shutting down")));
    }
    for (_, q) in pending_reads.drain() {
        reply_read_err(q, Status::unavailable("node shutting down"));
    }
    warn!(node = node.id(), "node actor exited");
}

fn dispatch_effects(
    node: &ReplicatedLedgerNode<LocalFsStorage>,
    effects: Vec<NodeEffect>,
    transport: &PeerTransport,
    peer_grpc_addrs: &HashMap<NodeId, String>,
    metrics: &NodeMetrics,
    pending_proposals: &mut HashMap<u64, PendingProposal>,
    pending_reads: &mut HashMap<u64, ReadQuery>,
) {
    let self_id = node.id();
    for eff in effects {
        match eff {
            NodeEffect::SendMessage { to, msg } => {
                transport.send(to, NodeEnvelope { from: self_id, msg });
            }
            NodeEffect::CommandCommitted {
                client_req_id,
                output,
            } => {
                match &output {
                    LedgerCommandOutput::Accounts(v) => metrics.add_accounts(v.len() as u64),
                    LedgerCommandOutput::Transfers(v) => metrics.add_transfers(v.len() as u64),
                }
                if let Some(p) = pending_proposals.remove(&client_req_id) {
                    let micros = p.started.elapsed().as_micros() as u64;
                    metrics.observe_commit_latency_micros(micros);
                    let _ = p.reply.send(Ok(output));
                }
            }
            NodeEffect::RequestRejected { req_id, reason } => {
                let status = match reason {
                    RejectReason::NotLeader { leader_hint } => {
                        let laddr = leader_hint
                            .and_then(|id| peer_grpc_addrs.get(&id))
                            .map(String::as_str);
                        not_leader_status(leader_hint, laddr)
                    }
                    RejectReason::LeaderNotReady => {
                        Status::unavailable("leader warming up (noop commit pending)")
                    }
                };
                if let Some(p) = pending_proposals.remove(&req_id) {
                    let _ = p.reply.send(Err(status.clone()));
                }
                if let Some(q) = pending_reads.remove(&req_id) {
                    reply_read_err(q, status);
                }
            }
            NodeEffect::ReadIndexReady { read_id, .. } => {
                if let Some(q) = pending_reads.remove(&read_id) {
                    serve_read_query(node, q);
                }
            }
        }
    }
}

fn serve_read_query(node: &ReplicatedLedgerNode<LocalFsStorage>, query: ReadQuery) {
    let ledger = node.ledger();
    match query {
        ReadQuery::Accounts { ids, reply } => {
            let found = ids
                .into_iter()
                .filter_map(|id| ledger.lookup_account(id).cloned())
                .collect();
            let _ = reply.send(Ok(found));
        }
        ReadQuery::Transfers { ids, reply } => {
            let found = ids
                .into_iter()
                .filter_map(|id| ledger.lookup_transfer(id).cloned())
                .collect();
            let _ = reply.send(Ok(found));
        }
        ReadQuery::AccountTransfers {
            account_id,
            cursor,
            limit,
            reply,
        } => {
            let found = ledger
                .get_account_transfers(account_id, cursor, limit)
                .into_iter()
                .cloned()
                .collect();
            let _ = reply.send(Ok(found));
        }
    }
}

fn reply_read_err(query: ReadQuery, status: Status) {
    match query {
        ReadQuery::Accounts { reply, .. } => {
            let _ = reply.send(Err(status));
        }
        ReadQuery::Transfers { reply, .. } | ReadQuery::AccountTransfers { reply, .. } => {
            let _ = reply.send(Err(status));
        }
    }
}

#[derive(Clone)]
struct GrpcHandler {
    actor_tx: mpsc::Sender<ActorCmd>,
    metrics: Arc<NodeMetrics>,
}

impl IronledgerService for GrpcHandler {
    fn create_accounts(
        &self,
        request: Request<CreateAccountsRequest>,
    ) -> Pin<Box<dyn Future<Output = Result<Response<CreateAccountsResponse>, Status>> + Send>>
    {
        let tx = self.actor_tx.clone();
        Box::pin(async move {
            let accounts: Vec<CreateAccount> = request
                .into_inner()
                .accounts
                .into_iter()
                .map(Into::into)
                .collect();
            let (reply_tx, reply_rx) = oneshot::channel();
            tx.send(ActorCmd::Propose {
                cmd: LedgerCommand::CreateAccounts(accounts),
                reply: reply_tx,
            })
            .await
            .map_err(|_| Status::unavailable("node actor unavailable"))?;

            let output = reply_rx
                .await
                .map_err(|_| Status::unavailable("proposal dropped"))??;
            match output {
                LedgerCommandOutput::Accounts(res) => Ok(Response::new(CreateAccountsResponse {
                    results: res.into_iter().map(encode_account_result).collect(),
                })),
                LedgerCommandOutput::Transfers(_) => {
                    Err(Status::internal("unexpected output type"))
                }
            }
        })
    }

    fn create_transfers(
        &self,
        request: Request<CreateTransfersRequest>,
    ) -> Pin<Box<dyn Future<Output = Result<Response<CreateTransfersResponse>, Status>> + Send>>
    {
        let tx = self.actor_tx.clone();
        Box::pin(async move {
            let raw = request.into_inner().transfers;
            let mut transfers = Vec::with_capacity(raw.len());
            for item in raw {
                transfers.push(CreateTransfer::try_from(item)?);
            }
            let (reply_tx, reply_rx) = oneshot::channel();
            tx.send(ActorCmd::Propose {
                cmd: LedgerCommand::CreateTransfers(transfers),
                reply: reply_tx,
            })
            .await
            .map_err(|_| Status::unavailable("node actor unavailable"))?;

            let output = reply_rx
                .await
                .map_err(|_| Status::unavailable("proposal dropped"))??;
            match output {
                LedgerCommandOutput::Transfers(res) => Ok(Response::new(CreateTransfersResponse {
                    results: res.into_iter().map(encode_transfer_result).collect(),
                })),
                LedgerCommandOutput::Accounts(_) => Err(Status::internal("unexpected output type")),
            }
        })
    }

    fn lookup_accounts(
        &self,
        request: Request<LookupAccountsRequest>,
    ) -> Pin<Box<dyn Future<Output = Result<Response<LookupAccountsResponse>, Status>> + Send>>
    {
        let tx = self.actor_tx.clone();
        Box::pin(async move {
            let ids: Vec<u128> = request
                .into_inner()
                .ids
                .into_iter()
                .map(Into::into)
                .collect();
            let (reply_tx, reply_rx) = oneshot::channel();
            tx.send(ActorCmd::Read {
                query: ReadQuery::Accounts {
                    ids,
                    reply: reply_tx,
                },
            })
            .await
            .map_err(|_| Status::unavailable("node actor unavailable"))?;
            let accounts = reply_rx
                .await
                .map_err(|_| Status::unavailable("read dropped"))??;
            Ok(Response::new(LookupAccountsResponse {
                accounts: accounts.iter().map(AccountProto::from).collect(),
            }))
        })
    }

    fn lookup_transfers(
        &self,
        request: Request<LookupTransfersRequest>,
    ) -> Pin<Box<dyn Future<Output = Result<Response<LookupTransfersResponse>, Status>> + Send>>
    {
        let tx = self.actor_tx.clone();
        Box::pin(async move {
            let ids: Vec<u128> = request
                .into_inner()
                .ids
                .into_iter()
                .map(Into::into)
                .collect();
            let (reply_tx, reply_rx) = oneshot::channel();
            tx.send(ActorCmd::Read {
                query: ReadQuery::Transfers {
                    ids,
                    reply: reply_tx,
                },
            })
            .await
            .map_err(|_| Status::unavailable("node actor unavailable"))?;
            let transfers = reply_rx
                .await
                .map_err(|_| Status::unavailable("read dropped"))??;
            Ok(Response::new(LookupTransfersResponse {
                transfers: transfers.iter().map(TransferProto::from).collect(),
            }))
        })
    }

    fn get_account_transfers(
        &self,
        request: Request<GetAccountTransfersRequest>,
    ) -> Pin<Box<dyn Future<Output = Result<Response<GetAccountTransfersResponse>, Status>> + Send>>
    {
        let tx = self.actor_tx.clone();
        Box::pin(async move {
            let req = request.into_inner();
            let account_id = req.account_id.map_or(0, Into::into);
            let cursor = if req.has_cursor {
                Some((
                    req.cursor_timestamp,
                    req.cursor_transfer_id.map_or(0, Into::into),
                ))
            } else {
                None
            };
            let limit = req.limit.clamp(1, 1000) as usize;
            let (reply_tx, reply_rx) = oneshot::channel();
            tx.send(ActorCmd::Read {
                query: ReadQuery::AccountTransfers {
                    account_id,
                    cursor,
                    limit,
                    reply: reply_tx,
                },
            })
            .await
            .map_err(|_| Status::unavailable("node actor unavailable"))?;
            let transfers = reply_rx
                .await
                .map_err(|_| Status::unavailable("read dropped"))??;
            Ok(Response::new(GetAccountTransfersResponse {
                transfers: transfers.iter().map(TransferProto::from).collect(),
            }))
        })
    }

    fn get_cluster_status(
        &self,
        _request: Request<GetClusterStatusRequest>,
    ) -> Pin<Box<dyn Future<Output = Result<Response<GetClusterStatusResponse>, Status>> + Send>>
    {
        let tx = self.actor_tx.clone();
        let _metrics = Arc::clone(&self.metrics);
        Box::pin(async move {
            let (reply_tx, reply_rx) = oneshot::channel();
            tx.send(ActorCmd::Status { reply: reply_tx })
                .await
                .map_err(|_| Status::unavailable("node actor unavailable"))?;
            let resp = reply_rx
                .await
                .map_err(|_| Status::unavailable("status dropped"))?;
            Ok(Response::new(resp))
        })
    }
}
