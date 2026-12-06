//! Node-to-node TCP transport using versioned binary frames (`il_proto::wire`).

use std::collections::HashMap;
use std::time::Duration;

use il_proto::{read_frame, write_frame, NodeEnvelope};
use il_raft::NodeId;
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{mpsc, watch};
use tracing::{debug, warn};

/// Peer network directory and outbound dispatch handles.
#[derive(Clone)]
pub struct PeerTransport {
    senders: HashMap<NodeId, mpsc::Sender<NodeEnvelope>>,
}

impl PeerTransport {
    /// Starts inbound TCP listener and background outbound peer sender loops.
    pub fn start(
        self_id: NodeId,
        listener: TcpListener,
        peer_raft_addrs: &HashMap<NodeId, String>,
        inbound_tx: mpsc::Sender<NodeEnvelope>,
        shutdown: &watch::Receiver<bool>,
    ) -> Self {
        let listen_shutdown = shutdown.clone();
        tokio::spawn(async move {
            accept_loop(self_id, listener, inbound_tx, listen_shutdown).await;
        });

        let mut senders = HashMap::new();
        for (&peer_id, addr) in peer_raft_addrs {
            if peer_id == self_id {
                continue;
            }
            let (tx, rx) = mpsc::channel(1024);
            senders.insert(peer_id, tx);
            let target_addr = addr.clone();
            let peer_shutdown = shutdown.clone();
            tokio::spawn(async move {
                peer_sender_loop(peer_id, target_addr, rx, peer_shutdown).await;
            });
        }

        Self { senders }
    }

    /// Non-blocking best-effort send of a Raft RPC envelope to `to`.
    /// Raft safely retries dropped messages on the next heartbeat/timeout.
    pub fn send(&self, to: NodeId, envelope: NodeEnvelope) {
        if let Some(tx) = self.senders.get(&to) {
            if let Err(err) = tx.try_send(envelope) {
                debug!(to, error = %err, "dropping outbound Raft frame on saturated/closed channel");
            }
        }
    }
}

async fn accept_loop(
    self_id: NodeId,
    listener: TcpListener,
    inbound_tx: mpsc::Sender<NodeEnvelope>,
    mut shutdown: watch::Receiver<bool>,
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
                    Ok((stream, remote)) => {
                        let _ = stream.set_nodelay(true);
                        let tx = inbound_tx.clone();
                        let conn_shutdown = shutdown.clone();
                        tokio::spawn(async move {
                            read_connection(self_id, stream, remote.to_string(), tx, conn_shutdown).await;
                        });
                    }
                    Err(e) => {
                        warn!(node = self_id, error = %e, "raft TCP accept error");
                        break;
                    }
                }
            }
        }
    }
}

async fn read_connection(
    self_id: NodeId,
    mut stream: TcpStream,
    remote: String,
    inbound_tx: mpsc::Sender<NodeEnvelope>,
    mut shutdown: watch::Receiver<bool>,
) {
    loop {
        tokio::select! {
            _ = shutdown.changed() => {
                if *shutdown.borrow() {
                    break;
                }
            }
            res = read_frame(&mut stream) => {
                match res {
                    Ok(Some(env)) => {
                        if inbound_tx.send(env).await.is_err() {
                            break;
                        }
                    }
                    Ok(None) => break,
                    Err(e) => {
                        debug!(node = self_id, %remote, error = %e, "inbound peer connection closed");
                        break;
                    }
                }
            }
        }
    }
}

async fn peer_sender_loop(
    peer_id: NodeId,
    addr: String,
    mut rx: mpsc::Receiver<NodeEnvelope>,
    mut shutdown: watch::Receiver<bool>,
) {
    let mut conn: Option<TcpStream> = None;

    loop {
        let env = tokio::select! {
            _ = shutdown.changed() => {
                if *shutdown.borrow() {
                    break;
                }
                continue;
            }
            maybe_env = rx.recv() => {
                match maybe_env {
                    Some(e) => e,
                    None => break,
                }
            }
        };

        if conn.is_none() {
            match tokio::time::timeout(Duration::from_millis(250), TcpStream::connect(&addr)).await
            {
                Ok(Ok(stream)) => {
                    let _ = stream.set_nodelay(true);
                    conn = Some(stream);
                }
                Ok(Err(e)) => {
                    debug!(peer = peer_id, %addr, error = %e, "peer connect failed");
                    continue;
                }
                Err(_) => {
                    debug!(peer = peer_id, %addr, "peer connect timed out");
                    continue;
                }
            }
        }

        if let Some(stream) = &mut conn {
            if let Err(e) = write_frame(stream, &env).await {
                debug!(peer = peer_id, error = %e, "peer write failed; resetting socket");
                conn = None;
            }
        }
    }
}
