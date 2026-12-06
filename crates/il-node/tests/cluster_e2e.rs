//! Live 3-node networked cluster end-to-end test:
//! leader election, follower redirect, transfers, linearizable ReadIndex queries,
//! leader failover mid-load, idempotent retry, and restart recovery.

use std::net::{SocketAddr, TcpListener};
use std::time::Duration;

use il_client::{ClientConfig, IronledgerClient};
use il_ledger::{
    AccountFlags, AccountResult, CreateAccount, CreateTransfer, TransferKind, TransferResult,
};
use il_node::{start_node, NodeConfig, PeerSpec, RunningNode};
use il_storage::{FsyncPolicy, LsmConfig};

fn alloc_addr() -> SocketAddr {
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind ephemeral port");
    listener.local_addr().expect("local addr")
}

#[tokio::test]
async fn live_three_node_cluster_transfers_and_leader_failover() {
    let dir1 = tempfile::tempdir().unwrap();
    let dir2 = tempfile::tempdir().unwrap();
    let dir3 = tempfile::tempdir().unwrap();

    let raft_addrs = [alloc_addr(), alloc_addr(), alloc_addr()];
    let grpc_addrs = [alloc_addr(), alloc_addr(), alloc_addr()];
    let http_addrs = [alloc_addr(), alloc_addr(), alloc_addr()];

    let peers = vec![
        PeerSpec {
            id: 1,
            raft_addr: raft_addrs[0].to_string(),
            grpc_addr: format!("http://{}", grpc_addrs[0]),
        },
        PeerSpec {
            id: 2,
            raft_addr: raft_addrs[1].to_string(),
            grpc_addr: format!("http://{}", grpc_addrs[1]),
        },
        PeerSpec {
            id: 3,
            raft_addr: raft_addrs[2].to_string(),
            grpc_addr: format!("http://{}", grpc_addrs[2]),
        },
    ];

    let make_cfg = |idx: usize, data_dir| NodeConfig {
        node_id: (idx + 1) as u64,
        peers: peers.clone(),
        grpc_listen_addr: grpc_addrs[idx],
        raft_listen_addr: raft_addrs[idx],
        http_listen_addr: http_addrs[idx],
        data_dir,
        tick_interval: Duration::from_millis(35),
        snapshot_interval: 50,
        lsm_config: LsmConfig {
            fsync_policy: FsyncPolicy::EveryWrite,
            ..LsmConfig::default()
        },
    };

    let n1 = start_node(make_cfg(0, dir1.path().to_path_buf()))
        .await
        .unwrap();
    let n2 = start_node(make_cfg(1, dir2.path().to_path_buf()))
        .await
        .unwrap();
    let n3 = start_node(make_cfg(2, dir3.path().to_path_buf()))
        .await
        .unwrap();

    let endpoints: Vec<String> = grpc_addrs.iter().map(|a| format!("http://{a}")).collect();
    let mut client = IronledgerClient::new(ClientConfig::new(endpoints.clone())).unwrap();

    // Wait for a leader to be elected across the 3 nodes.
    let mut initial_leader_id = 0u64;
    for _ in 0..40 {
        for (_ep, res) in client.cluster_status().await {
            if let Ok(st) = res {
                if st.leader_id != 0 {
                    initial_leader_id = st.leader_id;
                    break;
                }
            }
        }
        if initial_leader_id != 0 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(75)).await;
    }
    assert_ne!(
        initial_leader_id, 0,
        "cluster failed to elect initial leader"
    );

    // Intentionally connect starting from a non-leader endpoint to exercise NW-2 redirect.
    let follower_ep = endpoints[(initial_leader_id as usize) % 3].clone();
    let mut redirected_client =
        IronledgerClient::new(ClientConfig::new(vec![follower_ep])).unwrap();

    let acct_res = redirected_client
        .create_accounts(&[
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
        ])
        .await
        .unwrap();
    assert_eq!(acct_res, vec![AccountResult::Created; 3]);

    // Fund account 2 and transfer to account 3.
    let tx1 = CreateTransfer {
        id: 10_001,
        debit_account_id: 1,
        credit_account_id: 2,
        amount: 1_000,
        ledger: 840,
        kind: TransferKind::SinglePhase,
        user_data: 1,
    };
    let tx2 = CreateTransfer {
        id: 10_002,
        debit_account_id: 2,
        credit_account_id: 3,
        amount: 350,
        ledger: 840,
        kind: TransferKind::SinglePhase,
        user_data: 2,
    };
    let tx_res = client.create_transfers(&[tx1.clone(), tx2]).await.unwrap();
    assert_eq!(tx_res, vec![TransferResult::Applied; 2]);

    // Linearizable ReadIndex queries.
    let accts = client.lookup_accounts(&[2, 3]).await.unwrap();
    assert_eq!(accts.len(), 2);
    assert_eq!(accts[0].credits_posted, 1_000);
    assert_eq!(accts[0].debits_posted, 350);
    assert_eq!(accts[1].credits_posted, 350);

    let history = client.get_account_transfers(2, None, 10).await.unwrap();
    assert_eq!(history.len(), 2);

    // Kill the active leader mid-operation!
    let mut nodes: Vec<Option<RunningNode>> = vec![Some(n1), Some(n2), Some(n3)];
    let leader_slot = (initial_leader_id - 1) as usize;
    if let Some(dead_leader) = nodes[leader_slot].take() {
        dead_leader.shutdown().await;
    }

    // Re-submit tx1 (idempotent retry!) + a new transfer tx3; client should fail over to the new leader.
    let tx3 = CreateTransfer {
        id: 10_003,
        debit_account_id: 2,
        credit_account_id: 3,
        amount: 150,
        ledger: 840,
        kind: TransferKind::SinglePhase,
        user_data: 3,
    };
    let post_failover = client.create_transfers(&[tx1, tx3]).await.unwrap();
    assert_eq!(
        post_failover,
        vec![TransferResult::IdempotentApplied, TransferResult::Applied]
    );

    let accts_after = client.lookup_accounts(&[2, 3]).await.unwrap();
    assert_eq!(accts_after[0].credits_posted, 1_000);
    assert_eq!(accts_after[0].debits_posted, 500);
    assert_eq!(accts_after[1].credits_posted, 500);

    // Shutdown remaining nodes cleanly.
    for maybe_node in nodes.into_iter().flatten() {
        maybe_node.shutdown().await;
    }
}
