//! Integration tests for `il-raft`.

use bytes::Bytes;
use il_raft::{
    AppendEntriesReq, EntryPayload, HardState, LogEntry, RaftAction, RaftConfig, RaftCore,
    RaftInput, RaftMessage, RejectReason, Role, Snapshot, SnapshotMeta,
};

#[test]
fn three_node_election_replication_snapshot_and_read_index() {
    let voters = vec![1, 2, 3];
    let mut nodes = vec![
        RaftCore::new(
            RaftConfig {
                pre_vote: false,
                ..RaftConfig::new(1, voters.clone())
            },
            HardState::default(),
            SnapshotMeta::default(),
            Vec::new(),
        ),
        RaftCore::new(
            RaftConfig {
                pre_vote: false,
                ..RaftConfig::new(2, voters.clone())
            },
            HardState::default(),
            SnapshotMeta::default(),
            Vec::new(),
        ),
        RaftCore::new(
            RaftConfig {
                pre_vote: false,
                ..RaftConfig::new(3, voters)
            },
            HardState::default(),
            SnapshotMeta::default(),
            Vec::new(),
        ),
    ];

    // Step ticks and route messages until a leader emerges.
    let mut queue: Vec<(u64, u64, RaftMessage)> = Vec::new();
    let mut leader_idx = None;
    for _ in 0..80 {
        for n in &mut nodes {
            for a in n.step(RaftInput::Tick) {
                if let RaftAction::SendMessage { to, msg } = a {
                    queue.push((n.id(), to, msg));
                }
            }
        }
        while let Some((from, to, msg)) = queue.pop() {
            let target = &mut nodes[(to - 1) as usize];
            for a in target.step(RaftInput::Message { from, msg }) {
                if let RaftAction::SendMessage { to: next_to, msg } = a {
                    queue.push((target.id(), next_to, msg));
                }
            }
        }
        if let Some(pos) = nodes.iter().position(|n| n.role() == Role::Leader) {
            leader_idx = Some(pos);
            break;
        }
    }
    let l_idx = leader_idx.expect("cluster must elect a leader");

    // Pump heartbeats so noop commits and ReadIndex becomes ready.
    for _ in 0..10 {
        for n in &mut nodes {
            for a in n.step(RaftInput::Tick) {
                if let RaftAction::SendMessage { to, msg } = a {
                    queue.push((n.id(), to, msg));
                }
            }
        }
        while let Some((from, to, msg)) = queue.pop() {
            let target = &mut nodes[(to - 1) as usize];
            for a in target.step(RaftInput::Message { from, msg }) {
                if let RaftAction::SendMessage { to: next_to, msg } = a {
                    queue.push((target.id(), next_to, msg));
                }
            }
        }
    }

    // Propose a command and issue ReadIndex on leader.
    let leader_id = nodes[l_idx].id();
    let follower_idx = (l_idx + 1) % 3;

    // Non-leader rejects ReadIndex with leader hint.
    let rej = nodes[follower_idx].step(RaftInput::ReadIndex { read_id: 99 });
    assert!(matches!(
        rej.as_slice(),
        [RaftAction::RejectRequest {
            req_id: 99,
            reason: RejectReason::NotLeader {
                leader_hint: Some(hint)
            }
        }] if *hint == leader_id
    ));

    for a in nodes[l_idx].step(RaftInput::Propose {
        client_req_id: 1,
        timestamp: 500,
        data: Bytes::from_static(b"cmd1"),
    }) {
        if let RaftAction::SendMessage { to, msg } = a {
            queue.push((leader_id, to, msg));
        }
    }
    let mut read_ready = false;
    for a in nodes[l_idx].step(RaftInput::ReadIndex { read_id: 777 }) {
        if let RaftAction::SendMessage { to, msg } = a {
            queue.push((leader_id, to, msg));
        }
    }
    while let Some((from, to, msg)) = queue.pop() {
        let target = &mut nodes[(to - 1) as usize];
        for a in target.step(RaftInput::Message { from, msg }) {
            match a {
                RaftAction::SendMessage { to: next_to, msg } => {
                    queue.push((target.id(), next_to, msg));
                }
                RaftAction::ReadIndexReady { read_id: 777, .. } => {
                    read_ready = true;
                }
                _ => {}
            }
        }
    }
    assert!(read_ready, "ReadIndex must complete after quorum heartbeat");

    // Compact leader log and verify InstallSnapshot brings lagging follower up to date.
    let committed = nodes[l_idx].commit_index();
    let snap_meta = SnapshotMeta {
        last_included_index: committed,
        last_included_term: nodes[l_idx].log().term_at(committed).unwrap(),
    };
    nodes[l_idx].compact_log(snap_meta);
    assert_eq!(nodes[l_idx].log().snapshot_meta(), snap_meta);

    // Fresh lagging follower joins with empty log and catches up via InstallSnapshot.
    let mut laggard = RaftCore::new(
        RaftConfig::new(follower_idx as u64 + 1, vec![1, 2, 3]),
        HardState::default(),
        SnapshotMeta::default(),
        Vec::new(),
    );
    let snap_actions = nodes[l_idx].provide_snapshot_for_peer(
        laggard.id(),
        Snapshot {
            meta: snap_meta,
            data: Bytes::from_static(b"snap-bytes"),
        },
    );
    for a in snap_actions {
        if let RaftAction::SendMessage { to, msg } = a {
            assert_eq!(to, laggard.id());
            let resp_actions = laggard.step(RaftInput::Message {
                from: leader_id,
                msg,
            });
            assert!(resp_actions
                .iter()
                .any(|ra| matches!(ra, RaftAction::PersistSnapshot(_))));
        }
    }
    assert_eq!(laggard.commit_index(), committed);
}

#[test]
fn follower_truncates_conflicting_uncommitted_tail() {
    let mut follower = RaftCore::new(
        RaftConfig::new(2, vec![1, 2, 3]),
        HardState {
            current_term: 2,
            voted_for: Some(1),
        },
        SnapshotMeta::default(),
        vec![
            LogEntry {
                index: 1,
                term: 1,
                payload: EntryPayload::Noop,
            },
            LogEntry {
                index: 2,
                term: 2,
                payload: EntryPayload::Command {
                    client_req_id: 1,
                    timestamp: 10,
                    data: Bytes::from_static(b"stale"),
                },
            },
        ],
    );

    let actions = follower.step(RaftInput::Message {
        from: 1,
        msg: RaftMessage::AppendEntriesReq(AppendEntriesReq {
            term: 3,
            leader_id: 1,
            prev_log_index: 1,
            prev_log_term: 1,
            entries: vec![LogEntry {
                index: 2,
                term: 3,
                payload: EntryPayload::Command {
                    client_req_id: 2,
                    timestamp: 20,
                    data: Bytes::from_static(b"authoritative"),
                },
            }],
            leader_commit: 2,
            heartbeat_seq: 1,
        }),
    });

    assert!(actions
        .iter()
        .any(|a| matches!(a, RaftAction::TruncateLogFrom(2))));
    assert_eq!(follower.log().term_at(2), Some(3));
    assert_eq!(follower.commit_index(), 2);
}
