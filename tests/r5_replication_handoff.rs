use bytes::Bytes;
use rudis::replication::{
    FailureState, LogEntryKind, LogPosition, NodeId, NodeIdentity, PeerMember, RecoveryDecision,
    RecoveryProtocol, RecoveryRejectReason, ReplicationError, ReplicationHandoff, ReplicationLog,
    ReplicationLogEntry, ReplicationPositionMessage, REPLICATION_POSITION_WIRE_LEN,
};
use std::time::Duration;

fn node(seed: u8) -> NodeId {
    NodeId::from_bytes([seed; 16])
}

fn identity(seed: u8) -> NodeIdentity {
    NodeIdentity {
        cluster_id: node(1),
        node_id: node(seed),
        incarnation: 1,
    }
}

fn entry(leader: NodeId, index: u64) -> ReplicationLogEntry {
    ReplicationLogEntry::new(
        LogPosition::new(2, index),
        leader,
        LogEntryKind::Command,
        Bytes::from(format!("SET handoff:{index} {index}")),
    )
}

#[test]
fn r5_position_exchange_round_trips_present_and_empty_positions() {
    let present = ReplicationPositionMessage::new(identity(2), Some(LogPosition::new(4, 19)))
        .expect("create position message");
    let encoded = present.encode();
    assert_eq!(encoded.len(), REPLICATION_POSITION_WIRE_LEN);
    assert_eq!(ReplicationPositionMessage::decode(&encoded), Ok(present));
    assert_eq!(present.position(), Some(LogPosition::new(4, 19)));

    let empty = ReplicationPositionMessage::new(identity(2), None).unwrap();
    assert_eq!(
        ReplicationPositionMessage::decode(&empty.encode()),
        Ok(empty)
    );
    assert_eq!(empty.position(), None);

    let mut corrupt = encoded;
    corrupt[0] ^= 1;
    assert_eq!(
        ReplicationPositionMessage::decode(&corrupt),
        Err(ReplicationError::InvalidReplicationPositionMagic)
    );
    println!(
        "R5_POSITION_EXCHANGE wire_len={} present_round_trip=true empty_round_trip=true corruption_rejected=true",
        REPLICATION_POSITION_WIRE_LEN
    );
}

#[test]
fn r5_handoff_applies_verified_suffix_and_advances_commit() {
    let local = identity(2);
    let candidate = PeerMember::new(
        identity(3),
        FailureState::Alive,
        Some(LogPosition::new(2, 4)),
    )
    .unwrap();
    let mut target = ReplicationLog::for_leader(candidate.identity.node_id);
    target.append(entry(candidate.identity.node_id, 1)).unwrap();
    target.append(entry(candidate.identity.node_id, 2)).unwrap();

    let handoff = ReplicationHandoff::prepare(
        RecoveryProtocol::new(8, Duration::from_secs(30)),
        local,
        target.last_position(),
        candidate,
    )
    .expect("prepare handoff");
    assert_eq!(
        handoff.plan().decision,
        RecoveryDecision::ApplySuffix {
            from_index: 3,
            to_index: 4,
        }
    );
    let suffix = vec![
        entry(candidate.identity.node_id, 3),
        entry(candidate.identity.node_id, 4),
    ];
    assert_eq!(
        handoff.apply_suffix(&mut target, &suffix),
        Ok(Some(LogPosition::new(2, 4)))
    );
    assert_eq!(target.commit_index(), 4);
    assert_eq!(target.applied_index(), 4);
    println!(
        "R5_HANDOFF suffix_applied=true committed_index={} applied_index={} recovery_decision=apply_suffix",
        target.commit_index(),
        target.applied_index()
    );
}

#[test]
fn r5_handoff_rejects_down_mismatch_divergence_and_bad_suffix() {
    let local = identity(2);
    let protocol = RecoveryProtocol::new(8, Duration::from_secs(30));
    let down = PeerMember::new(
        identity(3),
        FailureState::Down,
        Some(LogPosition::new(2, 4)),
    )
    .unwrap();
    assert_eq!(
        ReplicationHandoff::prepare(protocol, local, Some(LogPosition::new(2, 2)), down),
        Err(ReplicationError::HandoffRejected {
            reason: RecoveryRejectReason::PeerUnavailable,
        })
    );

    let mismatch = PeerMember::new(
        NodeIdentity {
            cluster_id: node(9),
            node_id: node(3),
            incarnation: 1,
        },
        FailureState::Alive,
        Some(LogPosition::new(2, 4)),
    )
    .unwrap();
    assert_eq!(
        ReplicationHandoff::prepare(protocol, local, Some(LogPosition::new(2, 2)), mismatch),
        Err(ReplicationError::HandoffRejected {
            reason: RecoveryRejectReason::ClusterMismatch,
        })
    );

    let diverged = PeerMember::new(
        identity(3),
        FailureState::Alive,
        Some(LogPosition::new(1, 4)),
    )
    .unwrap();
    assert_eq!(
        ReplicationHandoff::prepare(protocol, local, Some(LogPosition::new(2, 2)), diverged),
        Err(ReplicationError::HandoffRejected {
            reason: RecoveryRejectReason::LogDiverged,
        })
    );

    let candidate = PeerMember::new(
        identity(3),
        FailureState::Alive,
        Some(LogPosition::new(2, 2)),
    )
    .unwrap();
    let mut target = ReplicationLog::for_leader(candidate.identity.node_id);
    target.append(entry(candidate.identity.node_id, 1)).unwrap();
    let handoff =
        ReplicationHandoff::prepare(protocol, local, target.last_position(), candidate).unwrap();
    let mut corrupted = entry(candidate.identity.node_id, 2);
    corrupted.checksum ^= 1;
    assert_eq!(
        handoff.apply_suffix(&mut target, &[corrupted]),
        Err(ReplicationError::ChecksumMismatch { index: 2 })
    );
    assert_eq!(target.last_position(), Some(LogPosition::new(2, 1)));

    let leader_guard_candidate = PeerMember::new(
        identity(3),
        FailureState::Alive,
        Some(LogPosition::new(2, 2)),
    )
    .unwrap();
    let mut leader_guard_target =
        ReplicationLog::for_leader(leader_guard_candidate.identity.node_id);
    leader_guard_target
        .append(entry(leader_guard_candidate.identity.node_id, 1))
        .unwrap();
    let leader_guard_handoff = ReplicationHandoff::prepare(
        protocol,
        local,
        leader_guard_target.last_position(),
        leader_guard_candidate,
    )
    .unwrap();
    let leader_mismatch = ReplicationLogEntry::new(
        LogPosition::new(2, 2),
        node(9),
        LogEntryKind::Command,
        Bytes::from_static(b"SET handoff:leader-mismatch 2"),
    );
    let leader_guard = leader_guard_handoff
        .apply_suffix(&mut leader_guard_target, &[leader_mismatch])
        == Err(ReplicationError::LeaderMismatch);
    assert!(leader_guard);
    assert_eq!(
        leader_guard_target.last_position(),
        Some(LogPosition::new(2, 1))
    );

    let term_guard_candidate = PeerMember::new(
        identity(3),
        FailureState::Alive,
        Some(LogPosition::new(2, 2)),
    )
    .unwrap();
    let mut term_guard_target = ReplicationLog::for_leader(term_guard_candidate.identity.node_id);
    term_guard_target
        .append(entry(term_guard_candidate.identity.node_id, 1))
        .unwrap();
    let term_guard_leader = term_guard_candidate.identity.node_id;
    let term_guard_handoff = ReplicationHandoff::prepare(
        protocol,
        local,
        term_guard_target.last_position(),
        term_guard_candidate,
    )
    .unwrap();
    let term_regression = ReplicationLogEntry::new(
        LogPosition::new(1, 2),
        term_guard_leader,
        LogEntryKind::Command,
        Bytes::from_static(b"SET handoff:term-regression 2"),
    );
    let term_guard = term_guard_handoff.apply_suffix(&mut term_guard_target, &[term_regression])
        == Err(ReplicationError::TermRegression);
    assert!(term_guard);
    assert_eq!(
        term_guard_target.last_position(),
        Some(LogPosition::new(2, 1))
    );
    println!(
        "R5_HANDOFF rejection_down=true cluster_guard=true divergence_guard=true checksum_guard=true leader_guard={} term_guard={} replay_safe=true",
        leader_guard, term_guard
    );
}
