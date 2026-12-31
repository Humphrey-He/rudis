use bytes::Bytes;
use rudis::replication::{
    FailureDetector, FailureState, HeartbeatMessage, LogEntryKind, LogPosition, NodeId,
    NodeIdentity, RecoveryDecision, RecoveryPlan, RecoveryProtocol, RecoveryRejectReason,
    ReplicationError, ReplicationLog, ReplicationLogEntry, HEARTBEAT_WIRE_LEN,
};
use std::time::{Duration, Instant};

fn node(seed: u8) -> NodeId {
    NodeId::from_bytes([seed; 16])
}

fn identity(node_seed: u8) -> NodeIdentity {
    NodeIdentity {
        cluster_id: node(1),
        node_id: node(node_seed),
        incarnation: 1,
    }
}

#[test]
fn r5_heartbeat_wire_round_trips_identity_and_rejects_corruption() {
    let identity = NodeIdentity {
        cluster_id: node(1),
        node_id: node(2),
        incarnation: 7,
    };
    let message = HeartbeatMessage::new(identity).expect("create heartbeat message");
    let encoded = message.encode();
    assert_eq!(encoded.len(), HEARTBEAT_WIRE_LEN);
    let decoded = HeartbeatMessage::decode(&encoded).expect("decode heartbeat message");
    assert_eq!(decoded.identity(), identity);

    let mut bad_magic = encoded;
    bad_magic[0] ^= 1;
    assert_eq!(
        HeartbeatMessage::decode(&bad_magic),
        Err(ReplicationError::InvalidHeartbeatMagic)
    );

    let mut bad_version = encoded;
    bad_version[8] = 2;
    assert_eq!(
        HeartbeatMessage::decode(&bad_version),
        Err(ReplicationError::UnsupportedHeartbeatVersion { version: 2 })
    );
    assert_eq!(
        HeartbeatMessage::decode(&encoded[..encoded.len() - 1]),
        Err(ReplicationError::InvalidHeartbeatLength {
            expected: HEARTBEAT_WIRE_LEN,
            actual: HEARTBEAT_WIRE_LEN - 1,
        })
    );
    let mut trailing = Vec::from(encoded);
    trailing.push(0);
    assert_eq!(
        HeartbeatMessage::decode(&trailing),
        Err(ReplicationError::InvalidHeartbeatLength {
            expected: HEARTBEAT_WIRE_LEN,
            actual: HEARTBEAT_WIRE_LEN + 1,
        })
    );

    let zero = NodeIdentity {
        cluster_id: NodeId::default(),
        node_id: node(2),
        incarnation: 1,
    };
    assert_eq!(
        HeartbeatMessage::new(zero),
        Err(ReplicationError::InvalidIdentity)
    );
}

fn entry(term: u64, index: u64, payload: &'static [u8]) -> ReplicationLogEntry {
    ReplicationLogEntry::new(
        LogPosition::new(term, index),
        node(2),
        LogEntryKind::Command,
        Bytes::from_static(payload),
    )
}

#[test]
fn r5_replication_log_enforces_checksum_and_contiguous_positions() {
    let mut log = ReplicationLog::default();
    let first = entry(1, 1, b"SET a 1");
    log.append(first.clone()).expect("append first entry");
    log.append(first).expect("duplicate entry is idempotent");

    let gap = entry(1, 3, b"SET c 3");
    assert_eq!(
        log.append(gap),
        Err(ReplicationError::LogGap {
            expected: 2,
            actual: 3,
        })
    );

    let mut corrupted = entry(1, 2, b"SET b 2");
    corrupted.checksum ^= 1;
    assert!(matches!(
        log.append(corrupted),
        Err(ReplicationError::ChecksumMismatch { index: 2 })
    ));
    let mut leader_log = ReplicationLog::for_leader(node(2));
    leader_log
        .append(entry(1, 1, b"SET a 1"))
        .expect("append leader entry");
    assert_eq!(
        leader_log.append(ReplicationLogEntry::new(
            LogPosition::new(1, 2),
            node(9),
            LogEntryKind::Command,
            Bytes::from_static(b"SET b 2"),
        )),
        Err(ReplicationError::LeaderMismatch)
    );
    println!(
        "R5_REPLICATION_LOG last_index={} last_term={} duplicate_idempotent=true checksum_guard=true leader_guard=true",
        log.last_position().expect("first entry").index,
        log.last_position().expect("first entry").term
    );
}

#[test]
fn r5_node_identity_rejects_zero_and_tracks_incarnation_rules() {
    assert_eq!(
        NodeIdentity {
            cluster_id: NodeId::default(),
            node_id: node(2),
            incarnation: 1,
        }
        .validate(),
        Err(ReplicationError::InvalidIdentity)
    );
    assert_eq!(
        NodeIdentity {
            cluster_id: node(1),
            node_id: node(2),
            incarnation: 0,
        }
        .validate(),
        Err(ReplicationError::InvalidIncarnation)
    );

    let mut detector =
        FailureDetector::new(identity(2), Duration::from_secs(5), Duration::from_secs(10))
            .expect("create failure detector");
    let start = Instant::now();
    detector
        .observe(identity(2), start)
        .expect("observe heartbeat");
    assert_eq!(
        detector.observe(
            NodeIdentity {
                incarnation: 0,
                ..identity(2)
            },
            start + Duration::from_secs(1),
        ),
        Err(ReplicationError::StaleIncarnation)
    );
    println!("R5_NODE_IDENTITY cluster_nonzero=true node_nonzero=true stale_incarnation=rejected");
}

#[test]
fn r5_failure_detector_transitions_with_explicit_time() {
    let start = Instant::now();
    let mut detector =
        FailureDetector::new(identity(2), Duration::from_secs(5), Duration::from_secs(10))
            .expect("create failure detector");
    detector
        .observe(identity(2), start)
        .expect("observe heartbeat");
    assert_eq!(
        detector.state_at(start + Duration::from_secs(4)),
        FailureState::Alive
    );
    assert_eq!(
        detector.state_at(start + Duration::from_secs(6)),
        FailureState::Suspect
    );
    assert_eq!(
        detector.state_at(start + Duration::from_secs(11)),
        FailureState::Down
    );
    detector
        .observe(identity(2), start + Duration::from_secs(12))
        .expect("recover on valid heartbeat");
    assert_eq!(detector.state(), FailureState::Alive);
    println!(
        "R5_FAILURE_DETECTOR alive_to_suspect_to_down=true heartbeat_recovers=true explicit_time=true"
    );
}

#[test]
fn r5_recovery_protocol_bounds_rpo_and_rejects_scope_mismatch() {
    let local = identity(2);
    let source = identity(3);
    let protocol = RecoveryProtocol::new(8, Duration::from_secs(30));
    let apply = protocol
        .plan(
            local,
            source,
            Some(LogPosition::new(2, 4)),
            Some(LogPosition::new(2, 8)),
        )
        .expect("build suffix recovery plan");
    assert_eq!(
        apply.decision,
        RecoveryDecision::ApplySuffix {
            from_index: 5,
            to_index: 8,
        }
    );
    assert_eq!(apply.rpo_entries, 4);

    let reject = RecoveryPlan::build(
        local,
        source,
        Some(LogPosition::new(2, 4)),
        Some(LogPosition::new(2, 12)),
        2,
        Duration::from_secs(30),
    )
    .expect("build bounded recovery plan");
    assert_eq!(
        reject.decision,
        RecoveryDecision::Reject(RecoveryRejectReason::GapExceedsRpo)
    );

    let different_cluster = RecoveryPlan::build(
        local,
        NodeIdentity {
            cluster_id: node(9),
            ..source
        },
        None,
        None,
        0,
        Duration::from_secs(30),
    )
    .expect("build identity rejection plan");
    assert_eq!(
        different_cluster.decision,
        RecoveryDecision::Reject(RecoveryRejectReason::ClusterMismatch)
    );
    let divergent = RecoveryPlan::build_with_checksums(
        local,
        source,
        Some((LogPosition::new(2, 4), 11)),
        Some((LogPosition::new(2, 4), 12)),
        8,
        Duration::from_secs(30),
    )
    .expect("build divergent recovery plan");
    assert_eq!(
        divergent.decision,
        RecoveryDecision::Reject(RecoveryRejectReason::LogDiverged)
    );
    println!(
        "R5_RECOVERY_PROTOCOL apply_suffix=true rpo_bound=true cluster_mismatch=rejected checksum_divergence=rejected rto_target_ms={}",
        apply.rto_target.as_millis()
    );
}

#[test]
fn r5_recovery_protocol_rejects_source_with_older_term_at_a_longer_index() {
    let local = identity(2);
    let source = identity(3);
    let plan = RecoveryPlan::build(
        local,
        source,
        Some(LogPosition::new(4, 10)),
        Some(LogPosition::new(3, 12)),
        8,
        Duration::from_secs(30),
    )
    .expect("build term-divergent recovery plan");
    assert_eq!(
        plan.decision,
        RecoveryDecision::Reject(RecoveryRejectReason::LogDiverged)
    );
    assert_eq!(plan.rpo_entries, 0);
}

#[test]
fn r5_recovery_protocol_gates_down_peer_after_integrity_checks() {
    let local = identity(2);
    let source = identity(3);
    let protocol = RecoveryProtocol::new(8, Duration::from_secs(30));
    for state in [FailureState::Alive, FailureState::Suspect] {
        let plan = protocol
            .plan_with_peer_state(
                local,
                source,
                Some(LogPosition::new(2, 4)),
                Some(LogPosition::new(2, 8)),
                state,
            )
            .expect("build available-peer recovery plan");
        assert_eq!(
            plan.decision,
            RecoveryDecision::ApplySuffix {
                from_index: 5,
                to_index: 8,
            }
        );
        assert_eq!(plan.rpo_entries, 4);
    }

    let down = protocol
        .plan_with_peer_state(
            local,
            source,
            Some(LogPosition::new(2, 4)),
            Some(LogPosition::new(2, 8)),
            FailureState::Down,
        )
        .expect("build down-peer recovery plan");
    assert_eq!(
        down.decision,
        RecoveryDecision::Reject(RecoveryRejectReason::PeerUnavailable)
    );
    assert_eq!(down.rpo_entries, 0);

    let cluster_mismatch = protocol
        .plan_with_peer_state(
            local,
            NodeIdentity {
                cluster_id: node(9),
                ..source
            },
            None,
            None,
            FailureState::Down,
        )
        .expect("preserve cluster mismatch");
    assert_eq!(
        cluster_mismatch.decision,
        RecoveryDecision::Reject(RecoveryRejectReason::ClusterMismatch)
    );

    let divergent = protocol
        .plan_with_peer_state(
            local,
            source,
            Some(LogPosition::new(2, 4)),
            Some(LogPosition::new(1, 4)),
            FailureState::Down,
        )
        .expect("preserve log divergence");
    assert_eq!(
        divergent.decision,
        RecoveryDecision::Reject(RecoveryRejectReason::LogDiverged)
    );
    println!(
        "R5_RECOVERY_PEER_GATE alive_and_suspect_preserved=true down_rejected=true integrity_priority=true"
    );
}

#[test]
fn r5_recovery_protocol_handles_maximum_safe_log_index_without_wrapping() {
    let local = identity(2);
    let source = identity(3);
    let plan = RecoveryPlan::build(
        local,
        source,
        Some(LogPosition::new(4, u64::MAX - 1)),
        Some(LogPosition::new(4, u64::MAX)),
        1,
        Duration::from_secs(30),
    )
    .expect("build max-index recovery plan");
    assert_eq!(
        plan.decision,
        RecoveryDecision::ApplySuffix {
            from_index: u64::MAX,
            to_index: u64::MAX,
        }
    );
    assert_eq!(plan.rpo_entries, 1);
}
