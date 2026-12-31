use rudis::replication::{
    FailoverDecision, FailureState, LogPosition, NodeId, NodeIdentity, PeerMember,
    PeerMembership, RecoveryDecision, RecoveryProtocol, RecoveryRejectReason,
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

fn member(seed: u8, state: FailureState, term: u64, index: u64) -> PeerMember {
    PeerMember::new(
        identity(seed),
        state,
        Some(LogPosition::new(term, index)),
    )
    .expect("valid peer member")
}

#[test]
fn multi_peer_membership_tracks_state_and_rejects_duplicate_ids() {
    let mut membership = PeerMembership::new(3).expect("create membership");
    membership
        .add(member(2, FailureState::Alive, 4, 20))
        .expect("add first peer");
    membership
        .add(member(3, FailureState::Suspect, 4, 18))
        .expect("add second peer");
    membership
        .add(member(4, FailureState::Down, 3, 17))
        .expect("add third peer");

    assert_eq!(membership.len(), 3);
    assert_eq!(membership.stats().alive, 1);
    assert_eq!(membership.stats().suspect, 1);
    assert_eq!(membership.stats().down, 1);
    assert_eq!(
        membership.add(member(2, FailureState::Alive, 4, 20)),
        Err(rudis::replication::ReplicationError::PeerAlreadyKnown)
    );
    let mut limited = PeerMembership::new(1).expect("create bounded membership");
    limited
        .add(member(8, FailureState::Alive, 1, 1))
        .expect("add bounded peer");
    assert_eq!(
        limited.add(member(9, FailureState::Alive, 1, 1)),
        Err(rudis::replication::ReplicationError::MembershipCapacityExceeded { capacity: 1 })
    );

    membership
        .update_state(node(3), FailureState::Alive, Some(LogPosition::new(5, 22)))
        .expect("update peer state");
    assert_eq!(
        membership.get(node(3)).expect("updated peer").state,
        FailureState::Alive
    );
    assert_eq!(membership.stats().alive, 2);
    assert_eq!(
        membership.remove(node(4)).expect("remove peer").state,
        FailureState::Down
    );
    assert_eq!(membership.len(), 2);
}

#[test]
fn failover_candidate_is_alive_highest_log_and_deterministic_on_ties() {
    let mut membership = PeerMembership::new(4).expect("create membership");
    membership
        .add(member(2, FailureState::Alive, 4, 20))
        .expect("add current leader");
    membership
        .add(member(3, FailureState::Alive, 4, 19))
        .expect("add lower log peer");
    membership
        .add(member(4, FailureState::Alive, 5, 1))
        .expect("add newer term peer");
    membership
        .add(member(5, FailureState::Down, 9, 99))
        .expect("add down peer");

    let decision = membership.select_failover_candidate(node(2));
    assert_eq!(
        decision,
        FailoverDecision::Candidate(member(4, FailureState::Alive, 5, 1))
    );

    let mut tied = PeerMembership::new(2).expect("create tied membership");
    tied.add(member(7, FailureState::Alive, 6, 40))
        .expect("add first tied peer");
    tied.add(member(6, FailureState::Alive, 6, 40))
        .expect("add second tied peer");
    assert_eq!(
        tied.select_failover_candidate(node(9)),
        FailoverDecision::Candidate(member(6, FailureState::Alive, 6, 40))
    );
    assert_eq!(
        tied.select_failover_candidate(node(6)),
        FailoverDecision::Candidate(member(7, FailureState::Alive, 6, 40))
    );

    println!(
        "R5_MULTI_PEER membership=3 duplicate_guard=true alive_candidate=true down_excluded=true deterministic_tie_break=true"
    );
}

#[test]
fn failover_has_no_candidate_when_all_peers_are_unavailable() {
    let mut membership = PeerMembership::new(2).expect("create membership");
    membership
        .add(member(2, FailureState::Suspect, 1, 1))
        .expect("add suspect peer");
    membership
        .add(member(3, FailureState::Down, 1, 2))
        .expect("add down peer");
    assert_eq!(
        membership.select_failover_candidate(node(4)),
        FailoverDecision::NoCandidate
    );
}

#[test]
fn failover_candidate_keeps_r5_recovery_integrity_and_down_gates() {
    let local = identity(1);
    let source = identity(4);
    let protocol = RecoveryProtocol::new(8, Duration::from_secs(30));
    let available = protocol
        .plan_with_peer_state(
            local,
            source,
            Some(LogPosition::new(2, 4)),
            Some(LogPosition::new(2, 8)),
            FailureState::Alive,
        )
        .expect("plan recovery from elected peer");
    assert_eq!(
        available.decision,
        RecoveryDecision::ApplySuffix {
            from_index: 5,
            to_index: 8,
        }
    );

    let down = protocol
        .plan_with_peer_state(
            local,
            source,
            Some(LogPosition::new(2, 4)),
            Some(LogPosition::new(2, 8)),
            FailureState::Down,
        )
        .expect("plan down peer recovery");
    assert_eq!(
        down.decision,
        RecoveryDecision::Reject(RecoveryRejectReason::PeerUnavailable)
    );
    assert_eq!(down.rpo_entries, 0);

    let mismatch = protocol
        .plan_with_peer_state(
            local,
            NodeIdentity {
                cluster_id: node(99),
                ..source
            },
            None,
            None,
            FailureState::Down,
        )
        .expect("preserve cluster mismatch");
    assert_eq!(
        mismatch.decision,
        RecoveryDecision::Reject(RecoveryRejectReason::ClusterMismatch)
    );
    println!(
        "R5_FAILOVER_GATE elected_peer_alive=true down_peer_rejected=true rpo_cleared=true integrity_priority=true"
    );
}
