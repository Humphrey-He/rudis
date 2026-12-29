use rudis::replication::{FailureDetector, FailureState, NodeId, NodeIdentity};
use std::time::{Duration, Instant};

fn identity() -> NodeIdentity {
    NodeIdentity {
        cluster_id: NodeId::from_bytes([1; 16]),
        node_id: NodeId::from_bytes([2; 16]),
        incarnation: 1,
    }
}

#[test]
fn failure_detector_reports_runtime_liveness_transitions() {
    let start = Instant::now();
    let mut detector =
        FailureDetector::new(identity(), Duration::from_secs(5), Duration::from_secs(10)).unwrap();
    detector.observe(identity(), start).unwrap();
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
    println!("R5_FAILURE_RUNTIME alive=true suspect=true down=true explicit_time=true");
}

#[test]
fn failure_detector_recovers_after_new_incarnation_heartbeat() {
    let start = Instant::now();
    let mut detector =
        FailureDetector::new(identity(), Duration::from_secs(1), Duration::from_secs(2)).unwrap();
    detector.observe(identity(), start).unwrap();
    assert_eq!(
        detector.state_at(start + Duration::from_secs(3)),
        FailureState::Down
    );
    let recovered = NodeIdentity {
        incarnation: 2,
        ..identity()
    };
    detector
        .observe(recovered, start + Duration::from_secs(4))
        .unwrap();
    assert_eq!(detector.state(), FailureState::Alive);
    println!(
        "R5_FAILURE_RECOVERY down_to_alive=true incarnation_advanced=true heartbeat_accepted=true"
    );
}
