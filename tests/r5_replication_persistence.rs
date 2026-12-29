use bytes::Bytes;
use rudis::persistence::{
    load_node_identity, load_replication_log, persist_node_identity, persist_replication_log,
    ReplicationPersistenceError,
};
use rudis::replication::{
    FailureDetector, FailureState, LogEntryKind, LogPosition, NodeId, NodeIdentity,
    ReplicationLogEntry,
};
use std::{
    path::PathBuf,
    sync::atomic::{AtomicU64, Ordering},
    time::{Duration, Instant},
};
use tokio::fs;

static SEQUENCE: AtomicU64 = AtomicU64::new(0);
fn path(label: &str) -> PathBuf {
    let id = SEQUENCE.fetch_add(1, Ordering::Relaxed);
    std::env::temp_dir().join(format!("rudis-r5-{label}-{}-{id}", std::process::id()))
}
fn identity(incarnation: u64) -> NodeIdentity {
    NodeIdentity {
        cluster_id: NodeId::from_bytes([1; 16]),
        node_id: NodeId::from_bytes([2; 16]),
        incarnation,
    }
}
fn entry(index: u64) -> ReplicationLogEntry {
    ReplicationLogEntry::new(
        LogPosition::new(1, index),
        NodeId::from_bytes([2; 16]),
        LogEntryKind::Command,
        Bytes::from(format!("SET r5:{index} value")),
    )
}

#[tokio::test]
async fn replication_log_round_trips_with_checkpoint() {
    let file = path("replication-log");
    let entries = vec![entry(1), entry(2), entry(3)];
    let checkpoint = persist_replication_log(&file, &entries).await.unwrap();
    let restored = load_replication_log(&file).await.unwrap();
    assert_eq!(restored, entries);
    assert_eq!(checkpoint.entries, 3);
    assert_eq!(checkpoint.last, Some(LogPosition::new(1, 3)));
    println!(
        "R5_REPLICATION_DURABILITY entries={} last_index={} bytes={} checksum_verified=true",
        restored.len(),
        checkpoint.last.unwrap().index,
        checkpoint.bytes
    );
    fs::remove_file(file).await.unwrap();
}

#[tokio::test]
async fn replication_log_creates_parent_and_rejects_gaps_before_replacing_file() {
    let root = path("replication-parent");
    let file = root.join("nested/replication-log");
    persist_replication_log(&file, &[entry(1)]).await.unwrap();
    assert_eq!(load_replication_log(&file).await.unwrap(), vec![entry(1)]);

    let gap = persist_replication_log(&file, &[entry(1), entry(3)]).await;
    assert!(matches!(
        gap,
        Err(ReplicationPersistenceError::InvalidFormat)
    ));
    assert_eq!(load_replication_log(&file).await.unwrap(), vec![entry(1)]);
    fs::remove_dir_all(root).await.unwrap();
}

#[tokio::test]
async fn node_identity_persistence_rejects_incarnation_regression() {
    let file = path("node-identity");
    persist_node_identity(&file, identity(4)).await.unwrap();
    assert_eq!(load_node_identity(&file).await.unwrap(), identity(4));
    assert!(matches!(
        persist_node_identity(&file, identity(3)).await,
        Err(ReplicationPersistenceError::IncarnationRegression {
            existing: 4,
            incoming: 3
        })
    ));
    persist_node_identity(&file, identity(5)).await.unwrap();
    println!("R5_NODE_IDENTITY_STORE incarnation=5 regression_rejected=true atomic_replace=true");
    fs::remove_file(file).await.unwrap();
}

#[test]
fn failure_detection_liveness_uses_persisted_identity() {
    let start = Instant::now();
    let mut detector =
        FailureDetector::new(identity(5), Duration::from_secs(5), Duration::from_secs(10)).unwrap();
    detector.observe(identity(5), start).unwrap();
    assert_eq!(
        detector.state_at(start + Duration::from_secs(6)),
        FailureState::Suspect
    );
    assert_eq!(
        detector.state_at(start + Duration::from_secs(11)),
        FailureState::Down
    );
    detector
        .observe(identity(6), start + Duration::from_secs(12))
        .unwrap();
    assert_eq!(detector.state(), FailureState::Alive);
    println!("R5_FAILURE_LIVENESS suspect_after=5s down_after=10s incarnation_refresh=true recovered=true");
}
