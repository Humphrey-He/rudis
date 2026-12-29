use rudis::{
    persistence::{
        load_node_identity, load_or_create_node_identity, persist_node_identity,
        ReplicationPersistenceError,
    },
    replication::{NodeId, NodeIdentity},
};
use std::{
    path::PathBuf,
    sync::atomic::{AtomicU64, Ordering},
};
use tokio::fs;

static TEST_SEQUENCE: AtomicU64 = AtomicU64::new(0);

fn temporary_path(label: &str) -> PathBuf {
    let sequence = TEST_SEQUENCE.fetch_add(1, Ordering::Relaxed);
    std::env::temp_dir().join(format!(
        "rudis-node-identity-{}-{label}-{sequence}.bin",
        std::process::id()
    ))
}

#[tokio::test]
async fn first_boot_creates_identity_and_restart_increments_incarnation() {
    let path = temporary_path("create");
    let cluster = NodeId::from_bytes([7; 16]);
    let first = load_or_create_node_identity(&path, Some(cluster))
        .await
        .expect("create node identity");
    let second = load_or_create_node_identity(&path, Some(cluster))
        .await
        .expect("advance node identity");

    assert_eq!(first.cluster_id, cluster);
    assert_eq!(second.cluster_id, first.cluster_id);
    assert_eq!(second.node_id, first.node_id);
    assert_eq!(first.incarnation, 1);
    assert_eq!(second.incarnation, 2);
    assert_eq!(load_node_identity(&path).await.unwrap(), second);
    fs::remove_file(path).await.expect("remove identity file");
}

#[tokio::test]
async fn persisted_cluster_mismatch_is_rejected_without_advancing_identity() {
    let path = temporary_path("cluster-mismatch");
    let first_cluster = NodeId::from_bytes([1; 16]);
    let second_cluster = NodeId::from_bytes([2; 16]);
    let first = load_or_create_node_identity(&path, Some(first_cluster))
        .await
        .expect("create node identity");

    assert!(matches!(
        load_or_create_node_identity(&path, Some(second_cluster)).await,
        Err(ReplicationPersistenceError::ClusterMismatch)
    ));
    assert_eq!(load_node_identity(&path).await.unwrap(), first);
    fs::remove_file(path).await.expect("remove identity file");
}

#[tokio::test]
async fn malformed_identity_file_is_not_replaced_implicitly() {
    let path = temporary_path("corrupt");
    fs::write(&path, b"RUDIS-ID-corrupt")
        .await
        .expect("write malformed identity");

    assert!(matches!(
        load_or_create_node_identity(&path, None).await,
        Err(ReplicationPersistenceError::InvalidFormat)
    ));
    assert_eq!(fs::read(&path).await.unwrap(), b"RUDIS-ID-corrupt");
    fs::remove_file(path).await.expect("remove identity file");
}

#[tokio::test]
async fn persistence_rejects_incarnation_regression_and_replaces_atomically() {
    let path = temporary_path("replace");
    let identity = NodeIdentity {
        cluster_id: NodeId::from_bytes([3; 16]),
        node_id: NodeId::from_bytes([4; 16]),
        incarnation: 8,
    };
    persist_node_identity(&path, identity)
        .await
        .expect("persist initial identity");
    let regressed = NodeIdentity {
        incarnation: 7,
        ..identity
    };
    assert!(matches!(
        persist_node_identity(&path, regressed).await,
        Err(ReplicationPersistenceError::IncarnationRegression { .. })
    ));
    assert_eq!(load_node_identity(&path).await.unwrap(), identity);
    fs::remove_file(path).await.expect("remove identity file");
}
