use bytes::Bytes;
use rudis::{
    cmd::Dispatcher,
    persistence::{
        replay_with_diagnostics, validate_aof, AofCheckpoint, AofRecoveryState,
        AofValidationStatus, AofWriter, AppendFsync,
    },
    protocol::Frame,
    storage::ShardedDb,
    CommandExecutor,
};
use std::{
    path::{Path, PathBuf},
    sync::atomic::{AtomicU64, Ordering},
    sync::Arc,
};
use tokio::fs;

static TEST_SEQUENCE: AtomicU64 = AtomicU64::new(0);

fn temporary_path(label: &str) -> PathBuf {
    let sequence = TEST_SEQUENCE.fetch_add(1, Ordering::Relaxed);
    std::env::temp_dir().join(format!(
        "rudis-r5-recovery-{}-{label}-{sequence}.resp",
        std::process::id(),
    ))
}

async fn write_checkpoint(
    path: &Path,
    count: usize,
    abnormal_shutdown: bool,
) -> (Vec<Bytes>, AofCheckpoint) {
    let (writer, task) = AofWriter::start(path, AppendFsync::Always, 64)
        .await
        .expect("start checkpoint writer");
    let database = Arc::new(ShardedDb::new(8).expect("create checkpoint database"));
    let dispatcher = Dispatcher::with_aof(Arc::clone(&database), writer.clone());
    let mut keys = Vec::with_capacity(count);
    for index in 0..count {
        let key = Bytes::from(format!("r5:checkpoint:{index}"));
        let value = Bytes::from(format!("value-{index}"));
        let response = dispatcher
            .execute(Frame::Array(Some(vec![
                Frame::BulkString(Some(Bytes::from_static(b"SET"))),
                Frame::BulkString(Some(key.clone())),
                Frame::BulkString(Some(value)),
            ])))
            .await;
        assert!(matches!(response, Frame::SimpleString(_)));
        keys.push(key);
    }
    let checkpoint = writer.checkpoint().await.expect("checkpoint AOF writer");
    let status = writer.recovery_status();
    assert_eq!(status.state, AofRecoveryState::Ready);
    assert_eq!(status.last_checkpoint, Some(checkpoint));
    drop(dispatcher);
    drop(writer);
    if abnormal_shutdown {
        task.abort();
        let _ = task.await;
    } else {
        task.await
            .expect("join checkpoint writer")
            .expect("checkpoint writer should finish");
    }
    (keys, checkpoint)
}

#[tokio::test]
async fn r5_aof_checkpoint_records_replay_offset_and_frame_count() {
    let path = temporary_path("checkpoint");
    let (_keys, checkpoint) = write_checkpoint(&path, 64, false).await;
    let diagnostics =
        replay_with_diagnostics(&path, |_| Frame::SimpleString(Bytes::from_static(b"OK")))
            .await
            .expect("replay checkpoint AOF");
    assert_eq!(checkpoint.frame_count, 64);
    assert_eq!(checkpoint.file_size_bytes, diagnostics.file_size_bytes);
    assert_eq!(diagnostics.frame_count, checkpoint.frame_count as usize);
    assert_eq!(diagnostics.repaired_tail_bytes, 0);
    assert_eq!(diagnostics.valid_bytes, diagnostics.file_size_bytes);
    println!(
        "R5_AOF_CHECKPOINT frame_count={} checkpoint_file_size_bytes={} valid_bytes={} file_size_bytes={} repaired_tail_bytes={}",
        checkpoint.frame_count,
        checkpoint.file_size_bytes,
        diagnostics.valid_bytes,
        diagnostics.file_size_bytes,
        diagnostics.repaired_tail_bytes
    );
    fs::remove_file(path).await.expect("remove checkpoint AOF");
}

#[tokio::test]
async fn r5_recovery_status_repairs_incomplete_tail_and_returns_valid_file() {
    let path = temporary_path("status");
    let (_keys, _) = write_checkpoint(&path, 8, false).await;
    let original_size = fs::metadata(&path).await.expect("read AOF metadata").len();
    fs::write(&path, {
        let mut contents = fs::read(&path).await.expect("read AOF");
        contents.extend_from_slice(b"*3\r\n$3\r\nSET\r\n$10\r\nr5:broken\r\n$");
        contents
    })
    .await
    .expect("append incomplete AOF tail");
    let (writer, task) = AofWriter::start(&path, AppendFsync::Always, 8)
        .await
        .expect("restart AOF writer and repair incomplete tail");
    let recovery_status = writer.recovery_status();
    let diagnostics = recovery_status
        .last_replay
        .expect("recovery status should include replay diagnostics");
    assert_eq!(recovery_status.state, AofRecoveryState::Ready);
    drop(writer);
    task.await
        .expect("join recovery status writer")
        .expect("recovery status writer should finish");
    let validation = validate_aof(&path).await.expect("validate repaired AOF");
    assert!(diagnostics.repaired_tail_bytes > 0);
    assert_eq!(diagnostics.file_size_bytes, original_size);
    assert!(matches!(validation.status, AofValidationStatus::Valid));
    println!(
        "R5_RECOVERY_STATUS state=ready frame_count={} repaired_tail_bytes={} valid_bytes={} file_size_bytes={} status=valid",
        diagnostics.frame_count,
        diagnostics.repaired_tail_bytes,
        diagnostics.valid_bytes,
        diagnostics.file_size_bytes
    );
    fs::remove_file(path).await.expect("remove status AOF");
}

#[tokio::test]
async fn r5_abnormal_restart_preserves_checkpointed_values() {
    let path = temporary_path("restart");
    let (keys, _) = write_checkpoint(&path, 32, true).await;
    let database = Arc::new(ShardedDb::new(8).expect("create restarted database"));
    let dispatcher = Dispatcher::new(Arc::clone(&database));
    let diagnostics = replay_with_diagnostics(&path, |frame| dispatcher.execute_sync(frame))
        .await
        .expect("replay after abnormal restart");
    let mut mismatches = 0;
    for (index, key) in keys.iter().enumerate() {
        let request = Frame::Array(Some(vec![
            Frame::BulkString(Some(Bytes::from_static(b"GET"))),
            Frame::BulkString(Some(key.clone())),
        ]));
        if dispatcher.execute_sync(request)
            != Frame::BulkString(Some(Bytes::from(format!("value-{index}"))))
        {
            mismatches += 1;
        }
    }
    assert_eq!(mismatches, 0);
    println!(
        "R5_RESTART_CONSISTENCY replayed_frames={} checks={} mismatches={} recovery_ok=true",
        diagnostics.frame_count,
        keys.len(),
        mismatches
    );
    fs::remove_file(path).await.expect("remove restart AOF");
}
