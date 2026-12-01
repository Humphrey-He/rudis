use bytes::Bytes;
use rudis::{
    cmd::Dispatcher,
    persistence::{replay, AofWriter, AppendFsync},
    protocol::Frame,
    storage::ShardedDb,
    CommandExecutor,
};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use tokio::fs;

static TEST_SEQUENCE: AtomicU64 = AtomicU64::new(0);

fn temporary_path() -> std::path::PathBuf {
    let sequence = TEST_SEQUENCE.fetch_add(1, Ordering::Relaxed);
    std::env::temp_dir().join(format!(
        "rudis-integration-aof-{}-{sequence}.resp",
        std::process::id(),
    ))
}

fn command(args: &[&[u8]]) -> Frame {
    Frame::Array(Some(
        args.iter()
            .map(|arg| Frame::BulkString(Some(Bytes::copy_from_slice(arg))))
            .collect(),
    ))
}

#[tokio::test]
async fn aof_append_and_replay_restore_database_state() {
    let path = temporary_path();
    let (writer, writer_task) = AofWriter::start(&path, AppendFsync::Always, 8)
        .await
        .expect("start AOF writer");
    let set_first = command(&[b"SET", b"first", b"one"]);
    let set_second = command(&[b"SET", b"second", b"two"]);
    writer
        .append(&set_first)
        .await
        .expect("durably append first SET");
    writer
        .append(&set_second)
        .await
        .expect("durably append second SET");

    let expected_length = {
        let mut encoded = bytes::BytesMut::new();
        set_first.encode(&mut encoded);
        set_second.encode(&mut encoded);
        encoded.len() as u64
    };
    assert_eq!(
        fs::metadata(&path).await.expect("read AOF metadata").len(),
        expected_length,
        "Always append should make its encoded frame visible before resolving",
    );

    drop(writer);
    writer_task
        .await
        .expect("join AOF task")
        .expect("AOF task should flush cleanly");

    let database = Arc::new(ShardedDb::new(64).expect("valid shard count"));
    let dispatcher = Dispatcher::new(Arc::clone(&database));
    let count = replay(&path, |frame| dispatcher.execute_sync(frame))
        .await
        .expect("replay valid AOF");
    assert_eq!(count, 2);
    assert_eq!(
        dispatcher.execute_sync(command(&[b"GET", b"first"])),
        Frame::BulkString(Some(Bytes::from_static(b"one"))),
    );
    assert_eq!(
        dispatcher.execute_sync(command(&[b"GET", b"second"])),
        Frame::BulkString(Some(Bytes::from_static(b"two"))),
    );
    fs::remove_file(path).await.expect("remove temporary AOF");
}

#[tokio::test]
async fn every_second_and_no_policies_flush_pending_appends_when_closed() {
    for (label, policy) in [
        ("every-second", AppendFsync::EverySecond),
        ("no", AppendFsync::No),
    ] {
        let path = temporary_path();
        let (writer, writer_task) = AofWriter::start(&path, policy, 4)
            .await
            .expect("start AOF writer");
        writer
            .append(&command(&[b"SET", label.as_bytes(), b"value"]))
            .await
            .expect("enqueue SET");
        drop(writer);
        writer_task
            .await
            .expect("join AOF task")
            .expect("AOF task should flush on channel close");

        let mut replayed = Vec::new();
        let count = replay(&path, |frame| {
            replayed.push(frame);
            Frame::SimpleString(Bytes::from_static(b"OK"))
        })
        .await
        .expect("replay flushed AOF");
        assert_eq!(count, 1);
        assert_eq!(
            replayed,
            vec![command(&[b"SET", label.as_bytes(), b"value"])]
        );
        fs::remove_file(path).await.expect("remove temporary AOF");
    }
}

#[tokio::test]
async fn always_policy_dispatcher_awaits_aof_before_acknowledging_mutation() {
    let path = temporary_path();
    let (writer, writer_task) = AofWriter::start(&path, AppendFsync::Always, 8)
        .await
        .expect("start AOF writer");
    let database = Arc::new(ShardedDb::new(64).expect("valid shard count"));
    let dispatcher = Dispatcher::with_aof(Arc::clone(&database), writer.clone());

    assert_eq!(
        dispatcher
            .execute(command(&[b"SET", b"key", b"value"]))
            .await,
        Frame::SimpleString(Bytes::from_static(b"OK")),
    );
    assert!(fs::metadata(&path).await.expect("read AOF metadata").len() > 0);
    assert_eq!(
        dispatcher.execute_sync(command(&[b"GET", b"key"])),
        Frame::BulkString(Some(Bytes::from_static(b"value"))),
    );

    drop(dispatcher);
    drop(writer);
    writer_task
        .await
        .expect("join AOF task")
        .expect("AOF task should flush cleanly");
    fs::remove_file(path).await.expect("remove temporary AOF");
}

#[tokio::test]
async fn aof_replay_preserves_relative_set_and_expire_deadlines() {
    let path = temporary_path();
    let (writer, writer_task) = AofWriter::start(&path, AppendFsync::Always, 8)
        .await
        .expect("start AOF writer");
    let database = Arc::new(ShardedDb::new(64).expect("valid shard count"));
    let dispatcher = Dispatcher::with_aof(Arc::clone(&database), writer.clone());

    assert_eq!(
        dispatcher
            .execute(command(&[b"SET", b"set-expiry", b"value", b"PX", b"30000"]))
            .await,
        Frame::SimpleString(Bytes::from_static(b"OK")),
    );
    assert_eq!(
        dispatcher
            .execute(command(&[b"SET", b"expire-command", b"value"]))
            .await,
        Frame::SimpleString(Bytes::from_static(b"OK")),
    );
    assert_eq!(
        dispatcher
            .execute(command(&[b"EXPIRE", b"expire-command", b"30"]))
            .await,
        Frame::Integer(1),
    );

    drop(dispatcher);
    drop(writer);
    writer_task
        .await
        .expect("join AOF task")
        .expect("AOF task should flush cleanly");

    let replayed_database = Arc::new(ShardedDb::new(64).expect("valid shard count"));
    let replayed_dispatcher = Dispatcher::new(replayed_database);
    assert_eq!(
        replay(&path, |frame| replayed_dispatcher.execute_sync(frame))
            .await
            .expect("replay AOF with expiry records"),
        3,
    );
    for key in [b"set-expiry".as_slice(), b"expire-command"] {
        let Frame::Integer(ttl) = replayed_dispatcher.execute_sync(command(&[b"TTL", key])) else {
            panic!("expected integer TTL response");
        };
        assert!((0..=30).contains(&ttl), "unexpected replayed TTL: {ttl}");
    }
    fs::remove_file(path).await.expect("remove temporary AOF");
}
