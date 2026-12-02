use bytes::Bytes;
use rudis::{
    cmd::Dispatcher,
    persistence::{replay, AofWriter, AppendFsync},
    protocol::Frame,
    storage::{ShardedDb, StreamId},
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

#[tokio::test]
async fn aof_replay_preserves_stream_ids_maxlen_and_delete_order() {
    let path = temporary_path();
    let (writer, writer_task) = AofWriter::start(&path, AppendFsync::Always, 8)
        .await
        .expect("start AOF writer");
    let database = Arc::new(ShardedDb::new(64).expect("valid shard count"));
    let dispatcher = Dispatcher::with_aof(Arc::clone(&database), writer.clone());
    let mut trimmed_ids = Vec::with_capacity(104);

    for sequence in 0..104 {
        let sequence = sequence.to_string();
        trimmed_ids.push(stream_id(
            dispatcher
                .execute(command(&[
                    b"XADD",
                    b"events:aof",
                    b"MAXLEN",
                    b"~",
                    b"2",
                    b"*",
                    b"sequence",
                    sequence.as_bytes(),
                ]))
                .await,
        ));
    }
    assert_eq!(
        dispatcher.execute_sync(command(&[b"XLEN", b"events:aof"])),
        Frame::Integer(4),
        "MAXLEN ~ should trim entries in blocks after crossing the threshold",
    );
    assert_eq!(
        dispatcher.execute_sync(command(&[b"XRANGE", b"events:aof", b"-", b"+"])),
        trimmed_entries_frame(&trimmed_ids[100..], 100),
        "the retained stream contents should match the generated IDs and values",
    );

    assert_eq!(
        dispatcher.execute(command(&[b"DEL", b"events:aof"])).await,
        Frame::Integer(1),
    );
    let final_id = stream_id(
        dispatcher
            .execute(command(&[
                b"XADD",
                b"events:aof",
                b"MAXLEN",
                b"~",
                b"2",
                b"*",
                b"kind",
                b"after-delete",
            ]))
            .await,
    );

    drop(dispatcher);
    drop(writer);
    writer_task
        .await
        .expect("join AOF task")
        .expect("AOF task should flush cleanly");

    let replayed_database = Arc::new(ShardedDb::new(64).expect("valid shard count"));
    let replayed_dispatcher = Dispatcher::new(replayed_database);
    let mut records = Vec::new();
    let mut replayed_trim_length = None;
    let mut replayed_trim_entries = None;
    assert_eq!(
        replay(&path, |frame| {
            records.push(frame.clone());
            let response = replayed_dispatcher.execute_sync(frame);
            if records.len() == trimmed_ids.len() {
                replayed_trim_length =
                    Some(replayed_dispatcher.execute_sync(command(&[b"XLEN", b"events:aof"])));
                replayed_trim_entries = Some(replayed_dispatcher.execute_sync(command(&[
                    b"XRANGE",
                    b"events:aof",
                    b"-",
                    b"+",
                ])));
            }
            response
        })
        .await
        .expect("replay stream AOF records"),
        trimmed_ids.len() + 2,
    );

    for (sequence, (record, id)) in records
        .iter()
        .zip(&trimmed_ids)
        .take(trimmed_ids.len())
        .enumerate()
    {
        let value = sequence.to_string();
        assert_xadd_aof_record(
            record,
            b"events:aof",
            id,
            b"sequence",
            value.as_bytes(),
        );
    }
    assert_eq!(
        replayed_trim_length,
        Some(Frame::Integer(4)),
        "AOF replay should apply approximate trimming at the same point",
    );
    assert_eq!(
        replayed_trim_entries,
        Some(trimmed_entries_frame(&trimmed_ids[100..], 100)),
        "AOF replay should retain the same stream IDs and field values",
    );
    assert_eq!(
        records[trimmed_ids.len()],
        command(&[b"DEL", b"events:aof"])
    );
    assert_xadd_aof_record(
        &records[trimmed_ids.len() + 1],
        b"events:aof",
        &final_id,
        b"kind",
        b"after-delete",
    );

    assert_eq!(
        replayed_dispatcher.execute_sync(command(&[b"XLEN", b"events:aof"])),
        Frame::Integer(1),
    );
    assert_eq!(
        replayed_dispatcher.execute_sync(command(&[b"XRANGE", b"events:aof", b"-", b"+",])),
        Frame::Array(Some(vec![Frame::Array(Some(vec![
            Frame::BulkString(Some(final_id.clone())),
            Frame::Array(Some(vec![
                Frame::BulkString(Some(Bytes::from_static(b"kind"))),
                Frame::BulkString(Some(Bytes::from_static(b"after-delete"))),
            ])),
        ]))])),
    );

    let next_id = stream_id(replayed_dispatcher.execute_sync(command(&[
        b"XADD",
        b"events:aof",
        b"*",
        b"kind",
        b"after-restart",
    ])));
    assert!(
        StreamId::parse(&next_id).expect("valid next stream ID")
            > StreamId::parse(&final_id).expect("valid persisted stream ID"),
        "the next generated ID after replay should exceed the persisted stream ID"
    );

    fs::remove_file(path).await.expect("remove temporary AOF");
}

fn stream_id(response: Frame) -> Bytes {
    let Frame::BulkString(Some(id)) = response else {
        panic!("expected XADD bulk string ID, got {response:?}");
    };
    StreamId::parse(&id).expect("XADD should return a valid stream ID");
    id
}

fn assert_xadd_aof_record(
    record: &Frame,
    key: &[u8],
    expected_id: &[u8],
    expected_field: &[u8],
    value: &[u8],
) {
    let Frame::Array(Some(arguments)) = record else {
        panic!("expected an XADD array record, got {record:?}");
    };
    assert_eq!(arguments.len(), 8);
    assert_bulk(&arguments[0], b"XADD");
    assert_bulk(&arguments[1], key);
    assert_bulk(&arguments[2], b"MAXLEN");
    assert_bulk(&arguments[3], b"~");
    assert_bulk(&arguments[4], b"2");
    assert_bulk(&arguments[5], expected_id);
    assert_ne!(
        arguments[5],
        Frame::BulkString(Some(Bytes::from_static(b"*")))
    );
    assert_bulk(&arguments[6], expected_field);
    assert_bulk(&arguments[7], value);
}

fn assert_bulk(frame: &Frame, expected: &[u8]) {
    assert_eq!(
        frame,
        &Frame::BulkString(Some(Bytes::copy_from_slice(expected)))
    );
}

fn trimmed_entries_frame(ids: &[Bytes], first_sequence: usize) -> Frame {
    Frame::Array(Some(
        ids.iter()
            .enumerate()
            .map(|(offset, id)| {
                let sequence = (first_sequence + offset).to_string();
                Frame::Array(Some(vec![
                    Frame::BulkString(Some(id.clone())),
                    Frame::Array(Some(vec![
                        Frame::BulkString(Some(Bytes::from_static(b"sequence"))),
                        Frame::BulkString(Some(Bytes::from(sequence))),
                    ])),
                ]))
            })
            .collect(),
    ))
}
