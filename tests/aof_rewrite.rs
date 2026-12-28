use bytes::{Bytes, BytesMut};
use rudis::{
    cmd::Dispatcher,
    persistence::{replay, replay_with_diagnostics, AofWriter, AppendFsync},
    protocol::{Frame, Parser},
    storage::{DataValue, ShardedDb},
    CommandExecutor,
};
use std::{
    path::PathBuf,
    sync::atomic::{AtomicU64, Ordering},
    sync::Arc,
    time::{Duration, Instant},
};
use tokio::{
    fs,
    sync::{oneshot, Mutex as TokioMutex},
    time::timeout,
};

const LIVE_KEY_COUNT: usize = 100_000;
const HISTORY_WRITE_COUNT: usize = 12_000;
const CONCURRENT_WRITE_COUNT: usize = 10_000;
const AOF_QUEUE_CAPACITY: usize = 65_536;

static TEST_SEQUENCE: AtomicU64 = AtomicU64::new(0);

fn temporary_path() -> PathBuf {
    let sequence = TEST_SEQUENCE.fetch_add(1, Ordering::Relaxed);
    std::env::temp_dir().join(format!(
        "rudis-aof-rewrite-{}-{sequence}.resp",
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

fn owned_command(args: impl IntoIterator<Item = Bytes>) -> Frame {
    Frame::Array(Some(
        args.into_iter()
            .map(|argument| Frame::BulkString(Some(argument)))
            .collect(),
    ))
}

fn integer_response(frame: Frame) -> i64 {
    match frame {
        Frame::Integer(value) => value,
        other => panic!("expected integer response, got {other:?}"),
    }
}

async fn assert_success(dispatcher: &Dispatcher, request: Frame) {
    let response = dispatcher.execute(request).await;
    assert!(
        !matches!(response, Frame::Error(_)),
        "write command failed: {response:?}"
    );
}

async fn wait_for_rewrite(dispatcher: &Dispatcher) {
    timeout(Duration::from_secs(60), async {
        loop {
            if !dispatcher.aof_rewrite_status().rewriting {
                return;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("AOF rewrite should finish within one minute");
}

fn capture_values(database: &ShardedDb, keys: &[Bytes]) -> Vec<Option<DataValue>> {
    keys.iter()
        .map(|key| database.key_snapshot(key).map(|snapshot| snapshot.value))
        .collect()
}

fn capture_expiration_deadlines(database: &ShardedDb, keys: &[Bytes]) -> Vec<Option<u64>> {
    keys.iter()
        .map(|key| database.expire_at_unix_ms(key))
        .collect()
}

fn pttl(dispatcher: &Dispatcher, key: &Bytes) -> i64 {
    integer_response(
        dispatcher.execute_sync(owned_command([Bytes::from_static(b"PTTL"), key.clone()])),
    )
}

#[tokio::test]
async fn background_rewrite_compacts_aof_and_restores_concurrent_writes() {
    let path = temporary_path();
    let (writer, writer_task) = AofWriter::start(&path, AppendFsync::No, AOF_QUEUE_CAPACITY)
        .await
        .expect("start AOF writer");
    let database = Arc::new(ShardedDb::new(64).expect("create 64-shard database"));

    // Seed a sizeable live keyspace without historical AOF records. The rewrite
    // must serialize the current shard contents, not only replay the old log.
    let mut keys = Vec::with_capacity(LIVE_KEY_COUNT + 40);
    for index in 0..LIVE_KEY_COUNT {
        let key = Bytes::from(format!("live:{index:05}"));
        database
            .set_value_with_ttl(
                key.clone(),
                DataValue::String(Bytes::from_static(b"compact-value")),
                None,
            )
            .expect("seed live key");
        keys.push(key);
    }

    let dispatcher = Arc::new(Dispatcher::with_aof(Arc::clone(&database), writer.clone()));
    for (request, key) in [
        (
            command(&[b"SET", b"typed:string", b"string-value", b"PX", b"120000"]),
            Bytes::from_static(b"typed:string"),
        ),
        (
            command(&[b"HSET", b"typed:hash", b"field", b"value"]),
            Bytes::from_static(b"typed:hash"),
        ),
        (
            command(&[b"RPUSH", b"typed:list", b"first", b"second"]),
            Bytes::from_static(b"typed:list"),
        ),
        (
            command(&[b"SADD", b"typed:set", b"one", b"two"]),
            Bytes::from_static(b"typed:set"),
        ),
    ] {
        assert_success(&dispatcher, request).await;
        keys.push(key);
    }
    let stream_id = dispatcher
        .execute(command(&[
            b"XADD",
            b"typed:stream",
            b"*",
            b"kind",
            b"updated",
        ]))
        .await;
    assert!(matches!(stream_id, Frame::BulkString(Some(_))));
    keys.push(Bytes::from_static(b"typed:stream"));

    assert_success(
        &dispatcher,
        command(&[b"SET", b"deleted:history", b"temporary"]),
    )
    .await;
    assert_success(&dispatcher, command(&[b"DEL", b"deleted:history"])).await;
    keys.push(Bytes::from_static(b"deleted:history"));

    assert_success(&dispatcher, command(&[b"SET", b"counter:rewrite", b"0"])).await;
    assert_success(&dispatcher, command(&[b"RPUSH", b"list:rewrite", b"seed"])).await;
    let seeded_stream = dispatcher
        .execute(command(&[
            b"XADD",
            b"stream:rewrite",
            b"*",
            b"sequence",
            b"seed",
        ]))
        .await;
    assert!(matches!(seeded_stream, Frame::BulkString(Some(_))));
    keys.extend([
        Bytes::from_static(b"counter:rewrite"),
        Bytes::from_static(b"list:rewrite"),
        Bytes::from_static(b"stream:rewrite"),
    ]);

    let mut history_value = vec![b'h'; 2_048];
    for index in 0..HISTORY_WRITE_COUNT {
        let key_index = index % 32;
        let key = Bytes::from(format!("hot:{key_index:02}"));
        history_value[2_040..].copy_from_slice(&(index as u64).to_be_bytes());
        assert_success(
            &dispatcher,
            owned_command([
                Bytes::from_static(b"SET"),
                key.clone(),
                Bytes::copy_from_slice(&history_value),
            ]),
        )
        .await;
        if index % 19 == 0 {
            assert_success(
                &dispatcher,
                owned_command([Bytes::from_static(b"DEL"), key.clone()]),
            )
            .await;
        }
        if index % 23 == 0 {
            let ttl_key = Bytes::from(format!("ttl:{key_index:02}"));
            assert_success(
                &dispatcher,
                owned_command([
                    Bytes::from_static(b"SET"),
                    ttl_key.clone(),
                    Bytes::from(format!("ttl-value-{index}")),
                    Bytes::from_static(b"PX"),
                    Bytes::from_static(b"120000"),
                ]),
            )
            .await;
        }
    }
    for index in 0..32 {
        keys.push(Bytes::from(format!("hot:{index:02}")));
        keys.push(Bytes::from(format!("ttl:{index:02}")));
    }

    // Keep the writer parked until BGREWRITEAOF has acknowledged starting.
    // This makes the duplicate-trigger assertion check the active-rewrite path
    // instead of racing two requests against a rewrite that may already finish.
    let (start_writer, writer_start) = oneshot::channel();
    let (rewrite_observed, rewrite_observed_rx) = oneshot::channel();
    let concurrent_dispatcher = Arc::clone(&dispatcher);
    let concurrent_task = tokio::spawn(async move {
        writer_start.await.expect("start concurrent writer");
        let mut rewrite_observed = Some(rewrite_observed);
        let mut observed_active_rewrite = false;
        for index in 0..CONCURRENT_WRITE_COUNT {
            let key_index = index % 32;
            let key = Bytes::from(format!("hot:{key_index:02}"));
            let response = match index % 31 {
                0 => {
                    concurrent_dispatcher
                        .execute(owned_command([Bytes::from_static(b"DEL"), key]))
                        .await
                }
                1..=3 => {
                    concurrent_dispatcher
                        .execute(owned_command([
                            Bytes::from_static(b"SET"),
                            key,
                            Bytes::from(format!("concurrent-{index}")),
                            Bytes::from_static(b"PX"),
                            Bytes::from_static(b"120000"),
                        ]))
                        .await
                }
                4 => {
                    concurrent_dispatcher
                        .execute(command(&[b"INCR", b"counter:rewrite"]))
                        .await
                }
                5 => {
                    concurrent_dispatcher
                        .execute(owned_command([
                            Bytes::from_static(b"RPUSH"),
                            Bytes::from_static(b"list:rewrite"),
                            Bytes::from(format!("list-item-{index}")),
                        ]))
                        .await
                }
                6 => {
                    concurrent_dispatcher
                        .execute(owned_command([
                            Bytes::from_static(b"XADD"),
                            Bytes::from_static(b"stream:rewrite"),
                            Bytes::from_static(b"*"),
                            Bytes::from_static(b"sequence"),
                            Bytes::from(index.to_string()),
                        ]))
                        .await
                }
                _ => {
                    concurrent_dispatcher
                        .execute(owned_command([
                            Bytes::from_static(b"SET"),
                            key,
                            Bytes::from(format!("concurrent-{index}")),
                        ]))
                        .await
                }
            };
            assert!(
                !matches!(response, Frame::Error(_)),
                "concurrent mutation failed: {response:?}"
            );
            if concurrent_dispatcher.aof_rewrite_status().rewriting {
                observed_active_rewrite = true;
                if let Some(sender) = rewrite_observed.take() {
                    let _ = sender.send(());
                }
            }
        }
        observed_active_rewrite
    });

    let rewrite_response = dispatcher.execute(command(&[b"BGREWRITEAOF"])).await;
    assert!(
        matches!(&rewrite_response, Frame::SimpleString(_)),
        "BGREWRITEAOF should start successfully: {rewrite_response:?}"
    );
    assert!(
        dispatcher.aof_rewrite_status().rewriting,
        "rewrite should be marked active when BGREWRITEAOF acknowledges"
    );
    let old_size = dispatcher.aof_rewrite_status().file_size_bytes;

    let duplicate_response = dispatcher.execute(command(&[b"BGREWRITEAOF"])).await;
    assert!(
        matches!(&duplicate_response, Frame::Error(_)),
        "a second BGREWRITEAOF during an active rewrite should fail: {duplicate_response:?}"
    );

    start_writer.send(()).expect("release concurrent writer");
    timeout(Duration::from_secs(10), rewrite_observed_rx)
        .await
        .expect("concurrent writer should overlap the rewrite")
        .expect("concurrent writer should report rewrite overlap");
    concurrent_task.await.expect("join concurrent write task");
    wait_for_rewrite(&dispatcher).await;

    let final_status = dispatcher.aof_rewrite_status();
    assert!(final_status.enabled);
    assert!(!final_status.rewriting);
    assert!(final_status.last_rewrite_duration_ms.is_some());

    let ttl_keys = (0..32)
        .map(|index| Bytes::from(format!("ttl:{index:02}")))
        .chain([Bytes::from_static(b"typed:string")])
        .collect::<Vec<_>>();
    let ttl_check_started = Instant::now();
    let ttl_before = ttl_keys
        .iter()
        .map(|key| pttl(&dispatcher, key))
        .collect::<Vec<_>>();
    let expected_values = capture_values(&database, &keys);
    let expected_deadlines = capture_expiration_deadlines(&database, &keys);

    drop(dispatcher);
    drop(writer);
    writer_task
        .await
        .expect("join AOF writer task")
        .expect("AOF writer should stop cleanly");
    let new_size = fs::metadata(&path)
        .await
        .expect("read rewritten AOF metadata")
        .len();
    assert!(
        new_size < old_size / 2,
        "rewritten AOF should be less than half its previous size (old={old_size}, new={new_size})"
    );

    let restored_database = Arc::new(ShardedDb::new(64).expect("create replay database"));
    let restored_dispatcher = Dispatcher::new(Arc::clone(&restored_database));
    replay(&path, |frame| restored_dispatcher.execute_sync(frame))
        .await
        .expect("replay compacted AOF");

    assert_eq!(capture_values(&restored_database, &keys), expected_values);
    assert_eq!(
        capture_expiration_deadlines(&restored_database, &keys),
        expected_deadlines,
        "AOF rewrite should preserve absolute expiration deadlines"
    );

    let elapsed_ms = i64::try_from(ttl_check_started.elapsed().as_millis()).unwrap_or(i64::MAX);
    for (key, before) in ttl_keys.iter().zip(ttl_before) {
        if before >= 0 {
            let expected_after = before.saturating_sub(elapsed_ms);
            let actual_after = pttl(&restored_dispatcher, key);
            assert!(
                actual_after.abs_diff(expected_after) <= 50,
                "remaining TTL differs by more than 50ms for {key:?}: \
                 before={before}, elapsed={elapsed_ms}, after={actual_after}"
            );
        }
    }

    assert!(matches!(
        restored_database
            .key_snapshot(&Bytes::from_static(b"typed:hash"))
            .map(|snapshot| snapshot.value),
        Some(DataValue::Hash(_))
    ));
    assert!(matches!(
        restored_database
            .key_snapshot(&Bytes::from_static(b"typed:list"))
            .map(|snapshot| snapshot.value),
        Some(DataValue::List(_))
    ));
    assert!(matches!(
        restored_database
            .key_snapshot(&Bytes::from_static(b"typed:set"))
            .map(|snapshot| snapshot.value),
        Some(DataValue::Set(_))
    ));
    assert!(matches!(
        restored_database
            .key_snapshot(&Bytes::from_static(b"typed:stream"))
            .map(|snapshot| snapshot.value),
        Some(DataValue::Stream(_))
    ));

    fs::remove_file(&path).await.expect("remove temporary AOF");
}

#[tokio::test]
async fn long_aof_cold_start_reports_large_key_recovery_diagnostics() {
    const HISTORY_WRITE_COUNT: usize = 25_000;
    const LARGE_VALUE_BYTES: usize = 4 * 1024 * 1024;

    let path = temporary_path();
    let (writer, writer_task) = AofWriter::start(&path, AppendFsync::No, AOF_QUEUE_CAPACITY)
        .await
        .expect("start AOF writer");
    let database = Arc::new(ShardedDb::new(64).expect("create database"));
    let dispatcher = Dispatcher::with_aof(Arc::clone(&database), writer.clone());
    let large_value = Bytes::from(vec![b'x'; LARGE_VALUE_BYTES]);

    assert_success(
        &dispatcher,
        owned_command([
            Bytes::from_static(b"SET"),
            Bytes::from_static(b"recovery:large"),
            large_value.clone(),
        ]),
    )
    .await;
    for index in 0..HISTORY_WRITE_COUNT {
        assert_success(
            &dispatcher,
            owned_command([
                Bytes::from_static(b"SET"),
                Bytes::from(format!("recovery:history:{index:05}")),
                Bytes::from(format!("value-{index}")),
            ]),
        )
        .await;
    }

    drop(dispatcher);
    drop(writer);
    writer_task
        .await
        .expect("join AOF writer task")
        .expect("AOF writer should flush the long log");

    let restored_database = Arc::new(ShardedDb::new(64).expect("create recovery database"));
    let restored_dispatcher = Dispatcher::new(Arc::clone(&restored_database));
    let recovery_started = Instant::now();
    let diagnostics =
        replay_with_diagnostics(&path, |frame| restored_dispatcher.execute_sync(frame))
            .await
            .expect("replay long AOF");
    let wall_elapsed_ms = u64::try_from(recovery_started.elapsed().as_millis()).unwrap_or(u64::MAX);
    let frames_per_second = diagnostics
        .frame_count
        .saturating_mul(1_000)
        .checked_div(diagnostics.elapsed_ms.max(1) as usize)
        .unwrap_or(0);
    println!(
        "R3_AOF_RECOVERY file_size_bytes={} valid_bytes={} frame_count={} repaired_tail_bytes={} replay_elapsed_ms={} wall_elapsed_ms={} frames_per_second={}",
        diagnostics.file_size_bytes,
        diagnostics.valid_bytes,
        diagnostics.frame_count,
        diagnostics.repaired_tail_bytes,
        diagnostics.elapsed_ms,
        wall_elapsed_ms,
        frames_per_second,
    );

    assert_eq!(
        diagnostics.frame_count,
        HISTORY_WRITE_COUNT + 1,
        "every historical write and the large value must be replayed"
    );
    assert_eq!(diagnostics.file_size_bytes, diagnostics.valid_bytes);
    assert_eq!(diagnostics.repaired_tail_bytes, 0);
    assert_eq!(
        restored_dispatcher.execute_sync(command(&[b"GET", b"recovery:large"])),
        Frame::BulkString(Some(large_value))
    );
    assert_eq!(
        restored_dispatcher.execute_sync(command(&[b"GET", b"recovery:history:24999",])),
        Frame::BulkString(Some(Bytes::from_static(b"value-24999")))
    );

    fs::remove_file(&path).await.expect("remove temporary AOF");
}

#[tokio::test]
async fn asynchronous_aof_replay_keeps_maxmemory_evictions() {
    let path = temporary_path();
    let database =
        Arc::new(ShardedDb::with_maxmemory(1, Some(100)).expect("one shard with maxmemory"));
    let (writer, writer_task) = AofWriter::start(&path, AppendFsync::No, 16)
        .await
        .expect("start AOF writer");
    let dispatcher = Dispatcher::with_aof(Arc::clone(&database), writer.clone());
    let evicted_key = Bytes::from_static(b"evicted:key");
    let retained_key = Bytes::from_static(b"retained:key");

    assert_success(&dispatcher, command(&[b"SET", b"evicted:key", b"old"])).await;
    assert!(database.key_snapshot(&evicted_key).is_some());
    assert_success(&dispatcher, command(&[b"SET", b"retained:key", b"new"])).await;

    assert!(
        database.key_snapshot(&evicted_key).is_none(),
        "the older key should be evicted by the subsequent write"
    );
    assert_eq!(
        database.get(&retained_key).expect("read retained key"),
        Some(Bytes::from_static(b"new")),
        "the write that caused eviction should remain in memory"
    );

    drop(dispatcher);
    drop(writer);
    writer_task
        .await
        .expect("join AOF writer task")
        .expect("AOF writer should flush queued writes");

    // Replay without a memory limit so the final state proves the log itself
    // contains DEL for the evicted key, rather than replay evicting it again.
    let restored_database = Arc::new(ShardedDb::new(1).expect("create replay database"));
    let restored_dispatcher = Dispatcher::new(Arc::clone(&restored_database));
    let mut replayed = Vec::new();
    replay(&path, |frame| {
        replayed.push(frame.clone());
        restored_dispatcher.execute_sync(frame)
    })
    .await
    .expect("replay AOF with eviction");

    assert!(
        replayed.contains(&command(&[b"DEL", b"evicted:key"])),
        "the asynchronous AOF should persist the eviction as DEL"
    );
    assert!(
        restored_database.key_snapshot(&evicted_key).is_none(),
        "the evicted key must not resurrect after replay"
    );
    assert_eq!(
        restored_database
            .get(&retained_key)
            .expect("read replayed key"),
        Some(Bytes::from_static(b"new")),
        "replay should retain the write that caused eviction"
    );

    fs::remove_file(&path).await.expect("remove temporary AOF");
}

#[tokio::test]
async fn rewrite_snapshot_eviction_is_followed_by_aof_delete() {
    let path = temporary_path();
    let rewrite_path = PathBuf::from(format!("{}.rewrite.tmp", path.display()));
    let database =
        Arc::new(ShardedDb::with_maxmemory(1, Some(100)).expect("one shard with maxmemory"));
    let (writer, writer_task) = AofWriter::start(&path, AppendFsync::No, 16)
        .await
        .expect("start AOF writer");
    let dispatcher = Dispatcher::with_aof(Arc::clone(&database), writer.clone());
    let evicted_key = Bytes::from_static(b"evicted:key");
    let retained_key = Bytes::from_static(b"retained:key");

    assert_success(&dispatcher, command(&[b"SET", b"evicted:key", b"old"])).await;
    assert!(database.key_snapshot(&evicted_key).is_some());

    // Hold the rewrite finalization barrier so the test can wait for the
    // single-shard snapshot to flush before its next write evicts this key.
    let rewrite_barrier = Arc::new(TokioMutex::new(()));
    let rewrite_guard = Arc::clone(&rewrite_barrier).lock_owned().await;
    writer
        .start_rewrite(Arc::clone(&database), Arc::clone(&rewrite_barrier))
        .await
        .expect("start background rewrite");

    timeout(Duration::from_secs(10), async {
        loop {
            if let Ok(metadata) = fs::metadata(&rewrite_path).await {
                if metadata.len() > 0 {
                    return;
                }
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("snapshot should flush within ten seconds");

    let snapshot_bytes = fs::read(&rewrite_path)
        .await
        .expect("read flushed rewrite snapshot");
    let mut snapshot_buffer = BytesMut::from(snapshot_bytes.as_slice());
    let mut snapshot_frames = Vec::new();
    while let Some(frame) = Parser::parse(&mut snapshot_buffer).expect("valid snapshot RESP") {
        snapshot_frames.push(frame);
    }
    assert!(
        snapshot_buffer.is_empty(),
        "snapshot should contain complete frames"
    );
    assert!(
        snapshot_frames.contains(&command(&[b"SET", b"evicted:key", b"old"])),
        "the snapshot should contain the key before maxmemory evicts it"
    );
    assert!(dispatcher.aof_rewrite_status().rewriting);

    assert_success(&dispatcher, command(&[b"SET", b"retained:key", b"new"])).await;
    assert!(dispatcher.aof_rewrite_status().rewriting);
    assert!(database.key_snapshot(&evicted_key).is_none());
    assert_eq!(
        database.get(&retained_key).expect("read retained key"),
        Some(Bytes::from_static(b"new"))
    );

    drop(rewrite_guard);
    wait_for_rewrite(&dispatcher).await;
    drop(dispatcher);
    drop(writer);
    writer_task
        .await
        .expect("join AOF writer task")
        .expect("AOF writer should flush the rewritten log");

    let restored_database = Arc::new(ShardedDb::new(1).expect("create replay database"));
    let restored_dispatcher = Dispatcher::new(Arc::clone(&restored_database));
    let mut replayed = Vec::new();
    replay(&path, |frame| {
        replayed.push(frame.clone());
        restored_dispatcher.execute_sync(frame)
    })
    .await
    .expect("replay rewritten AOF");

    assert!(
        replayed.contains(&command(&[b"DEL", b"evicted:key"])),
        "rewrite delta should persist the eviction as DEL"
    );
    assert!(restored_database.key_snapshot(&evicted_key).is_none());
    assert_eq!(
        restored_database
            .get(&retained_key)
            .expect("read replayed key"),
        Some(Bytes::from_static(b"new"))
    );

    fs::remove_file(&path).await.expect("remove temporary AOF");
}
