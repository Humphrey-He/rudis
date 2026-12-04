use bytes::Bytes;
use rudis::{
    cmd::Dispatcher,
    persistence::{replay, AofWriter, AppendFsync},
    protocol::Frame,
    storage::ShardedDb,
    CommandExecutor,
};
use std::{
    path::PathBuf,
    sync::{
        atomic::{AtomicU64, Ordering},
        Arc, Barrier,
    },
    thread,
    time::Duration,
};
use tokio::{fs, time::timeout};

static TEST_SEQUENCE: AtomicU64 = AtomicU64::new(0);

fn temporary_path() -> PathBuf {
    let sequence = TEST_SEQUENCE.fetch_add(1, Ordering::Relaxed);
    std::env::temp_dir().join(format!(
        "rudis-zset-cas-{}-{sequence}.resp",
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

fn integer(frame: Frame) -> i64 {
    match frame {
        Frame::Integer(value) => value,
        other => panic!("expected integer, got {other:?}"),
    }
}

fn bulk(frame: Frame) -> Option<Bytes> {
    match frame {
        Frame::BulkString(value) => value,
        other => panic!("expected bulk string, got {other:?}"),
    }
}

fn array(frame: Frame) -> Vec<Frame> {
    match frame {
        Frame::Array(Some(values)) => values,
        other => panic!("expected array, got {other:?}"),
    }
}

fn array_bytes(frame: Frame) -> Vec<Bytes> {
    array(frame)
        .into_iter()
        .map(|item| bulk(item).expect("non-null bulk string"))
        .collect()
}

fn run(dispatcher: &Dispatcher, args: &[&[u8]]) -> Frame {
    dispatcher.execute_sync(command(args))
}

fn dispatcher() -> Dispatcher {
    Dispatcher::new(Arc::new(ShardedDb::new(64).expect("64 shards")))
}

#[test]
fn zset_options_order_ranges_ttl_and_wrongtype_follow_contract() {
    let dispatcher = dispatcher();
    assert_eq!(
        integer(run(
            &dispatcher,
            &[b"ZADD", b"scores", b"1", b"c", b"1", b"a", b"2", b"b"]
        )),
        3
    );
    assert_eq!(integer(run(&dispatcher, &[b"ZCARD", b"scores"])), 3);
    assert_eq!(
        run(&dispatcher, &[b"TYPE", b"scores"]),
        Frame::SimpleString(Bytes::from_static(b"zset"))
    );
    assert_eq!(integer(run(&dispatcher, &[b"ZRANK", b"scores", b"a"])), 0);
    assert_eq!(integer(run(&dispatcher, &[b"ZRANK", b"scores", b"b"])), 2);
    assert_eq!(
        bulk(run(&dispatcher, &[b"ZSCORE", b"scores", b"c"])),
        Some(Bytes::from_static(b"1"))
    );
    assert_eq!(
        array_bytes(run(&dispatcher, &[b"ZRANGE", b"scores", b"0", b"-1"])),
        [b"a".as_slice(), b"c", b"b"].map(Bytes::from_static)
    );

    let with_scores = array_bytes(run(
        &dispatcher,
        &[b"ZRANGE", b"scores", b"0", b"1", b"WITHSCORES"],
    ));
    assert_eq!(
        with_scores,
        [b"a".as_slice(), b"1", b"c", b"1"].map(Bytes::from_static)
    );
    let score_page = array_bytes(run(
        &dispatcher,
        &[
            b"ZRANGEBYSCORE",
            b"scores",
            b"-inf",
            b"+inf",
            b"WITHSCORES",
            b"LIMIT",
            b"1",
            b"1",
        ],
    ));
    assert_eq!(score_page, [b"c".as_slice(), b"1"].map(Bytes::from_static));

    assert_eq!(
        integer(run(&dispatcher, &[b"ZADD", b"scores", b"NX", b"0", b"b"])),
        0
    );
    assert_eq!(
        bulk(run(&dispatcher, &[b"ZSCORE", b"scores", b"b"])),
        Some(Bytes::from_static(b"2"))
    );
    assert_eq!(
        integer(run(
            &dispatcher,
            &[b"ZADD", b"scores", b"XX", b"GT", b"CH", b"3", b"b"]
        )),
        1
    );
    assert_eq!(
        integer(run(
            &dispatcher,
            &[b"ZADD", b"scores", b"XX", b"GT", b"CH", b"3", b"b"]
        )),
        0
    );
    assert_eq!(
        integer(run(&dispatcher, &[b"ZADD", b"scores", b"CH", b"4", b"b"])),
        1
    );
    assert_eq!(
        integer(run(
            &dispatcher,
            &[b"ZADD", b"scores", b"XX", b"LT", b"0", b"c"]
        )),
        0
    );
    assert_eq!(
        bulk(run(&dispatcher, &[b"ZSCORE", b"scores", b"c"])),
        Some(Bytes::from_static(b"0"))
    );
    assert!(matches!(
        run(&dispatcher, &[b"ZADD", b"scores", b"NX", b"GT", b"5", b"c"]),
        Frame::Error(_)
    ));
    assert!(matches!(
        run(&dispatcher, &[b"ZADD", b"scores", b"NaN", b"bad"]),
        Frame::Error(_)
    ));
    assert_eq!(
        integer(run(
            &dispatcher,
            &[
                b"ZADD",
                b"infinity-scores",
                b"+inf",
                b"positive",
                b"-inf",
                b"negative"
            ]
        )),
        2
    );
    assert_eq!(
        bulk(run(
            &dispatcher,
            &[b"ZSCORE", b"infinity-scores", b"positive"]
        )),
        Some(Bytes::from_static(b"inf"))
    );
    assert_eq!(
        bulk(run(
            &dispatcher,
            &[b"ZSCORE", b"infinity-scores", b"negative"]
        )),
        Some(Bytes::from_static(b"-inf"))
    );
    assert_eq!(
        array_bytes(run(
            &dispatcher,
            &[b"ZRANGEBYSCORE", b"infinity-scores", b"+inf", b"+inf"]
        )),
        [b"positive".as_slice()].map(Bytes::from_static)
    );
    assert_eq!(
        array_bytes(run(
            &dispatcher,
            &[b"ZRANGEBYSCORE", b"infinity-scores", b"-inf", b"-inf"]
        )),
        [b"negative".as_slice()].map(Bytes::from_static)
    );
    assert_eq!(
        integer(run(
            &dispatcher,
            &[b"ZREMRANGEBYSCORE", b"infinity-scores", b"+inf", b"+inf",]
        )),
        1
    );
    assert_eq!(
        integer(run(&dispatcher, &[b"ZCARD", b"infinity-scores"])),
        1
    );
    assert!(array_bytes(run(
        &dispatcher,
        &[b"ZRANGEBYSCORE", b"infinity-scores", b"+inf", b"+inf"]
    ))
    .is_empty());
    assert_eq!(
        array_bytes(run(
            &dispatcher,
            &[b"ZRANGEBYSCORE", b"infinity-scores", b"-inf", b"-inf"]
        )),
        [b"negative".as_slice()].map(Bytes::from_static)
    );
    assert_eq!(
        integer(run(
            &dispatcher,
            &[b"ZREMRANGEBYSCORE", b"infinity-scores", b"-inf", b"-inf",]
        )),
        1
    );
    assert_eq!(
        integer(run(&dispatcher, &[b"ZCARD", b"infinity-scores"])),
        0
    );

    assert_eq!(
        integer(run(
            &dispatcher,
            &[b"ZADD", b"duplicate-pairs", b"1", b"member"]
        )),
        1
    );
    assert_eq!(
        integer(run(
            &dispatcher,
            &[
                b"ZADD",
                b"duplicate-pairs",
                b"CH",
                b"2",
                b"member",
                b"3",
                b"member",
            ]
        )),
        2
    );
    assert_eq!(
        bulk(run(
            &dispatcher,
            &[b"ZSCORE", b"duplicate-pairs", b"member"]
        )),
        Some(Bytes::from_static(b"3"))
    );

    assert_eq!(
        integer(run(
            &dispatcher,
            &[b"ZREMRANGEBYSCORE", b"scores", b"-inf", b"1"]
        )),
        2
    );
    assert_eq!(
        integer(run(&dispatcher, &[b"ZREM", b"scores", b"b", b"missing"])),
        1
    );
    assert_eq!(integer(run(&dispatcher, &[b"ZCARD", b"scores"])), 0);
    assert_eq!(
        array_bytes(run(
            &dispatcher,
            &[
                b"ZRANGEBYSCORE",
                b"missing",
                b"-inf",
                b"+inf",
                b"LIMIT",
                b"0",
                b"10",
            ]
        )),
        Vec::<Bytes>::new()
    );

    assert_eq!(
        integer(run(&dispatcher, &[b"ZADD", b"expiring", b"1", b"member"])),
        1
    );
    assert_eq!(
        integer(run(&dispatcher, &[b"PEXPIRE", b"expiring", b"100"])),
        1
    );
    assert!(integer(run(&dispatcher, &[b"PTTL", b"expiring"])) > 0);
    thread::sleep(Duration::from_millis(120));
    assert_eq!(integer(run(&dispatcher, &[b"ZCARD", b"expiring"])), 0);
    assert_eq!(integer(run(&dispatcher, &[b"EXISTS", b"expiring"])), 0);

    assert_eq!(
        run(&dispatcher, &[b"SET", b"wrong", b"type"]),
        Frame::SimpleString(Bytes::from_static(b"OK"))
    );
    assert!(matches!(
        run(&dispatcher, &[b"ZCARD", b"wrong"]),
        Frame::Error(error) if error.as_ref().starts_with(b"WRONGTYPE")
    ));
    assert_eq!(integer(run(&dispatcher, &[b"DEL", b"wrong"])), 1);
}

#[test]
fn cas_is_binary_safe_ttl_aware_and_atomic_under_contention() {
    let dispatcher = Arc::new(dispatcher());
    assert_eq!(
        run(&dispatcher, &[b"SET", b"cas", b"old", b"PX", b"30000"]),
        Frame::SimpleString(Bytes::from_static(b"OK"))
    );
    assert_eq!(
        integer(run(
            &dispatcher,
            &[b"SETIFEQ", b"cas", b"new", b"old", b"PX", b"20000"]
        )),
        1
    );
    assert_eq!(
        bulk(run(&dispatcher, &[b"GET", b"cas"])),
        Some(Bytes::from_static(b"new"))
    );
    assert!(integer(run(&dispatcher, &[b"PTTL", b"cas"])) > 0);
    assert_eq!(
        integer(run(&dispatcher, &[b"SETIFEQ", b"cas", b"lost", b"old"])),
        0
    );
    assert_eq!(
        run(
            &dispatcher,
            &[b"SET", b"clear-ttl", b"before", b"PX", b"30000"]
        ),
        Frame::SimpleString(Bytes::from_static(b"OK"))
    );
    assert_eq!(
        integer(run(
            &dispatcher,
            &[b"SETIFEQ", b"clear-ttl", b"after", b"before"]
        )),
        1
    );
    assert_eq!(integer(run(&dispatcher, &[b"PTTL", b"clear-ttl"])), -1);
    assert_eq!(
        integer(run(&dispatcher, &[b"DELIFEQ", b"clear-ttl", b"after"])),
        1
    );
    assert_eq!(
        integer(run(&dispatcher, &[b"DELIFEQ", b"clear-ttl", b"after"])),
        0
    );

    assert_eq!(
        run(&dispatcher, &[b"SET", b"binary", b"a\0b\r\nc"]),
        Frame::SimpleString(Bytes::from_static(b"OK"))
    );
    assert_eq!(
        integer(run(
            &dispatcher,
            &[b"SETIFEQ", b"binary", b"next\0value", b"a\0b\r\nc"]
        )),
        1
    );
    assert_eq!(
        bulk(run(&dispatcher, &[b"GET", b"binary"])),
        Some(Bytes::from_static(b"next\0value"))
    );
    assert_eq!(
        integer(run(&dispatcher, &[b"ZADD", b"z-binary", b"1", b"m\0x"])),
        1
    );
    assert_eq!(
        bulk(run(&dispatcher, &[b"ZSCORE", b"z-binary", b"m\0x"])),
        Some(Bytes::from_static(b"1"))
    );

    let key = b"race";
    let old_value = b"initial";
    assert_eq!(
        run(&dispatcher, &[b"SET", key, old_value]),
        Frame::SimpleString(Bytes::from_static(b"OK"))
    );
    let contenders = 24;
    let barrier = Arc::new(Barrier::new(contenders));
    let mut tasks = Vec::with_capacity(contenders);
    for index in 0..contenders {
        let dispatcher = Arc::clone(&dispatcher);
        let barrier = Arc::clone(&barrier);
        tasks.push(thread::spawn(move || {
            let new_value = format!("winner-{index}");
            barrier.wait();
            integer(run(
                &dispatcher,
                &[b"SETIFEQ", key, new_value.as_bytes(), old_value],
            ))
        }));
    }
    let successes = tasks
        .into_iter()
        .map(|task| task.join().expect("CAS worker should finish"))
        .sum::<i64>();
    assert_eq!(successes, 1, "exactly one contender must compare and set");

    assert_eq!(
        run(&dispatcher, &[b"SET", b"delete-race", b"token"]),
        Frame::SimpleString(Bytes::from_static(b"OK"))
    );
    let barrier = Arc::new(Barrier::new(contenders));
    let mut tasks = Vec::with_capacity(contenders);
    for _ in 0..contenders {
        let dispatcher = Arc::clone(&dispatcher);
        let barrier = Arc::clone(&barrier);
        tasks.push(thread::spawn(move || {
            barrier.wait();
            integer(run(&dispatcher, &[b"DELIFEQ", b"delete-race", b"token"]))
        }));
    }
    let deletions = tasks
        .into_iter()
        .map(|task| task.join().expect("delete worker should finish"))
        .sum::<i64>();
    assert_eq!(deletions, 1, "exactly one contender must delete the value");

    assert_eq!(
        run(&dispatcher, &[b"SET", b"expire-cas", b"old", b"PX", b"1"]),
        Frame::SimpleString(Bytes::from_static(b"OK"))
    );
    thread::sleep(Duration::from_millis(20));
    assert_eq!(
        integer(run(
            &dispatcher,
            &[b"SETIFEQ", b"expire-cas", b"new", b"old"]
        )),
        0
    );
    assert_eq!(
        integer(run(&dispatcher, &[b"DELIFEQ", b"expire-cas", b"old"])),
        0
    );
    assert_eq!(
        integer(run(&dispatcher, &[b"HSET", b"hash", b"field", b"value"])),
        1
    );
    assert!(matches!(
        run(&dispatcher, &[b"DELIFEQ", b"hash", b"value"]),
        Frame::Error(error) if error.as_ref().starts_with(b"WRONGTYPE")
    ));
    assert!(matches!(
        run(&dispatcher, &[b"SETIFEQ", b"hash", b"new", b"value"]),
        Frame::Error(error) if error.as_ref().starts_with(b"WRONGTYPE")
    ));
}

#[tokio::test]
async fn cas_and_zset_survive_aof_append_replay_and_background_rewrite() {
    let path = temporary_path();
    let (writer, writer_task) = AofWriter::start(&path, AppendFsync::No, 1024)
        .await
        .expect("start AOF writer");
    let database = Arc::new(ShardedDb::new(64).expect("64 shards"));
    let dispatcher = Dispatcher::with_aof(database, writer.clone());

    assert_eq!(
        dispatcher.execute(command(&[b"SET", b"cas", b"old"])).await,
        Frame::SimpleString(Bytes::from_static(b"OK"))
    );
    assert_eq!(
        integer(
            dispatcher
                .execute(command(&[
                    b"SETIFEQ", b"cas", b"new", b"old", b"PX", b"60000",
                ]))
                .await
        ),
        1
    );
    assert_eq!(
        dispatcher
            .execute(command(&[b"SET", b"remove-me", b"token"]))
            .await,
        Frame::SimpleString(Bytes::from_static(b"OK"))
    );
    assert_eq!(
        integer(
            dispatcher
                .execute(command(&[b"DELIFEQ", b"remove-me", b"token"]))
                .await
        ),
        1
    );
    assert_eq!(
        integer(
            dispatcher
                .execute(command(&[
                    b"ZADD", b"queue", b"NX", b"1.5", b"job-b", b"2", b"job-a",
                ]))
                .await
        ),
        2
    );
    assert_eq!(
        integer(
            dispatcher
                .execute(command(&[
                    b"ZADD",
                    b"queue-inf",
                    b"+inf",
                    b"job-positive",
                    b"-inf",
                    b"job-negative",
                ]))
                .await
        ),
        2
    );
    assert_eq!(
        integer(
            dispatcher
                .execute(command(&[b"PEXPIRE", b"queue", b"60000"]))
                .await
        ),
        1
    );
    assert_eq!(
        integer(
            dispatcher
                .execute(command(&[b"SETIFEQ", b"cas", b"ignored", b"wrong"]))
                .await
        ),
        0
    );

    let rewrite = dispatcher.execute(command(&[b"BGREWRITEAOF"])).await;
    assert!(
        matches!(rewrite, Frame::SimpleString(_)),
        "rewrite start: {rewrite:?}"
    );
    timeout(Duration::from_secs(20), async {
        while dispatcher.aof_rewrite_status().rewriting {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("rewrite should finish");
    drop(dispatcher);
    drop(writer);
    writer_task
        .await
        .expect("join AOF writer")
        .expect("AOF writer should stop cleanly");

    let restored = Arc::new(ShardedDb::new(64).expect("64 shards"));
    let replay_dispatcher = Dispatcher::new(Arc::clone(&restored));
    replay(&path, |frame| replay_dispatcher.execute_sync(frame))
        .await
        .expect("replay compacted AOF");
    assert_eq!(
        bulk(run(&replay_dispatcher, &[b"GET", b"cas"])),
        Some(Bytes::from_static(b"new"))
    );
    assert!(integer(run(&replay_dispatcher, &[b"PTTL", b"cas"])) > 0);
    assert_eq!(
        integer(run(&replay_dispatcher, &[b"EXISTS", b"remove-me"])),
        0
    );
    assert_eq!(integer(run(&replay_dispatcher, &[b"ZCARD", b"queue"])), 2);
    assert_eq!(
        array_bytes(run(&replay_dispatcher, &[b"ZRANGE", b"queue", b"0", b"-1"])),
        [b"job-b".as_slice(), b"job-a"].map(Bytes::from_static)
    );
    assert!(integer(run(&replay_dispatcher, &[b"PTTL", b"queue"])) > 0);
    assert_eq!(
        integer(run(&replay_dispatcher, &[b"ZCARD", b"queue-inf"])),
        2
    );
    assert_eq!(
        array_bytes(run(
            &replay_dispatcher,
            &[b"ZRANGEBYSCORE", b"queue-inf", b"+inf", b"+inf"]
        )),
        [b"job-positive".as_slice()].map(Bytes::from_static)
    );
    assert_eq!(
        array_bytes(run(
            &replay_dispatcher,
            &[b"ZRANGEBYSCORE", b"queue-inf", b"-inf", b"-inf"]
        )),
        [b"job-negative".as_slice()].map(Bytes::from_static)
    );
    fs::remove_file(path).await.expect("remove AOF test file");
}
