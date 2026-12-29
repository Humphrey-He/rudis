use bytes::{Bytes, BytesMut};
use rudis::{
    cmd::Dispatcher,
    persistence::{replay, AofWriter, AppendFsync},
    protocol::{Frame, Parser},
    server,
    storage::ShardedDb,
    CommandExecutor,
};
use std::collections::BTreeSet;
use std::net::{SocketAddr, TcpListener as StdTcpListener};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::sync::watch;
use tokio::task::JoinHandle;
use tokio::time::timeout;

const WRONGTYPE: &[u8] = b"WRONGTYPE Operation against a key holding the wrong kind of value";
static AOF_SEQUENCE: AtomicU64 = AtomicU64::new(0);

fn dispatcher() -> Dispatcher {
    Dispatcher::new(Arc::new(ShardedDb::new(64).expect("64 shards")))
}

fn command(args: &[&[u8]]) -> Frame {
    Frame::Array(Some(
        args.iter()
            .map(|arg| Frame::BulkString(Some(Bytes::copy_from_slice(arg))))
            .collect(),
    ))
}

fn run(dispatcher: &Dispatcher, args: &[&[u8]]) -> Frame {
    dispatcher.execute_sync(command(args))
}

fn number(frame: Frame) -> i64 {
    match frame {
        Frame::Integer(value) => value,
        other => panic!("expected integer, got {other:?}"),
    }
}

fn array(frame: Frame) -> Vec<Frame> {
    match frame {
        Frame::Array(Some(values)) => values,
        other => panic!("expected array, got {other:?}"),
    }
}

fn bulk(frame: Frame) -> Bytes {
    match frame {
        Frame::BulkString(Some(value)) => value,
        other => panic!("expected bulk string, got {other:?}"),
    }
}

fn ok(frame: Frame) {
    assert_eq!(frame, Frame::SimpleString(Bytes::from_static(b"OK")));
}

fn assert_wrongtype(frame: Frame) {
    assert_eq!(frame, Frame::Error(Bytes::from_static(WRONGTYPE)));
}

fn keys(frame: Frame) -> BTreeSet<Bytes> {
    array(frame).into_iter().map(bulk).collect()
}

fn scan_all(dispatcher: &Dispatcher, pattern: &[u8], kind: Option<&[u8]>) -> BTreeSet<Bytes> {
    let mut cursor = Bytes::from_static(b"0");
    let mut found = BTreeSet::new();
    for _ in 0..10_000 {
        let mut args: Vec<&[u8]> = vec![b"SCAN", &cursor, b"MATCH", pattern, b"COUNT", b"2"];
        if let Some(kind) = kind {
            args.extend([b"TYPE".as_slice(), kind]);
        }
        let mut page = array(run(dispatcher, &args)).into_iter();
        cursor = bulk(page.next().expect("SCAN cursor"));
        let values = page.next().expect("SCAN values");
        assert!(page.next().is_none(), "SCAN must return exactly two items");
        found.extend(keys(values));
        if cursor.as_ref() == b"0" {
            return found;
        }
    }
    panic!("SCAN did not terminate on a stable small keyspace");
}

fn create(dispatcher: &Dispatcher, kind: &str, key: &[u8]) {
    let response = match kind {
        "string" => run(dispatcher, &[b"SET", key, b"old"]),
        "hash" => run(dispatcher, &[b"HSET", key, b"field", b"old"]),
        "list" => run(dispatcher, &[b"LPUSH", key, b"old"]),
        "set" => run(dispatcher, &[b"SADD", key, b"old"]),
        "stream" => run(dispatcher, &[b"XADD", key, b"*", b"field", b"old"]),
        _ => unreachable!(),
    };
    assert!(!matches!(response, Frame::Error(_)), "{response:?}");
}

#[test]
fn wrongtype_is_exact_across_string_hash_list_set_and_stream() {
    let dispatcher = dispatcher();
    for kind in ["string", "hash", "list", "set", "stream"] {
        create(&dispatcher, kind, kind.as_bytes());
    }
    for kind in ["hash", "list", "set", "stream"] {
        let key = kind.as_bytes();
        assert_wrongtype(run(&dispatcher, &[b"GET", key]));
        assert_wrongtype(run(&dispatcher, &[b"INCR", key]));
    }
    for kind in ["string", "list", "set", "stream"] {
        assert_wrongtype(run(&dispatcher, &[b"HGET", kind.as_bytes(), b"field"]));
    }
    for kind in ["string", "hash", "set", "stream"] {
        assert_wrongtype(run(&dispatcher, &[b"LPUSH", kind.as_bytes(), b"value"]));
    }
    for kind in ["string", "hash", "list", "stream"] {
        assert_wrongtype(run(&dispatcher, &[b"SADD", kind.as_bytes(), b"value"]));
    }
    for kind in ["string", "hash", "list", "set"] {
        assert_wrongtype(run(
            &dispatcher,
            &[b"XADD", kind.as_bytes(), b"*", b"field", b"value"],
        ));
    }
    // Redis MGET treats a non-string value as nil rather than WRONGTYPE.
    assert_eq!(
        run(&dispatcher, &[b"MGET", b"hash", b"missing"]),
        Frame::Array(Some(vec![Frame::BulkString(None), Frame::BulkString(None)]))
    );
}

#[test]
fn ttl_precision_persist_and_immediate_expiration_follow_resp2() {
    let dispatcher = dispatcher();
    for name in [b"TTL".as_slice(), b"PTTL"] {
        assert_eq!(number(run(&dispatcher, &[name, b"missing"])), -2);
    }
    ok(run(&dispatcher, &[b"SET", b"ttl", b"value"]));
    assert_eq!(number(run(&dispatcher, &[b"TTL", b"ttl"])), -1);
    assert_eq!(number(run(&dispatcher, &[b"PTTL", b"ttl"])), -1);
    assert_eq!(number(run(&dispatcher, &[b"PERSIST", b"ttl"])), 0);

    let started = Instant::now();
    assert_eq!(number(run(&dispatcher, &[b"PEXPIRE", b"ttl", b"60900"])), 1);
    let before = number(run(&dispatcher, &[b"PTTL", b"ttl"]));
    let seconds = number(run(&dispatcher, &[b"TTL", b"ttl"]));
    let after = number(run(&dispatcher, &[b"PTTL", b"ttl"]));
    let elapsed = i64::try_from(started.elapsed().as_millis()).expect("test duration fits i64");
    assert!(before <= 60_900 && after >= 60_900 - elapsed - 30);
    assert!(after <= before);
    assert!(seconds >= (after + 500) / 1000 && seconds <= (before + 500) / 1000);

    assert_eq!(number(run(&dispatcher, &[b"PERSIST", b"ttl"])), 1);
    assert_eq!(number(run(&dispatcher, &[b"TTL", b"ttl"])), -1);
    assert_eq!(number(run(&dispatcher, &[b"PTTL", b"ttl"])), -1);
    assert_eq!(number(run(&dispatcher, &[b"PERSIST", b"ttl"])), 0);
    assert_eq!(number(run(&dispatcher, &[b"EXPIRE", b"ttl", b"2"])), 1);
    let pttl = number(run(&dispatcher, &[b"PTTL", b"ttl"]));
    assert!((1..=2000).contains(&pttl));
    assert_eq!(number(run(&dispatcher, &[b"PEXPIRE", b"ttl", b"0"])), 1);
    assert_eq!(run(&dispatcher, &[b"GET", b"ttl"]), Frame::BulkString(None));
    assert_eq!(number(run(&dispatcher, &[b"PERSIST", b"ttl"])), 0);
    assert_eq!(number(run(&dispatcher, &[b"EXPIRE", b"missing", b"2"])), 0);
    assert_eq!(number(run(&dispatcher, &[b"PEXPIRE", b"missing", b"2"])), 0);
    for value in [b"0".as_slice(), b"-1"] {
        ok(run(&dispatcher, &[b"SET", b"immediate", b"value"]));
        assert_eq!(
            number(run(&dispatcher, &[b"EXPIRE", b"immediate", value])),
            1
        );
        assert_eq!(number(run(&dispatcher, &[b"TTL", b"immediate"])), -2);
    }
}

#[test]
fn expired_keys_are_invisible_and_writes_recreate_types_without_background_cleanup() {
    let dispatcher = dispatcher();
    for kind in ["string", "hash", "list", "set", "stream"] {
        for operation in [
            "get", "exists", "keys", "scan", "read", "write", "retype", "persist",
        ] {
            let key = format!("lazy:{kind}:{operation}");
            create(&dispatcher, kind, key.as_bytes());
            assert_eq!(
                number(run(&dispatcher, &[b"PEXPIRE", key.as_bytes(), b"1"])),
                1
            );
        }
    }
    // No expiry-cleanup task is started: each tested operation must handle expiry itself.
    std::thread::sleep(Duration::from_millis(30));
    for kind in ["string", "hash", "list", "set", "stream"] {
        let get = format!("lazy:{kind}:get");
        assert_eq!(
            run(&dispatcher, &[b"GET", get.as_bytes()]),
            Frame::BulkString(None)
        );
        let exists = format!("lazy:{kind}:exists");
        assert_eq!(number(run(&dispatcher, &[b"EXISTS", exists.as_bytes()])), 0);
        let listed = format!("lazy:{kind}:keys");
        assert!(keys(run(&dispatcher, &[b"KEYS", listed.as_bytes()])).is_empty());
        let scanned = format!("lazy:{kind}:scan");
        assert!(scan_all(&dispatcher, scanned.as_bytes(), None).is_empty());
        let persist = format!("lazy:{kind}:persist");
        assert_eq!(
            number(run(&dispatcher, &[b"PERSIST", persist.as_bytes()])),
            0
        );
        assert_eq!(number(run(&dispatcher, &[b"PTTL", persist.as_bytes()])), -2);
        let read = format!("lazy:{kind}:read");
        let result = match kind {
            "string" => run(&dispatcher, &[b"GET", read.as_bytes()]),
            "hash" => run(&dispatcher, &[b"HGETALL", read.as_bytes()]),
            "list" => run(&dispatcher, &[b"LRANGE", read.as_bytes(), b"0", b"-1"]),
            "set" => run(&dispatcher, &[b"SMEMBERS", read.as_bytes()]),
            "stream" => run(&dispatcher, &[b"XLEN", read.as_bytes()]),
            _ => unreachable!(),
        };
        match kind {
            "string" => assert_eq!(result, Frame::BulkString(None)),
            "stream" => assert_eq!(result, Frame::Integer(0)),
            _ => assert_eq!(result, Frame::Array(Some(Vec::new()))),
        }
        let written = format!("lazy:{kind}:write");
        match kind {
            "string" => ok(run(&dispatcher, &[b"SET", written.as_bytes(), b"fresh"])),
            "hash" => assert_eq!(
                number(run(
                    &dispatcher,
                    &[b"HSET", written.as_bytes(), b"field", b"fresh"]
                )),
                1
            ),
            "list" => assert_eq!(
                number(run(&dispatcher, &[b"LPUSH", written.as_bytes(), b"fresh"])),
                1
            ),
            "set" => assert_eq!(
                number(run(&dispatcher, &[b"SADD", written.as_bytes(), b"old"])),
                1
            ),
            "stream" => {
                let id = bulk(run(
                    &dispatcher,
                    &[b"XADD", written.as_bytes(), b"*", b"field", b"fresh"],
                ));
                assert!(!id.is_empty());
                assert_eq!(number(run(&dispatcher, &[b"XLEN", written.as_bytes()])), 1);
            }
            _ => unreachable!(),
        }
        assert_eq!(number(run(&dispatcher, &[b"PTTL", written.as_bytes()])), -1);
        let retyped = format!("lazy:{kind}:retype");
        assert_eq!(
            number(run(
                &dispatcher,
                &[b"HSET", retyped.as_bytes(), b"field", b"fresh"]
            )),
            1
        );
        assert_eq!(
            bulk(run(&dispatcher, &[b"HGET", retyped.as_bytes(), b"field"])).as_ref(),
            b"fresh"
        );
        assert_eq!(number(run(&dispatcher, &[b"PTTL", retyped.as_bytes()])), -1);
    }
}

#[test]
fn empty_and_binary_data_round_trip_across_structures() {
    let dispatcher = dispatcher();
    ok(run(&dispatcher, &[b"SET", b"", b""]));
    assert_eq!(bulk(run(&dispatcher, &[b"GET", b""])), Bytes::new());
    let key = b"binary\r\n\0key";
    let data = b"value\0\r\n\xff";
    ok(run(&dispatcher, &[b"SET", key, data]));
    assert_eq!(bulk(run(&dispatcher, &[b"GET", key])).as_ref(), data);
    assert_eq!(
        number(run(&dispatcher, &[b"HSET", b"binary:hash", key, data])),
        1
    );
    assert_eq!(
        bulk(run(&dispatcher, &[b"HGET", b"binary:hash", key])).as_ref(),
        data
    );
    assert_eq!(
        number(run(&dispatcher, &[b"LPUSH", b"binary:list", data])),
        1
    );
    assert_eq!(
        bulk(run(&dispatcher, &[b"LPOP", b"binary:list"])).as_ref(),
        data
    );
    assert_eq!(number(run(&dispatcher, &[b"SADD", b"binary:set", data])), 1);
    assert_eq!(
        number(run(&dispatcher, &[b"SISMEMBER", b"binary:set", data])),
        1
    );
    assert_eq!(number(run(&dispatcher, &[b"SREM", b"binary:set", data])), 1);
    assert_eq!(number(run(&dispatcher, &[b"DEL", key, b""])), 2);
}

#[test]
fn keys_and_scan_support_binary_globs_type_filtering_and_expiry() {
    let dispatcher = dispatcher();
    for key in [
        b"matrix:a".as_slice(),
        b"matrix:b",
        b"matrix:c",
        b"matrix:*",
        b"matrix:\0\r\n",
    ] {
        ok(run(&dispatcher, &[b"SET", key, b"value"]));
    }
    create(&dispatcher, "hash", b"matrix:hash");
    ok(run(
        &dispatcher,
        &[b"SET", b"matrix:expired", b"value", b"PX", b"1"],
    ));
    std::thread::sleep(Duration::from_millis(30));
    assert_eq!(
        keys(run(&dispatcher, &[b"KEYS", b"matrix:[a-b]"])),
        BTreeSet::from([
            Bytes::from_static(b"matrix:a"),
            Bytes::from_static(b"matrix:b")
        ])
    );
    assert_eq!(
        keys(run(&dispatcher, &[b"KEYS", b"matrix:\\*"])),
        BTreeSet::from([Bytes::from_static(b"matrix:*")])
    );
    assert_eq!(
        keys(run(&dispatcher, &[b"KEYS", b"matrix:[^a]"])),
        BTreeSet::from([
            Bytes::from_static(b"matrix:b"),
            Bytes::from_static(b"matrix:c"),
            Bytes::from_static(b"matrix:*"),
        ])
    );
    assert_eq!(
        scan_all(&dispatcher, b"matrix:*", Some(b"hash")),
        BTreeSet::from([Bytes::from_static(b"matrix:hash")])
    );
    let strings = scan_all(&dispatcher, b"matrix:*", Some(b"string"));
    assert_eq!(strings.len(), 5);
    assert!(strings.contains(b"matrix:\0\r\n".as_slice()));
    assert!(!strings.contains(b"matrix:expired".as_slice()));
    for args in [
        vec![b"SCAN".as_slice(), b"not-a-cursor"],
        vec![b"SCAN".as_slice(), b"0", b"COUNT", b"0"],
        vec![b"SCAN".as_slice(), b"0", b"MATCH"],
        vec![b"KEYS".as_slice()],
    ] {
        assert!(matches!(run(&dispatcher, &args), Frame::Error(_)));
    }
}

#[test]
fn unsupported_features_return_errors_without_claiming_full_redis_compatibility() {
    let dispatcher = dispatcher();
    for args in [
        vec![b"HELLO".as_slice(), b"3"],
        vec![b"MULTI".as_slice()],
        vec![b"EXEC".as_slice()],
        vec![b"EVAL".as_slice(), b"return 1", b"0"],
        vec![b"CLUSTER".as_slice(), b"INFO"],
        vec![b"REPLICAOF".as_slice(), b"NO", b"ONE"],
    ] {
        match run(&dispatcher, &args) {
            Frame::Error(value) => assert!(value.starts_with(b"ERR unknown command")),
            other => panic!("unsupported command returned {other:?}"),
        }
    }
}

#[test]
fn client_handshake_setinfo_accepts_library_name_and_version() {
    let dispatcher = dispatcher();
    ok(run(
        &dispatcher,
        &[b"CLIENT", b"SETNAME", b"compat-matrix"],
    ));
    ok(run(
        &dispatcher,
        &[b"CLIENT", b"SETINFO", b"LIB-NAME", b"compat-matrix"],
    ));
    ok(run(
        &dispatcher,
        &[b"CLIENT", b"SETINFO", b"LIB-VER", b"2.0.0"],
    ));
    let unknown = run(
        &dispatcher,
        &[b"CLIENT", b"SETINFO", b"UNKNOWN", b"compat-matrix"],
    );
    assert_eq!(
        unknown,
        Frame::Error(Bytes::from_static(
            b"ERR unknown subcommand 'client|setinfo'",
        ))
    );
}

async fn start_server() -> (
    TcpStream,
    watch::Sender<bool>,
    JoinHandle<std::io::Result<()>>,
) {
    let listener = StdTcpListener::bind("127.0.0.1:0").expect("reserve loopback port");
    let addr: SocketAddr = listener.local_addr().expect("reserved address");
    drop(listener);
    let executor = Arc::new(dispatcher());
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let task = tokio::spawn(server::run(addr, executor, shutdown_rx));
    let stream = timeout(Duration::from_secs(5), async {
        loop {
            match TcpStream::connect(addr).await {
                Ok(stream) => break stream,
                Err(_) => tokio::time::sleep(Duration::from_millis(10)).await,
            }
        }
    })
    .await
    .expect("isolated server startup");
    (stream, shutdown_tx, task)
}

async fn read_response<R: AsyncRead + Unpin>(reader: &mut R, buffered: &mut BytesMut) -> Frame {
    loop {
        if let Some(frame) = Parser::parse(buffered).expect("valid RESP2 response") {
            return frame;
        }
        let read = reader.read_buf(buffered).await.expect("read response");
        assert_ne!(read, 0, "server closed before all pipeline replies");
    }
}

async fn stop_server(shutdown: watch::Sender<bool>, task: JoinHandle<std::io::Result<()>>) {
    shutdown.send(true).expect("request shutdown");
    timeout(Duration::from_secs(5), task)
        .await
        .expect("server shutdown timeout")
        .expect("server task panic")
        .expect("server shutdown error");
}

#[tokio::test]
async fn mixed_tcp_pipeline_is_ordered_and_errors_do_not_break_the_connection() {
    let (mut stream, shutdown, task) = start_server().await;
    let requests = [
        command(&[b"HSET", b"hash", b"field", b"value"]),
        command(&[b"GET", b"hash"]),
        command(&[b"SET", b"key", b"value", b"NX", b"XX"]),
        command(&[b"SET", b"key", b"value"]),
        command(&[b"GET", b"key"]),
        command(&[b"GET"]),
        command(&[b"INCR", b"counter"]),
        command(&[b"PING"]),
    ];
    let mut input = BytesMut::new();
    for request in requests {
        request.encode(&mut input);
    }
    stream
        .write_all(&input)
        .await
        .expect("write mixed pipeline");
    let expected = [
        Frame::Integer(1),
        Frame::Error(Bytes::from_static(WRONGTYPE)),
        Frame::Error(Bytes::from_static(b"ERR syntax error")),
        Frame::SimpleString(Bytes::from_static(b"OK")),
        Frame::BulkString(Some(Bytes::from_static(b"value"))),
        Frame::Error(Bytes::from_static(
            b"ERR wrong number of arguments for 'get' command",
        )),
        Frame::Integer(1),
        Frame::SimpleString(Bytes::from_static(b"PONG")),
    ];
    let mut buffered = BytesMut::new();
    timeout(Duration::from_secs(10), async {
        for expected in expected {
            assert_eq!(read_response(&mut stream, &mut buffered).await, expected);
        }
        input.clear();
        command(&[b"GET", b"counter"]).encode(&mut input);
        stream.write_all(&input).await.expect("reuse connection");
        assert_eq!(
            read_response(&mut stream, &mut buffered).await,
            Frame::BulkString(Some(Bytes::from_static(b"1")))
        );
    })
    .await
    .expect("mixed pipeline timeout");
    drop(stream);
    stop_server(shutdown, task).await;
}

fn pipeline_value(index: usize) -> String {
    format!("{index:08}:{}", "binary\r\n\0payload".repeat(32))
}

#[tokio::test]
async fn twenty_thousand_frame_pipeline_survives_bidirectional_backpressure() {
    let (stream, shutdown, task) = start_server().await;
    let (mut reader, mut writer) = stream.into_split();
    let mut input = BytesMut::new();
    for index in 0..10_000 {
        let key = format!("large:{index}");
        let value = pipeline_value(index);
        command(&[b"SET", key.as_bytes(), value.as_bytes()]).encode(&mut input);
        command(&[b"GET", key.as_bytes()]).encode(&mut input);
    }
    let writing = tokio::spawn(async move {
        writer
            .write_all(&input)
            .await
            .expect("write large pipeline");
        writer.shutdown().await.expect("finish pipeline input");
    });
    let mut buffered = BytesMut::new();
    timeout(Duration::from_secs(30), async {
        for index in 0..10_000 {
            ok(read_response(&mut reader, &mut buffered).await);
            assert_eq!(
                bulk(read_response(&mut reader, &mut buffered).await),
                pipeline_value(index).as_bytes()
            );
        }
        writing.await.expect("pipeline writer did not panic");
    })
    .await
    .expect("large pipeline timeout");
    drop(reader);
    stop_server(shutdown, task).await;
}

#[tokio::test]
async fn relative_expiry_and_persist_replay_with_absolute_deadlines_and_noop_filtering() {
    let sequence = AOF_SEQUENCE.fetch_add(1, Ordering::Relaxed);
    let path = std::env::temp_dir().join(format!(
        "rudis-compat-matrix-aof-{}-{sequence}.resp",
        std::process::id()
    ));
    let database = Arc::new(ShardedDb::new(64).expect("64 shards"));
    let (writer, writing) = AofWriter::start(&path, AppendFsync::Always, 64)
        .await
        .expect("start isolated AOF");
    let dispatcher = Dispatcher::with_aof(Arc::clone(&database), writer.clone());
    for key in [b"deadline".as_slice(), b"persisted", b"deleted"] {
        ok(dispatcher.execute(command(&[b"SET", key, b"value"])).await);
    }
    assert_eq!(
        number(
            dispatcher
                .execute(command(&[b"PEXPIRE", b"deadline", b"60000"]))
                .await
        ),
        1
    );
    let original_deadline = database
        .expire_at_unix_ms(&Bytes::from_static(b"deadline"))
        .expect("absolute deadline");
    assert_eq!(
        number(
            dispatcher
                .execute(command(&[b"PEXPIRE", b"persisted", b"60000"]))
                .await
        ),
        1
    );
    for expected in [1, 0] {
        assert_eq!(
            number(
                dispatcher
                    .execute(command(&[b"PERSIST", b"persisted"]))
                    .await
            ),
            expected
        );
    }
    assert_eq!(
        number(
            dispatcher
                .execute(command(&[b"PEXPIRE", b"deleted", b"0"]))
                .await
        ),
        1
    );
    assert_eq!(
        number(
            dispatcher
                .execute(command(&[b"PEXPIRE", b"missing", b"60000"]))
                .await
        ),
        0
    );
    drop(dispatcher);
    drop(writer);
    writing.await.expect("join AOF writer").expect("flush AOF");
    let mut bytes = BytesMut::from(tokio::fs::read(&path).await.expect("read AOF").as_slice());
    let mut persisted_commands = Vec::new();
    while let Some(frame) = Parser::parse(&mut bytes).expect("valid AOF frame") {
        persisted_commands.push(array(frame));
    }
    assert!(bytes.is_empty());
    let names: Vec<Bytes> = persisted_commands
        .iter()
        .map(|args| bulk(args[0].clone()))
        .collect();
    assert!(!names.iter().any(|name| name.as_ref() == b"PEXPIRE"));
    assert_eq!(
        names
            .iter()
            .filter(|name| name.as_ref() == b"PEXPIREAT")
            .count(),
        2
    );
    assert_eq!(
        names
            .iter()
            .filter(|name| name.as_ref() == b"PERSIST")
            .count(),
        1
    );
    assert!(names.iter().any(|name| name.as_ref() == b"DEL"));
    let restored = Arc::new(ShardedDb::new(64).expect("64 shards"));
    let replay_dispatcher = Dispatcher::new(Arc::clone(&restored));
    replay(&path, |frame| replay_dispatcher.execute_sync(frame))
        .await
        .expect("replay TTL mutations");
    assert_eq!(
        restored.expire_at_unix_ms(&Bytes::from_static(b"deadline")),
        Some(original_deadline)
    );
    assert_eq!(
        number(run(&replay_dispatcher, &[b"PTTL", b"persisted"])),
        -1
    );
    assert_eq!(
        bulk(run(&replay_dispatcher, &[b"GET", b"persisted"])).as_ref(),
        b"value"
    );
    assert_eq!(
        run(&replay_dispatcher, &[b"GET", b"deleted"]),
        Frame::BulkString(None)
    );
    tokio::fs::remove_file(path)
        .await
        .expect("remove isolated AOF");
}
