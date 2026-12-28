use bytes::{Bytes, BytesMut};
use rudis::{
    cmd::Dispatcher,
    persistence::{replay_with_diagnostics, AofWriter, AppendFsync},
    protocol::{Frame, Parser},
    server,
    storage::{DataValue, ShardedDb},
    CommandExecutor,
};
use std::{
    net::{SocketAddr, TcpListener as StdTcpListener},
    sync::{
        atomic::{AtomicU64, Ordering},
        Arc,
    },
    time::{Duration, Instant},
};
use tokio::{
    fs,
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpStream,
    sync::{oneshot, watch},
    time::{sleep, timeout},
};

const AOF_QUEUE_CAPACITY: usize = 65_536;
static TEST_SEQUENCE: AtomicU64 = AtomicU64::new(0);

fn temporary_path(label: &str) -> std::path::PathBuf {
    let sequence = TEST_SEQUENCE.fetch_add(1, Ordering::Relaxed);
    std::env::temp_dir().join(format!(
        "rudis-r4-stability-{label}-{}-{sequence}.resp",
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
            .map(|arg| Frame::BulkString(Some(arg)))
            .collect(),
    ))
}

fn assert_success(response: Frame) {
    assert!(
        !matches!(response, Frame::Error(_)),
        "command failed: {response:?}"
    );
}

fn percentile(samples: &mut [u64], ratio: f64) -> u64 {
    samples.sort_unstable();
    let index = (((samples.len() - 1) as f64) * ratio).round() as usize;
    samples[index]
}

fn summarize(samples: &[u64]) -> (u64, u64, u64) {
    let mut sorted = samples.to_vec();
    (
        percentile(&mut sorted, 0.50),
        percentile(&mut sorted, 0.95),
        percentile(&mut sorted, 0.99),
    )
}

fn reserve_loopback_address() -> SocketAddr {
    let listener = StdTcpListener::bind("127.0.0.1:0").expect("reserve loopback port");
    listener.local_addr().expect("read reserved address")
}

async fn connect_when_ready(addr: SocketAddr) -> TcpStream {
    loop {
        match TcpStream::connect(addr).await {
            Ok(stream) => return stream,
            Err(_) => sleep(Duration::from_millis(5)).await,
        }
    }
}

async fn read_frame(stream: &mut TcpStream, buffered: &mut BytesMut) -> Frame {
    loop {
        if let Some(frame) = Parser::parse(buffered).expect("valid response frame") {
            return frame;
        }
        let read = timeout(Duration::from_secs(3), stream.read_buf(buffered))
            .await
            .expect("server should respond")
            .expect("read response");
        assert_ne!(read, 0, "server closed before sending a response");
    }
}

async fn stop_server(
    shutdown_tx: watch::Sender<bool>,
    server_task: tokio::task::JoinHandle<Result<(), std::io::Error>>,
) {
    shutdown_tx.send(true).expect("send server shutdown");
    timeout(Duration::from_secs(5), server_task)
        .await
        .expect("server should stop")
        .expect("server task should join")
        .expect("server should stop cleanly");
}

#[tokio::test]
async fn r4_connection_churn_and_blocking_read_report_stability() {
    let addr = reserve_loopback_address();
    let database = Arc::new(ShardedDb::new(64).expect("create database"));
    let executor = Arc::new(Dispatcher::new(database));
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let server_task = tokio::spawn(server::run(addr, executor, shutdown_rx));

    let mut churn_latencies = Vec::with_capacity(128);
    for index in 0..128 {
        let started = Instant::now();
        let mut stream = timeout(Duration::from_secs(3), connect_when_ready(addr))
            .await
            .expect("connection churn should connect");
        let mut request = BytesMut::new();
        command(&[b"PING"]).encode(&mut request);
        stream.write_all(&request).await.expect("write churn PING");
        let mut response = BytesMut::new();
        assert_eq!(
            read_frame(&mut stream, &mut response).await,
            Frame::SimpleString(Bytes::from_static(b"PONG"))
        );
        churn_latencies.push(u64::try_from(started.elapsed().as_micros()).unwrap_or(u64::MAX));
        drop(stream);
        if index % 32 == 0 {
            tokio::task::yield_now().await;
        }
    }

    let mut blocking_latencies = Vec::with_capacity(32);
    for _ in 0..32 {
        let mut stream = timeout(Duration::from_secs(3), connect_when_ready(addr))
            .await
            .expect("blocking read should connect");
        let mut request = BytesMut::new();
        command(&[b"XREAD", b"BLOCK", b"5", b"STREAMS", b"r4:blocking", b"0-0"])
            .encode(&mut request);
        let started = Instant::now();
        stream
            .write_all(&request)
            .await
            .expect("write blocking XREAD");
        let mut response = BytesMut::new();
        assert_eq!(
            read_frame(&mut stream, &mut response).await,
            Frame::Array(None)
        );
        blocking_latencies.push(u64::try_from(started.elapsed().as_micros()).unwrap_or(u64::MAX));
    }

    let (churn_p50, churn_p95, churn_p99) = summarize(&churn_latencies);
    let (blocking_p50, blocking_p95, blocking_p99) = summarize(&blocking_latencies);
    println!(
        "R4_CONNECTION_CHURN connections={} p50_us={} p95_us={} p99_us={}",
        churn_latencies.len(),
        churn_p50,
        churn_p95,
        churn_p99
    );
    println!(
        "R4_BLOCKING_READ samples={} p50_us={} p95_us={} p99_us={}",
        blocking_latencies.len(),
        blocking_p50,
        blocking_p95,
        blocking_p99
    );

    stop_server(shutdown_tx, server_task).await;
}

#[tokio::test]
async fn r4_everysec_flushes_and_replays_all_writes() {
    const WRITE_COUNT: usize = 2_000;
    let path = temporary_path("everysec");
    let database = Arc::new(ShardedDb::new(64).expect("create database"));
    let (writer, writer_task) =
        AofWriter::start(&path, AppendFsync::EverySecond, AOF_QUEUE_CAPACITY)
            .await
            .expect("start everysec writer");
    let dispatcher = Dispatcher::with_aof(Arc::clone(&database), writer.clone());
    let write_started = Instant::now();
    for index in 0..WRITE_COUNT {
        assert_success(
            dispatcher
                .execute(owned_command([
                    Bytes::from_static(b"SET"),
                    Bytes::from(format!("r4:everysec:{index:04}")),
                    Bytes::from(format!("value-{index}")),
                ]))
                .await,
        );
    }
    let write_elapsed_ms = u64::try_from(write_started.elapsed().as_millis()).unwrap_or(u64::MAX);

    sleep(Duration::from_millis(1_100)).await;
    drop(dispatcher);
    drop(writer);
    let flush_started = Instant::now();
    writer_task
        .await
        .expect("join everysec writer")
        .expect("everysec writer should flush");
    let flush_elapsed_ms = u64::try_from(flush_started.elapsed().as_millis()).unwrap_or(u64::MAX);

    let restored_database = Arc::new(ShardedDb::new(64).expect("create replay database"));
    let restored_dispatcher = Dispatcher::new(Arc::clone(&restored_database));
    let diagnostics =
        replay_with_diagnostics(&path, |frame| restored_dispatcher.execute_sync(frame))
            .await
            .expect("replay everysec AOF");
    assert_eq!(diagnostics.frame_count, WRITE_COUNT);
    assert_eq!(diagnostics.repaired_tail_bytes, 0);
    assert_eq!(
        restored_dispatcher.execute_sync(command(&[b"GET", b"r4:everysec:1999"])),
        Frame::BulkString(Some(Bytes::from_static(b"value-1999")))
    );
    println!(
        "R4_AOF_EVERYSEC writes={} write_elapsed_ms={} shutdown_flush_elapsed_ms={} replay_frames={} replay_elapsed_ms={}",
        WRITE_COUNT,
        write_elapsed_ms,
        flush_elapsed_ms,
        diagnostics.frame_count,
        diagnostics.elapsed_ms,
    );

    fs::remove_file(path).await.expect("remove everysec AOF");
}

#[tokio::test]
async fn r4_rewrite_concurrency_preserves_writes_and_recovery() {
    const SEEDED_KEYS: usize = 8_000;
    const CONCURRENT_WRITES: usize = 1_000;
    let path = temporary_path("rewrite-concurrency");
    let database = Arc::new(ShardedDb::new(64).expect("create database"));
    for index in 0..SEEDED_KEYS {
        database
            .set_value_with_ttl(
                Bytes::from(format!("r4:seed:{index:05}")),
                DataValue::String(Bytes::from_static(b"seed-value")),
                None,
            )
            .expect("seed rewrite key");
    }
    let (writer, writer_task) = AofWriter::start(&path, AppendFsync::No, AOF_QUEUE_CAPACITY)
        .await
        .expect("start rewrite writer");
    let dispatcher = Arc::new(Dispatcher::with_aof(Arc::clone(&database), writer.clone()));
    let writer_dispatcher = Arc::clone(&dispatcher);
    let (start_tx, start_rx) = oneshot::channel();
    let concurrent_task = tokio::spawn(async move {
        start_rx
            .await
            .expect("rewrite should start before concurrent writes");
        let mut errors = 0_usize;
        let mut overlap = false;
        for index in 0..CONCURRENT_WRITES {
            if writer_dispatcher.aof_rewrite_status().rewriting {
                overlap = true;
            }
            let response = writer_dispatcher
                .execute(owned_command([
                    Bytes::from_static(b"SET"),
                    Bytes::from(format!("r4:concurrent:{index:04}")),
                    Bytes::from(format!("value-{index}")),
                ]))
                .await;
            if matches!(response, Frame::Error(_)) {
                errors += 1;
            }
        }
        (errors, overlap)
    });

    let rewrite_started = Instant::now();
    let response = dispatcher.execute(command(&[b"BGREWRITEAOF"])).await;
    assert!(
        matches!(response, Frame::SimpleString(_)),
        "rewrite should start: {response:?}"
    );
    assert!(dispatcher.aof_rewrite_status().rewriting);
    start_tx.send(()).expect("release concurrent writer");
    let (errors, overlap) = concurrent_task.await.expect("join concurrent writer");
    timeout(Duration::from_secs(30), async {
        while dispatcher.aof_rewrite_status().rewriting {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("rewrite should finish");
    let rewrite_elapsed_ms =
        u64::try_from(rewrite_started.elapsed().as_millis()).unwrap_or(u64::MAX);
    assert_eq!(errors, 0, "concurrent writes must not fail");
    assert!(
        overlap,
        "concurrent writer should observe an active rewrite"
    );

    drop(dispatcher);
    drop(writer);
    writer_task
        .await
        .expect("join rewrite writer")
        .expect("rewrite writer should finish");

    let restored_database = Arc::new(ShardedDb::new(64).expect("create restored database"));
    let restored_dispatcher = Dispatcher::new(Arc::clone(&restored_database));
    let diagnostics =
        replay_with_diagnostics(&path, |frame| restored_dispatcher.execute_sync(frame))
            .await
            .expect("replay rewritten AOF");
    let mut recovered = 0_usize;
    for index in [0, 127, 511, 999] {
        let response = restored_dispatcher.execute_sync(owned_command([
            Bytes::from_static(b"GET"),
            Bytes::from(format!("r4:concurrent:{index:04}")),
        ]));
        if response == Frame::BulkString(Some(Bytes::from(format!("value-{index}")))) {
            recovered += 1;
        }
    }
    assert_eq!(
        recovered, 4,
        "sampled concurrent writes must survive rewrite"
    );
    assert_eq!(diagnostics.repaired_tail_bytes, 0);
    println!(
        "R4_REWRITE_CONCURRENCY seeded_keys={} concurrent_writes={} overlap={} errors={} rewrite_elapsed_ms={} replay_frames={} recovered_samples={} replay_elapsed_ms={}",
        SEEDED_KEYS,
        CONCURRENT_WRITES,
        overlap,
        errors,
        rewrite_elapsed_ms,
        diagnostics.frame_count,
        recovered,
        diagnostics.elapsed_ms,
    );

    fs::remove_file(path).await.expect("remove rewrite AOF");
}
