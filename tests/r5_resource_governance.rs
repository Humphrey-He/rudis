use bytes::{Bytes, BytesMut};
use rudis::{
    cmd::Dispatcher,
    events::EventBuffer,
    metrics::MetricsRegistry,
    protocol::{Frame, Parser},
    server::{self, ServerLimits},
    storage::ShardedDb,
};
use std::{
    net::{SocketAddr, TcpListener as StdTcpListener},
    sync::Arc,
    time::Duration,
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpStream,
    sync::watch,
    time::{sleep, timeout},
};

#[test]
fn r5_bounded_event_buffer_drops_oldest_and_reports_bounds() {
    let buffer = EventBuffer::new(2).expect("positive capacity should construct");
    buffer.push("first");
    buffer.push("second");
    buffer.push("third");

    let stats = buffer.stats();
    assert_eq!(stats.capacity, 2);
    assert_eq!(stats.len, 2);
    assert_eq!(stats.pushed, 3);
    assert_eq!(stats.dropped, 1);
    assert_eq!(buffer.drain(2), vec!["second", "third"]);
    assert!(EventBuffer::<u8>::new(0).is_none());
    let metrics = MetricsRegistry::new(1);
    for _ in 0..1_025 {
        metrics.record_event(b"r5-event");
    }
    let metric_stats = metrics.event_buffer_stats();
    assert_eq!(metric_stats.capacity, 1_024);
    assert_eq!(metric_stats.len, 1_024);
    assert_eq!(metric_stats.pushed, 1_025);
    assert_eq!(metric_stats.dropped, 1);
    println!(
        "R5_EVENT_BUFFER capacity={} len={} pushed={} dropped={} metrics_pushed={} metrics_dropped={}",
        stats.capacity,
        stats.len,
        stats.pushed,
        stats.dropped,
        metric_stats.pushed,
        metric_stats.dropped
    );
}

#[test]
fn r5_namespace_resource_table_is_bounded_and_updates_in_place() {
    let metrics = MetricsRegistry::new(4);
    assert!(metrics.record_namespace_resource(b"tenant-a", 3, 128));
    assert!(metrics.record_namespace_resource(b"tenant-a", 5, 256));
    let snapshots = metrics.namespace_snapshots();
    assert_eq!(snapshots.len(), 1);
    assert_eq!(snapshots[0].namespace, "tenant-a");
    assert_eq!(snapshots[0].keys, 5);
    assert_eq!(snapshots[0].memory_bytes, 256);
    assert!(!metrics.record_namespace_resource(&vec![b'x'; 65], 1, 1));
    println!(
        "R5_NAMESPACE_RESOURCE namespaces={} keys={} memory_bytes={}",
        snapshots.len(),
        snapshots[0].keys,
        snapshots[0].memory_bytes
    );
}

#[tokio::test]
async fn r5_connection_limit_rejects_without_leaking_active_connections() {
    let addr = reserve_loopback_address();
    let metrics = Arc::new(MetricsRegistry::new(4));
    let executor = Arc::new(Dispatcher::with_metrics(
        Arc::new(ShardedDb::new(4).expect("valid shard count")),
        Arc::clone(&metrics),
    ));
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let server_task = tokio::spawn(server::run_with_metrics_and_limits(
        addr,
        executor,
        shutdown_rx,
        Arc::clone(&metrics),
        ServerLimits {
            max_connections: 1,
            max_concurrent_tasks: 4,
        },
    ));

    let first = connect_when_ready(addr).await;
    wait_for(|| metrics.active_connections() == 1).await;
    let mut rejected = connect_when_ready(addr).await;
    let mut response = [0_u8; 128];
    let read = timeout(Duration::from_secs(3), rejected.read(&mut response))
        .await
        .expect("connection rejection should respond")
        .expect("read rejection response");
    assert_eq!(&response[..read], b"-ERR max connections reached\r\n");
    wait_for(|| metrics.connection_rejections() == 1).await;
    drop(rejected);
    drop(first);
    wait_for(|| metrics.active_connections() == 0).await;
    assert_eq!(metrics.connection_rejections(), 1);
    println!(
        "R5_CONNECTION_LIMIT active_connections={} rejected={}",
        metrics.active_connections(),
        metrics.connection_rejections()
    );

    shutdown_tx.send(true).expect("send shutdown");
    timeout(Duration::from_secs(3), server_task)
        .await
        .expect("server should stop")
        .expect("server task should join")
        .expect("server should stop cleanly");
}

#[tokio::test]
async fn r5_task_limit_rejects_concurrent_command_and_releases_permit() {
    let addr = reserve_loopback_address();
    let metrics = Arc::new(MetricsRegistry::new(4));
    let executor = Arc::new(Dispatcher::with_metrics(
        Arc::new(ShardedDb::new(4).expect("valid shard count")),
        Arc::clone(&metrics),
    ));
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let server_task = tokio::spawn(server::run_with_metrics_and_limits(
        addr,
        executor,
        shutdown_rx,
        Arc::clone(&metrics),
        ServerLimits {
            max_connections: 4,
            max_concurrent_tasks: 1,
        },
    ));

    let mut blocking = connect_when_ready(addr).await;
    let mut request = BytesMut::new();
    encode_command(
        &mut request,
        &[b"XREAD", b"BLOCK", b"0", b"STREAMS", b"r5:events", b"$"],
    );
    blocking
        .write_all(&request)
        .await
        .expect("write blocking read");
    wait_for(|| metrics.active_tasks() == 1).await;

    let mut rejected = connect_when_ready(addr).await;
    let mut ping = BytesMut::new();
    encode_command(&mut ping, &[b"PING"]);
    rejected
        .write_all(&ping)
        .await
        .expect("write task-limited ping");
    let frame = read_response(&mut rejected).await;
    assert_eq!(
        frame,
        Frame::Error(Bytes::from_static(b"ERR concurrent task limit reached"))
    );
    wait_for(|| metrics.task_rejections() == 1).await;
    drop(rejected);
    drop(blocking);
    wait_for(|| metrics.active_tasks() == 0).await;
    assert_eq!(metrics.max_active_tasks(), 1);
    println!(
        "R5_TASK_LIMIT active_tasks={} max_active_tasks={} rejected={}",
        metrics.active_tasks(),
        metrics.max_active_tasks(),
        metrics.task_rejections()
    );

    shutdown_tx.send(true).expect("send shutdown");
    timeout(Duration::from_secs(3), server_task)
        .await
        .expect("server should stop")
        .expect("server task should join")
        .expect("server should stop cleanly");
}

async fn connect_when_ready(addr: SocketAddr) -> TcpStream {
    loop {
        match TcpStream::connect(addr).await {
            Ok(stream) => return stream,
            Err(_) => sleep(Duration::from_millis(10)).await,
        }
    }
}

async fn read_response(stream: &mut TcpStream) -> Frame {
    let mut buffer = BytesMut::new();
    loop {
        if let Some(frame) = Parser::parse(&mut buffer).expect("valid response frame") {
            return frame;
        }
        let read = timeout(Duration::from_secs(3), stream.read_buf(&mut buffer))
            .await
            .expect("server should respond")
            .expect("read response");
        assert_ne!(read, 0, "server closed before sending response");
    }
}

fn encode_command(output: &mut BytesMut, args: &[&[u8]]) {
    Frame::Array(Some(
        args.iter()
            .map(|arg| Frame::BulkString(Some(Bytes::copy_from_slice(arg))))
            .collect(),
    ))
    .encode(output);
}

async fn wait_for(condition: impl Fn() -> bool) {
    timeout(Duration::from_secs(3), async {
        while !condition() {
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("resource metric should reach expected state");
}

fn reserve_loopback_address() -> SocketAddr {
    let listener = StdTcpListener::bind("127.0.0.1:0").expect("reserve loopback port");
    listener.local_addr().expect("read reserved address")
}
