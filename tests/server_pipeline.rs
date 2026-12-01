use bytes::{Bytes, BytesMut};
use rudis::{
    cmd::Dispatcher,
    protocol::{Frame, Parser},
    server,
    storage::ShardedDb,
};
use std::net::{SocketAddr, TcpListener as StdTcpListener};
use std::sync::Arc;
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::sync::watch;
use tokio::time::timeout;

#[tokio::test]
async fn server_processes_pipeline_and_keeps_connection_after_command_error() {
    let addr = reserve_loopback_address();
    let db = Arc::new(ShardedDb::new(64).expect("valid shard count"));
    let executor = Arc::new(Dispatcher::new(db));
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let server_task = tokio::spawn(server::run(addr, executor, shutdown_rx));
    let mut stream = timeout(Duration::from_secs(3), connect_when_ready(addr))
        .await
        .expect("server should accept a connection");
    let mut input = BytesMut::new();
    encode_command(&mut input, &[b"PING"]);
    encode_command(&mut input, &[b"UNKNOWN"]);
    encode_command(&mut input, &[b"PING"]);
    stream.write_all(&input).await.expect("write pipeline");

    let mut output = BytesMut::new();
    let mut responses = Vec::new();
    while responses.len() < 3 {
        if let Some(response) = Parser::parse(&mut output).expect("valid response frame") {
            responses.push(response);
            continue;
        }

        let read = timeout(Duration::from_secs(3), stream.read_buf(&mut output))
            .await
            .expect("server should respond to pipeline")
            .expect("read response");
        assert_ne!(read, 0, "server closed before sending all responses");
    }

    assert_simple(&responses[0], b"PONG");
    assert!(matches!(&responses[1], Frame::Error(_)));
    assert_simple(&responses[2], b"PONG");

    drop(stream);
    shutdown_tx.send(true).expect("send graceful shutdown");
    timeout(Duration::from_secs(3), server_task)
        .await
        .expect("server should drain connections")
        .expect("server task should join")
        .expect("server should stop cleanly");
}

async fn connect_when_ready(addr: SocketAddr) -> TcpStream {
    loop {
        match TcpStream::connect(addr).await {
            Ok(stream) => return stream,
            Err(_) => tokio::time::sleep(Duration::from_millis(10)).await,
        }
    }
}

fn reserve_loopback_address() -> SocketAddr {
    let listener = StdTcpListener::bind("127.0.0.1:0").expect("reserve loopback port");
    listener.local_addr().expect("read reserved address")
}

fn encode_command(output: &mut BytesMut, args: &[&[u8]]) {
    Frame::Array(Some(
        args.iter()
            .map(|arg| Frame::BulkString(Some(Bytes::copy_from_slice(arg))))
            .collect(),
    ))
    .encode(output);
}

fn assert_simple(frame: &Frame, expected: &[u8]) {
    match frame {
        Frame::SimpleString(value) => assert_eq!(value.as_ref(), expected),
        other => panic!("expected simple string, got {other:?}"),
    }
}
