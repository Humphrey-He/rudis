use crate::{metrics::MetricsRegistry, protocol::Parser, CommandExecutor};
use bytes::BytesMut;
use std::{io, net::SocketAddr, sync::Arc};
use tokio::{
    io::{AsyncReadExt, AsyncWrite, AsyncWriteExt},
    net::{TcpListener, TcpStream},
    sync::watch,
    task::JoinSet,
};

const READ_BUFFER_CAPACITY: usize = 16 * 1024;
const WRITE_BUFFER_CAPACITY: usize = 16 * 1024;
const MAX_RETAINED_BUFFER_CAPACITY: usize = 64 * 1024;

pub async fn run(
    addr: SocketAddr,
    executor: Arc<dyn CommandExecutor>,
    shutdown: watch::Receiver<bool>,
) -> io::Result<()> {
    let listener = TcpListener::bind(addr).await?;
    serve(listener, executor, shutdown).await
}

pub async fn run_with_metrics(
    addr: SocketAddr,
    executor: Arc<dyn CommandExecutor>,
    shutdown: watch::Receiver<bool>,
    metrics: Arc<MetricsRegistry>,
) -> io::Result<()> {
    let listener = TcpListener::bind(addr).await?;
    serve_with_metrics(listener, executor, shutdown, Some(metrics)).await
}

async fn serve(
    listener: TcpListener,
    executor: Arc<dyn CommandExecutor>,
    shutdown: watch::Receiver<bool>,
) -> io::Result<()> {
    serve_with_metrics(listener, executor, shutdown, None).await
}

async fn serve_with_metrics(
    listener: TcpListener,
    executor: Arc<dyn CommandExecutor>,
    mut shutdown: watch::Receiver<bool>,
    metrics: Option<Arc<MetricsRegistry>>,
) -> io::Result<()> {
    let mut connections = JoinSet::new();
    let mut is_shutting_down = *shutdown.borrow_and_update();

    while !is_shutting_down || !connections.is_empty() {
        tokio::select! {
            changed = shutdown.changed(), if !is_shutting_down => {
                if changed.is_err() || *shutdown.borrow_and_update() {
                    is_shutting_down = true;
                }
            }
            accepted = listener.accept(), if !is_shutting_down => {
                let (stream, _) = accepted?;
                connections.spawn(handle_connection(
                    stream,
                    Arc::clone(&executor),
                    shutdown.clone(),
                    metrics.clone(),
                ));
            }
            completed = connections.join_next(), if !connections.is_empty() => {
                match completed {
                    Some(Ok(Ok(()))) | None => {}
                    Some(Ok(Err(error))) => {
                        tracing::debug!(%error, "connection handler closed with an error");
                    }
                    Some(Err(error)) if error.is_panic() => {
                        return Err(io::Error::other(error.to_string()));
                    }
                    Some(Err(_)) => {}
                }
            }
        }
    }

    Ok(())
}

async fn handle_connection(
    mut stream: TcpStream,
    executor: Arc<dyn CommandExecutor>,
    mut shutdown: watch::Receiver<bool>,
    metrics: Option<Arc<MetricsRegistry>>,
) -> io::Result<()> {
    let _connection = metrics.map(ActiveConnectionGuard::new);
    stream.set_nodelay(true)?;
    let client_addr = stream.peer_addr()?;
    let mut input = BytesMut::with_capacity(READ_BUFFER_CAPACITY);
    let mut output = BytesMut::with_capacity(WRITE_BUFFER_CAPACITY);

    loop {
        if *shutdown.borrow_and_update() {
            return Ok(());
        }

        let read = tokio::select! {
            result = stream.read_buf(&mut input) => result?,
            changed = shutdown.changed() => {
                if changed.is_err() || *shutdown.borrow_and_update() {
                    return Ok(());
                }
                continue;
            }
        };
        if read == 0 {
            return Ok(());
        }

        loop {
            match Parser::parse(&mut input) {
                Ok(Some(request)) => {
                    executor
                        .execute_with_client_addr(request, Some(client_addr))
                        .await
                        .encode(&mut output);
                }
                Ok(None) => break,
                Err(error) => {
                    return Err(io::Error::new(io::ErrorKind::InvalidData, error));
                }
            }
        }

        reset_oversized_empty_buffer(&mut input, READ_BUFFER_CAPACITY);

        if !output.is_empty() {
            if !write_response(&mut stream, &output, &mut shutdown).await? {
                return Ok(());
            }
            output.clear();
            reset_oversized_empty_buffer(&mut output, WRITE_BUFFER_CAPACITY);
        }
    }
}

fn reset_oversized_empty_buffer(buffer: &mut BytesMut, target_capacity: usize) {
    if buffer.is_empty() && buffer.capacity() > MAX_RETAINED_BUFFER_CAPACITY {
        *buffer = BytesMut::with_capacity(target_capacity);
    }
}

struct ActiveConnectionGuard(Arc<MetricsRegistry>);

impl ActiveConnectionGuard {
    fn new(metrics: Arc<MetricsRegistry>) -> Self {
        metrics.connection_opened();
        Self(metrics)
    }
}

impl Drop for ActiveConnectionGuard {
    fn drop(&mut self) {
        self.0.connection_closed();
    }
}

async fn write_response<W>(
    writer: &mut W,
    mut remaining: &[u8],
    shutdown: &mut watch::Receiver<bool>,
) -> io::Result<bool>
where
    W: AsyncWrite + Unpin,
{
    while !remaining.is_empty() {
        let written = tokio::select! {
            result = writer.write(remaining) => result?,
            changed = shutdown.changed() => {
                if changed.is_err() || *shutdown.borrow_and_update() {
                    return Ok(false);
                }
                continue;
            }
        };

        if written == 0 {
            return Err(io::Error::new(
                io::ErrorKind::WriteZero,
                "failed to write the response",
            ));
        }
        remaining = &remaining[written..];
    }

    Ok(true)
}

#[cfg(test)]
mod tests {
    use super::{serve, write_response};
    use crate::{protocol::Frame, CommandExecution, CommandExecutor};
    use bytes::{Bytes, BytesMut};
    use std::{
        io,
        pin::Pin,
        sync::Mutex,
        task::{Context, Poll},
    };
    use std::{net::SocketAddr, sync::Arc, time::Duration};
    use tokio::{
        io::{AsyncReadExt, AsyncWrite, AsyncWriteExt},
        net::{TcpListener, TcpStream},
        sync::{oneshot, watch},
        time::timeout,
    };

    struct PendingWriter {
        first_poll: Option<oneshot::Sender<()>>,
    }

    impl AsyncWrite for PendingWriter {
        fn poll_write(
            self: Pin<&mut Self>,
            _context: &mut Context<'_>,
            _buffer: &[u8],
        ) -> Poll<io::Result<usize>> {
            if let Some(sender) = self.get_mut().first_poll.take() {
                let _ = sender.send(());
            }
            Poll::Pending
        }

        fn poll_flush(self: Pin<&mut Self>, _context: &mut Context<'_>) -> Poll<io::Result<()>> {
            Poll::Ready(Ok(()))
        }

        fn poll_shutdown(self: Pin<&mut Self>, _context: &mut Context<'_>) -> Poll<io::Result<()>> {
            Poll::Ready(Ok(()))
        }
    }

    struct ErrorThenOk;

    impl CommandExecutor for ErrorThenOk {
        fn execute(&self, request: Frame) -> CommandExecution<'_> {
            match request {
                Frame::BulkString(Some(value)) if value.as_ref() == b"bad" => {
                    CommandExecution::ready(Frame::Error(Bytes::from_static(b"ERR command failed")))
                }
                Frame::BulkString(Some(value)) if value.as_ref() == b"slow" => {
                    CommandExecution::pending(async {
                        tokio::time::sleep(Duration::from_millis(10)).await;
                        Frame::SimpleString(Bytes::from_static(b"SLOW"))
                    })
                }
                _ => CommandExecution::ready(Frame::SimpleString(Bytes::from_static(b"OK"))),
            }
        }
    }

    struct AddressCaptureExecutor {
        client_addrs: Arc<Mutex<Vec<Option<SocketAddr>>>>,
    }

    impl CommandExecutor for AddressCaptureExecutor {
        fn execute(&self, _request: Frame) -> CommandExecution<'_> {
            CommandExecution::ready(Frame::SimpleString(Bytes::from_static(b"OK")))
        }

        fn execute_with_client_addr(
            &self,
            request: Frame,
            client_addr: Option<SocketAddr>,
        ) -> CommandExecution<'_> {
            self.client_addrs.lock().unwrap().push(client_addr);
            self.execute(request)
        }
    }

    async fn start_server() -> (
        SocketAddr,
        watch::Sender<bool>,
        tokio::task::JoinHandle<std::io::Result<()>>,
    ) {
        start_server_with_executor(Arc::new(ErrorThenOk)).await
    }

    async fn start_server_with_executor(
        executor: Arc<dyn CommandExecutor>,
    ) -> (
        SocketAddr,
        watch::Sender<bool>,
        tokio::task::JoinHandle<std::io::Result<()>>,
    ) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let (shutdown_tx, shutdown_rx) = watch::channel(false);
        let task = tokio::spawn(serve(listener, executor, shutdown_rx));
        (addr, shutdown_tx, task)
    }

    #[tokio::test]
    async fn connection_peer_address_is_passed_to_the_executor() {
        let client_addrs = Arc::new(Mutex::new(Vec::new()));
        let executor = Arc::new(AddressCaptureExecutor {
            client_addrs: Arc::clone(&client_addrs),
        });
        let (addr, shutdown_tx, server_task) = start_server_with_executor(executor).await;
        let mut client = TcpStream::connect(addr).await.unwrap();
        let expected_client_addr = client.local_addr().unwrap();

        let mut request = BytesMut::new();
        Frame::BulkString(Some(Bytes::from_static(b"PING"))).encode(&mut request);
        client.write_all(&request).await.unwrap();

        let mut response = [0; 5];
        timeout(Duration::from_secs(1), client.read_exact(&mut response))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(&response, b"+OK\r\n");
        assert_eq!(
            *client_addrs.lock().unwrap(),
            vec![Some(expected_client_addr)]
        );

        shutdown_tx.send(true).unwrap();
        timeout(Duration::from_secs(1), server_task)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
    }

    #[tokio::test]
    async fn pipeline_responses_preserve_order_and_command_errors_keep_connection_open() {
        let (addr, shutdown_tx, server_task) = start_server().await;
        let mut client = TcpStream::connect(addr).await.unwrap();

        let mut requests = BytesMut::new();
        Frame::BulkString(Some(Bytes::from_static(b"bad"))).encode(&mut requests);
        Frame::BulkString(Some(Bytes::from_static(b"slow"))).encode(&mut requests);
        Frame::BulkString(Some(Bytes::from_static(b"good"))).encode(&mut requests);
        client.write_all(&requests).await.unwrap();

        let mut expected = BytesMut::new();
        Frame::Error(Bytes::from_static(b"ERR command failed")).encode(&mut expected);
        Frame::SimpleString(Bytes::from_static(b"SLOW")).encode(&mut expected);
        Frame::SimpleString(Bytes::from_static(b"OK")).encode(&mut expected);
        let mut received = vec![0; expected.len()];
        timeout(Duration::from_secs(1), client.read_exact(&mut received))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(received, expected.as_ref());

        shutdown_tx.send(true).unwrap();
        timeout(Duration::from_secs(1), server_task)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
    }

    #[tokio::test]
    async fn shutdown_closes_idle_connections_and_drains_handlers() {
        let (addr, shutdown_tx, server_task) = start_server().await;
        let mut client = TcpStream::connect(addr).await.unwrap();
        shutdown_tx.send(true).unwrap();

        let mut byte = [0_u8; 1];
        match timeout(Duration::from_secs(1), client.read(&mut byte))
            .await
            .unwrap()
        {
            Ok(0) => {}
            Err(error) if error.kind() == io::ErrorKind::ConnectionReset => {}
            result => panic!("expected the server to close the connection, got {result:?}"),
        }
        timeout(Duration::from_secs(1), server_task)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
    }

    #[tokio::test]
    async fn shutdown_interrupts_a_pending_response_write() {
        let (first_poll_tx, first_poll_rx) = oneshot::channel();
        let mut writer = PendingWriter {
            first_poll: Some(first_poll_tx),
        };
        let (shutdown_tx, mut shutdown_rx) = watch::channel(false);
        let write_task = tokio::spawn(async move {
            write_response(
                &mut writer,
                b"a response that cannot be written",
                &mut shutdown_rx,
            )
            .await
        });

        timeout(Duration::from_secs(1), first_poll_rx)
            .await
            .unwrap()
            .unwrap();
        shutdown_tx.send(true).unwrap();

        assert!(!timeout(Duration::from_secs(1), write_task)
            .await
            .unwrap()
            .unwrap()
            .unwrap());
    }

    #[test]
    fn oversized_empty_buffers_release_their_peak_capacity() {
        let mut input = BytesMut::with_capacity(128 * 1024);
        super::reset_oversized_empty_buffer(&mut input, 16 * 1024);

        assert!(input.capacity() <= super::MAX_RETAINED_BUFFER_CAPACITY);
        assert!(input.is_empty());
    }

    #[test]
    fn nonempty_buffers_keep_their_contents_when_capacity_is_large() {
        let mut input = BytesMut::with_capacity(128 * 1024);
        input.extend_from_slice(b"partial frame");
        super::reset_oversized_empty_buffer(&mut input, 16 * 1024);

        assert_eq!(input.as_ref(), b"partial frame");
        assert!(input.capacity() > super::MAX_RETAINED_BUFFER_CAPACITY);
    }
}
