use std::{future::Future, net::SocketAddr, pin::Pin};

#[cfg(feature = "admin-ui")]
pub mod admin;
pub mod cmd;
pub mod metrics;
pub mod persistence;
pub mod protocol;
pub mod server;
pub mod storage;

pub use protocol::Frame;

/// The result of starting one command execution.
///
/// The ready variant keeps the common in-memory command path allocation-free.
/// Pending executions are awaited even if the peer disconnects, which keeps
/// mutations and their persistence acknowledgements consistent. A
/// disconnect-cancellable execution is reserved for waits whose cancellation
/// must release resources promptly, such as a blocking stream read.
pub enum CommandExecution<'a> {
    Ready(Option<Frame>),
    Pending(Pin<Box<dyn Future<Output = Frame> + Send + 'a>>),
    DisconnectCancellable(Pin<Box<dyn Future<Output = Frame> + Send + 'a>>),
}

impl<'a> CommandExecution<'a> {
    pub fn ready(response: Frame) -> Self {
        Self::Ready(Some(response))
    }

    pub fn pending(future: impl Future<Output = Frame> + Send + 'a) -> Self {
        Self::Pending(Box::pin(future))
    }

    pub fn disconnect_cancellable(future: impl Future<Output = Frame> + Send + 'a) -> Self {
        Self::DisconnectCancellable(Box::pin(future))
    }
}

impl Future for CommandExecution<'_> {
    type Output = Frame;

    fn poll(
        self: Pin<&mut Self>,
        context: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Self::Output> {
        match self.get_mut() {
            Self::Ready(response) => std::task::Poll::Ready(
                response
                    .take()
                    .expect("command execution polled after completion"),
            ),
            Self::Pending(future) | Self::DisconnectCancellable(future) => {
                future.as_mut().poll(context)
            }
        }
    }
}

/// Executes one decoded RESP request.
///
/// Command-level failures must be returned as `Frame::Error` so the
/// connection can continue processing subsequent pipelined requests. A ready
/// response is used for in-memory execution. A pending response allows
/// durability policies to complete before the server sends the response.
pub trait CommandExecutor: Send + Sync + 'static {
    fn execute(&self, request: Frame) -> CommandExecution<'_>;

    fn execute_with_client_addr(
        &self,
        request: Frame,
        _client_addr: Option<SocketAddr>,
    ) -> CommandExecution<'_> {
        self.execute(request)
    }
}
