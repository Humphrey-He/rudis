use std::{future::Future, net::SocketAddr, pin::Pin};

#[cfg(feature = "admin-ui")]
pub mod admin;
pub mod cmd;
pub mod context;
pub mod events;
pub mod metrics;
pub mod namespace;
pub mod persistence;
pub mod protocol;
pub mod replication;
pub mod server;
pub mod storage;

pub use namespace::{
    classify_key, classify_key_with_limits, is_system_key, parse_namespace,
    parse_namespace_with_limits, KeyScope, NamespaceError, ResourceLimits, ValidatedKey,
};
pub use protocol::Frame;

/// Immutable metadata embedded by `build.rs`; no runtime Git or clock access.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[cfg_attr(feature = "admin-ui", derive(serde::Serialize))]
pub struct BuildInfo {
    pub version: &'static str,
    pub git_sha: &'static str,
    pub git_sha_full: &'static str,
    pub dirty: bool,
    pub build_time: &'static str,
    pub profile: &'static str,
    pub target: &'static str,
}

pub const BUILD_INFO: BuildInfo = BuildInfo {
    version: env!("CARGO_PKG_VERSION"),
    git_sha: env!("RUDIS_GIT_SHA"),
    git_sha_full: env!("RUDIS_GIT_SHA_FULL"),
    dirty: env!("RUDIS_GIT_DIRTY").as_bytes()[0] == b't',
    build_time: env!("RUDIS_BUILD_TIMESTAMP"),
    profile: env!("RUDIS_BUILD_PROFILE"),
    target: env!("RUDIS_BUILD_TARGET"),
};

pub const BUILD_VERSION: &str = concat!(
    env!("CARGO_PKG_VERSION"),
    " (git=",
    env!("RUDIS_GIT_SHA"),
    ", dirty=",
    env!("RUDIS_GIT_DIRTY"),
    ")\nbuild_time=",
    env!("RUDIS_BUILD_TIMESTAMP"),
    " profile=",
    env!("RUDIS_BUILD_PROFILE"),
    " target=",
    env!("RUDIS_BUILD_TARGET"),
);

/// Static INFO payload: command execution can borrow it without allocation.
pub const INFO_SERVER: &str = concat!(
    "# Server\r\nrudis_version:",
    env!("CARGO_PKG_VERSION"),
    "\r\nrudis_git_sha:",
    env!("RUDIS_GIT_SHA"),
    "\r\nrudis_git_dirty:",
    env!("RUDIS_GIT_DIRTY"),
    "\r\nrudis_build_time:",
    env!("RUDIS_BUILD_TIMESTAMP"),
    "\r\nrudis_build_profile:",
    env!("RUDIS_BUILD_PROFILE"),
    "\r\nrudis_build_target:",
    env!("RUDIS_BUILD_TARGET"),
    "\r\n",
);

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
