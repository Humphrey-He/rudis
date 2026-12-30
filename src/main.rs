use std::{
    error::Error,
    net::{IpAddr, SocketAddr},
    path::PathBuf,
    sync::{
        atomic::{AtomicU8, Ordering},
        Arc,
    },
    time::{Duration, Instant},
};

use clap::{Parser, ValueEnum};
use rudis::{
    cmd::Dispatcher,
    metrics::MetricsRegistry,
    persistence::{self, AofWriter, AppendFsync},
    replication::{FailureDetector, FailureState, NodeId},
    server,
    server::ServerLimits,
    storage::ShardedDb,
};
use tokio::{net::TcpListener, sync::watch};

#[derive(Debug, Parser)]
#[command(
    name = "rudis",
    version = rudis::BUILD_VERSION,
    about = "A high-performance Redis-compatible server"
)]
struct Args {
    #[arg(long, default_value = "127.0.0.1")]
    host: IpAddr,

    #[arg(long, default_value_t = 6379)]
    port: u16,

    #[arg(long, default_value_t = 64, value_parser = parse_shard_count)]
    shards: usize,

    /// Approximate total storage memory limit in bytes.
    #[arg(long)]
    maxmemory: Option<usize>,

    /// Append-only file path. Omit to disable persistence.
    #[arg(long)]
    aof: Option<PathBuf>,

    #[arg(long, value_enum, default_value_t = FsyncArg::EverySecond)]
    appendfsync: FsyncArg,

    #[arg(long, default_value_t = 8192)]
    aof_queue_capacity: usize,

    /// Maximum number of client connections served concurrently.
    #[arg(long, default_value_t = 1024, value_parser = parse_positive_usize)]
    max_connections: usize,

    /// Maximum number of command tasks executing concurrently.
    #[arg(long, default_value_t = 1024, value_parser = parse_positive_usize)]
    max_concurrent_tasks: usize,

    /// Path to the persisted node identity file.
    #[arg(long, default_value = "data/node-identity")]
    node_identity: PathBuf,

    /// Optional 32-character hexadecimal cluster identity for a new node file.
    #[arg(long, value_parser = parse_node_id)]
    cluster_id: Option<NodeId>,

    /// Bind address for the dedicated peer heartbeat listener.
    #[arg(long)]
    heartbeat_listen: Option<SocketAddr>,

    /// Peer heartbeat target in the form <node-id>@<socket-addr>.
    #[arg(long, value_parser = parse_heartbeat_peer)]
    heartbeat_peer: Option<HeartbeatPeer>,

    /// Interval between outbound peer heartbeat probes in milliseconds.
    #[arg(long, default_value_t = 1000, value_parser = parse_positive_u64)]
    heartbeat_interval_ms: u64,

    /// HTTP address for the built-in administration panel.
    #[cfg(feature = "admin-ui")]
    #[arg(long, default_value = "127.0.0.1:18084")]
    admin_addr: SocketAddr,

    /// Disable the HTTP administration listener while keeping the UI compiled in.
    #[cfg(feature = "admin-ui")]
    #[arg(long, default_value_t = false)]
    disable_admin: bool,
}

#[derive(Clone, Copy, Debug, ValueEnum)]
enum FsyncArg {
    Always,
    #[value(name = "everysec")]
    EverySecond,
    No,
}

#[derive(Clone, Debug)]
struct HeartbeatPeer {
    node_id: NodeId,
    addr: SocketAddr,
}

impl From<FsyncArg> for AppendFsync {
    fn from(value: FsyncArg) -> Self {
        match value {
            FsyncArg::Always => Self::Always,
            FsyncArg::EverySecond => Self::EverySecond,
            FsyncArg::No => Self::No,
        }
    }
}

fn parse_shard_count(value: &str) -> Result<usize, String> {
    let count = value
        .parse::<usize>()
        .map_err(|_| "shard count must be a positive power of two".to_owned())?;

    if count.is_power_of_two() {
        Ok(count)
    } else {
        Err("shard count must be a positive power of two".to_owned())
    }
}

fn parse_positive_usize(value: &str) -> Result<usize, String> {
    let parsed = value
        .parse::<usize>()
        .map_err(|_| "value must be a positive integer".to_owned())?;
    if parsed == 0 {
        Err("value must be a positive integer".to_owned())
    } else {
        Ok(parsed)
    }
}

fn parse_positive_u64(value: &str) -> Result<u64, String> {
    let parsed = value
        .parse::<u64>()
        .map_err(|_| "value must be a positive integer".to_owned())?;
    if parsed == 0 {
        Err("value must be a positive integer".to_owned())
    } else {
        Ok(parsed)
    }
}

fn parse_node_id(value: &str) -> Result<NodeId, String> {
    if value.len() != 32 {
        return Err("node id must contain exactly 32 hexadecimal characters".to_owned());
    }
    let mut bytes = [0_u8; 16];
    for (index, pair) in value.as_bytes().as_chunks::<2>().0.iter().enumerate() {
        let high = parse_hex_digit(pair[0])?;
        let low = parse_hex_digit(pair[1])?;
        bytes[index] = (high << 4) | low;
    }
    Ok(NodeId::from_bytes(bytes))
}

fn parse_heartbeat_peer(value: &str) -> Result<HeartbeatPeer, String> {
    let (node_id, addr) = value
        .split_once('@')
        .ok_or_else(|| "heartbeat peer must use <node-id>@<socket-addr>".to_owned())?;
    let node_id = parse_node_id(node_id)?;
    let addr = addr
        .parse::<SocketAddr>()
        .map_err(|_| "heartbeat peer address must be a valid socket address".to_owned())?;
    Ok(HeartbeatPeer { node_id, addr })
}

fn parse_hex_digit(byte: u8) -> Result<u8, String> {
    match byte {
        b'0'..=b'9' => Ok(byte - b'0'),
        b'a'..=b'f' => Ok(byte - b'a' + 10),
        b'A'..=b'F' => Ok(byte - b'A' + 10),
        _ => Err("node id must contain only hexadecimal characters".to_owned()),
    }
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn Error>> {
    let args = Args::parse();
    let node_identity =
        persistence::load_or_create_node_identity(&args.node_identity, args.cluster_id).await?;
    tracing::info!(
        cluster_id = ?node_identity.cluster_id,
        node_id = ?node_identity.node_id,
        incarnation = node_identity.incarnation,
        "loaded Rudis node identity"
    );
    let addr = SocketAddr::new(args.host, args.port);
    let db = Arc::new(ShardedDb::with_maxmemory(args.shards, args.maxmemory)?);

    let (aof_handle, aof_task) = if let Some(path) = args.aof {
        let replay_dispatcher = Dispatcher::new(Arc::clone(&db));
        persistence::replay(&path, |request| replay_dispatcher.execute_sync(request)).await?;
        let (aof, task) =
            AofWriter::start(path, args.appendfsync.into(), args.aof_queue_capacity).await?;
        (Some(aof), Some(task))
    } else {
        (None, None)
    };

    let metrics = Arc::new(MetricsRegistry::new(args.shards));
    let server_limits = ServerLimits {
        max_connections: args.max_connections,
        max_concurrent_tasks: args.max_concurrent_tasks,
    };
    let aof_enabled = aof_handle.is_some();
    let dispatcher = Arc::new(match aof_handle {
        Some(aof) => Dispatcher::with_aof_and_metrics(Arc::clone(&db), aof, Arc::clone(&metrics)),
        None => Dispatcher::with_metrics(Arc::clone(&db), Arc::clone(&metrics)),
    });

    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let heartbeat_peer = args.heartbeat_peer.clone();
    let failure_state = Arc::new(AtomicU8::new(u8::from(heartbeat_peer.is_some())));
    let failure_state_scope = if heartbeat_peer.is_some() {
        "peer"
    } else {
        "local_runtime"
    };
    let heartbeat_interval = Duration::from_millis(args.heartbeat_interval_ms);
    let failure_task = if let Some(peer) = heartbeat_peer.clone() {
        let state = Arc::clone(&failure_state);
        let local = node_identity;
        let shutdown = shutdown_rx.clone();
        Some(tokio::spawn(async move {
            run_peer_heartbeat(
                local,
                peer,
                state,
                heartbeat_interval,
                shutdown,
            )
            .await
        }))
    } else {
        let state = Arc::clone(&failure_state);
        let local = node_identity;
        let shutdown = shutdown_rx.clone();
        Some(tokio::spawn(async move {
            run_local_liveness(local, state, shutdown).await;
        }))
    };
    let heartbeat_listener_task = if let Some(addr) = args.heartbeat_listen {
        let listener = TcpListener::bind(addr).await?;
        let shutdown = shutdown_rx.clone();
        let local = node_identity;
        Some(tokio::spawn(async move {
            if let Err(error) = server::serve_heartbeat(listener, local, shutdown).await {
                tracing::warn!(error = %error, "heartbeat listener stopped");
            }
        }))
    } else {
        None
    };
    let cleanup_task = tokio::spawn(Arc::clone(&db).run_expiry_cleanup(shutdown_rx.clone()));
    let mut server_task = {
        let dispatcher = Arc::clone(&dispatcher);
        let metrics = Arc::clone(&metrics);
        let server_shutdown = shutdown_rx.clone();
        #[cfg(feature = "admin-ui")]
        let admin_shutdown = shutdown_rx.clone();
        #[cfg(feature = "admin-ui")]
        let admin_state = rudis::admin::AdminState::new(
            Arc::clone(&db),
            Arc::clone(&dispatcher),
            Arc::clone(&metrics),
            aof_enabled,
            Arc::clone(&failure_state),
            failure_state_scope,
        );

        tokio::spawn(async move {
            #[cfg(feature = "admin-ui")]
            {
                if args.disable_admin {
                    server::run_with_metrics_and_limits(
                        addr,
                        dispatcher,
                        server_shutdown,
                        metrics,
                        server_limits,
                    )
                    .await
                } else {
                    tokio::select! {
                        result = server::run_with_metrics_and_limits(
                            addr,
                            dispatcher,
                            server_shutdown,
                            metrics,
                            server_limits,
                        ) => result,
                        result = rudis::admin::run(args.admin_addr, admin_state, admin_shutdown) => result,
                    }
                }
            }

            #[cfg(not(feature = "admin-ui"))]
            {
                let _ = aof_enabled;
                server::run_with_metrics_and_limits(
                    addr,
                    dispatcher,
                    server_shutdown,
                    metrics,
                    server_limits,
                )
                .await
            }
        })
    };

    let server_result = tokio::select! {
        result = &mut server_task => result?,
        signal_result = tokio::signal::ctrl_c() => {
            signal_result?;
            let _ = shutdown_tx.send(true);
            server_task.await?
        }
    };

    let _ = shutdown_tx.send(true);
    cleanup_task.await?;
    drop(dispatcher);
    if let Some(task) = failure_task {
        task.abort();
    }
    if let Some(task) = heartbeat_listener_task {
        task.abort();
    }

    if let Some(task) = aof_task {
        task.await??;
    }

    server_result?;
    Ok(())
}

async fn run_local_liveness(
    identity: rudis::replication::NodeIdentity,
    state: Arc<AtomicU8>,
    mut shutdown: watch::Receiver<bool>,
) {
    let mut detector = match FailureDetector::new(
        identity,
        Duration::from_secs(5),
        Duration::from_secs(10),
    ) {
        Ok(detector) => detector,
        Err(error) => {
            tracing::warn!(error = %error, "local liveness detector stopped");
            return;
        }
    };
    let mut interval = tokio::time::interval(Duration::from_secs(1));
    loop {
        tokio::select! {
            changed = shutdown.changed() => {
                if changed.is_err() || *shutdown.borrow_and_update() {
                    break;
                }
            }
            _ = interval.tick() => {
                let now = Instant::now();
                let _ = detector.observe(identity, now);
                state.store(failure_state_value(detector.state_at(now)), Ordering::Relaxed);
            }
        }
    }
}

async fn run_peer_heartbeat(
    local: rudis::replication::NodeIdentity,
    peer: HeartbeatPeer,
    state: Arc<AtomicU8>,
    interval_duration: Duration,
    mut shutdown: watch::Receiver<bool>,
) {
    let expected_peer = rudis::replication::NodeIdentity {
        cluster_id: local.cluster_id,
        node_id: peer.node_id,
        incarnation: 1,
    };
    let mut detector = match FailureDetector::new(
        expected_peer,
        Duration::from_secs(5),
        Duration::from_secs(10),
    ) {
        Ok(detector) => detector,
        Err(error) => {
            tracing::warn!(error = %error, "peer heartbeat detector stopped");
            return;
        }
    };
    let probe_timeout = interval_duration.max(Duration::from_millis(250));
    let mut interval = tokio::time::interval(interval_duration);
    loop {
        tokio::select! {
            changed = shutdown.changed() => {
                if changed.is_err() || *shutdown.borrow_and_update() {
                    break;
                }
            }
            _ = interval.tick() => {
                let now = Instant::now();
                if let Ok(identity) = server::probe_peer_once(
                    peer.addr,
                    local,
                    peer.node_id,
                    probe_timeout,
                ).await {
                    let _ = detector.observe(identity, now);
                }
                state.store(
                    failure_state_value(detector.state_at(Instant::now())),
                    Ordering::Relaxed,
                );
            }
        }
    }
}

fn failure_state_value(state: FailureState) -> u8 {
    match state {
        FailureState::Alive => 0,
        FailureState::Suspect => 1,
        FailureState::Down => 2,
    }
}
