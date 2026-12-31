use std::{
    collections::HashMap,
    error::Error,
    net::{IpAddr, SocketAddr},
    path::PathBuf,
    sync::{
        atomic::{AtomicU8, Ordering},
        Arc,
    },
    time::{Duration, Instant},
};

use bytes::BytesMut;
use clap::{Parser, ValueEnum};
use parking_lot::{Mutex, RwLock};
use rudis::{
    cmd::{Dispatcher, ReplicationLogHandle},
    metrics::MetricsRegistry,
    persistence::{self, AofWriter, AppendFsync},
    protocol::{Frame, Parser as RespParser},
    replication::{
        FailoverDecision, FailureDetector, FailureState, LogPosition, NodeId, NodeIdentity,
        PeerMember, PeerMembership, RecoveryProtocol, ReplicationHandoff, ReplicationLog,
    },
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

    /// Peer heartbeat target in the form <node-id>@<socket-addr>. Repeat for membership peers.
    #[arg(long, value_parser = parse_heartbeat_peer)]
    heartbeat_peer: Vec<HeartbeatPeer>,

    /// Interval between outbound peer heartbeat probes in milliseconds.
    #[arg(long, default_value_t = 1000, value_parser = parse_positive_u64)]
    heartbeat_interval_ms: u64,

    /// Bind address for the dedicated R5 replication-position listener.
    #[arg(long)]
    replication_listen: Option<SocketAddr>,

    /// Bind address for the dedicated R5 replication suffix handoff listener.
    #[arg(long)]
    replication_handoff_listen: Option<SocketAddr>,

    /// R5 replication peer target in the form <node-id>@<socket-addr>. Repeat for peers.
    #[arg(long, value_parser = parse_heartbeat_peer)]
    replication_peer: Vec<HeartbeatPeer>,

    /// Persist the optional R5 replication log at this path.
    #[arg(long, default_value = "data/replication.log")]
    replication_log: PathBuf,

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

    let replication_enabled = args.replication_listen.is_some()
        || args.replication_handoff_listen.is_some()
        || !args.replication_peer.is_empty();
    let replication_log: Option<ReplicationLogHandle> = if replication_enabled {
        let entries = persistence::load_replication_log(&args.replication_log).await?;
        let mut log = ReplicationLog::default();
        for entry in entries {
            log.append(entry)?;
        }
        let next_term = log
            .last_position()
            .map_or(1, |position| position.term.saturating_add(1));
        log.promote(node_identity.node_id, next_term)?;
        Some(Arc::new(Mutex::new(log)))
    } else {
        None
    };

    let metrics = Arc::new(MetricsRegistry::new(args.shards));
    let server_limits = ServerLimits {
        max_connections: args.max_connections,
        max_concurrent_tasks: args.max_concurrent_tasks,
    };
    let aof_enabled = aof_handle.is_some();
    let dispatcher = Arc::new(match (aof_handle, replication_log.clone()) {
        (Some(aof), Some(log)) => Dispatcher::with_aof_and_metrics_and_replication_log(
            Arc::clone(&db),
            aof,
            Arc::clone(&metrics),
            log,
        ),
        (Some(aof), None) => {
            Dispatcher::with_aof_and_metrics(Arc::clone(&db), aof, Arc::clone(&metrics))
        }
        (None, Some(log)) => {
            Dispatcher::with_replication_log_and_metrics(Arc::clone(&db), Arc::clone(&metrics), log)
        }
        (None, None) => Dispatcher::with_metrics(Arc::clone(&db), Arc::clone(&metrics)),
    });

    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let heartbeat_peers = args.heartbeat_peer.clone();
    let replication_peers = args.replication_peer.clone();
    let mut all_peers = heartbeat_peers.clone();
    for peer in &replication_peers {
        if !all_peers
            .iter()
            .any(|existing| existing.node_id == peer.node_id)
        {
            all_peers.push(peer.clone());
        }
    }
    let allowed_replication_peers = Arc::new(
        all_peers
            .iter()
            .map(|peer| NodeIdentity {
                cluster_id: node_identity.cluster_id,
                node_id: peer.node_id,
                incarnation: 1,
            })
            .collect::<Vec<_>>(),
    );
    let failure_state = Arc::new(AtomicU8::new(u8::from(!all_peers.is_empty())));
    let failure_state_scope = if all_peers.is_empty() {
        "local_runtime"
    } else {
        "peer_membership"
    };
    let heartbeat_interval = Duration::from_millis(args.heartbeat_interval_ms);
    let local_position = Arc::new(RwLock::new(
        replication_log
            .as_ref()
            .and_then(|log| log.lock().last_position()),
    ));
    let membership = if all_peers.is_empty() {
        None
    } else {
        let mut membership = PeerMembership::new(all_peers.len())?;
        for peer in &all_peers {
            membership.add(PeerMember::new(
                NodeIdentity {
                    cluster_id: node_identity.cluster_id,
                    node_id: peer.node_id,
                    incarnation: 1,
                },
                FailureState::Suspect,
                None,
            )?)?;
        }
        Some(Arc::new(Mutex::new(membership)))
    };
    let failover_candidate = Arc::new(Mutex::new(None::<PeerMember>));
    let failed_leader = Arc::new(Mutex::new(None::<NodeId>));
    let failure_task = if !heartbeat_peers.is_empty() {
        let state = Arc::clone(&failure_state);
        let local = node_identity;
        let shutdown = shutdown_rx.clone();
        let peers = heartbeat_peers
            .iter()
            .map(|peer| (peer.addr, peer.node_id))
            .collect::<Vec<_>>();
        let context = FailoverStateContext {
            membership: Arc::clone(membership.as_ref().expect("membership configured")),
            failed_leader: Arc::clone(&failed_leader),
            active_candidate: Arc::clone(&failover_candidate),
            local_position: Arc::clone(&local_position),
            failure_state: Arc::clone(&failure_state),
        };
        Some(tokio::spawn(async move {
            let membership_update: server::HeartbeatMembershipUpdate =
                Arc::new(move |node_id, state| {
                    update_failover_state(local, node_id, state, None, &context);
                });
            if let Err(error) = server::monitor_peer_heartbeats(
                local,
                peers,
                state,
                server::HeartbeatMonitorConfig {
                    interval: heartbeat_interval,
                    suspect_after: Duration::from_secs(5),
                    down_after: Duration::from_secs(10),
                },
                shutdown,
                Some(membership_update),
            )
            .await
            {
                tracing::warn!(error = %error, "peer heartbeat membership monitor stopped");
            }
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
    let position_monitor_task = if !replication_peers.is_empty() {
        let context = FailoverStateContext {
            membership: Arc::clone(membership.as_ref().expect("membership configured")),
            failed_leader: Arc::clone(&failed_leader),
            active_candidate: Arc::clone(&failover_candidate),
            local_position: Arc::clone(&local_position),
            failure_state: Arc::clone(&failure_state),
        };
        let peers = replication_peers
            .iter()
            .map(|peer| {
                (
                    peer.addr,
                    NodeIdentity {
                        cluster_id: node_identity.cluster_id,
                        node_id: peer.node_id,
                        incarnation: 1,
                    },
                )
            })
            .collect::<Vec<_>>();
        let shutdown = shutdown_rx.clone();
        Some(tokio::spawn(run_replication_position_monitor(
            node_identity,
            peers,
            context,
            heartbeat_interval,
            shutdown,
        )))
    } else {
        None
    };
    let replication_position_listener_task = if let Some(addr) = args.replication_listen {
        let listener = TcpListener::bind(addr).await?;
        let position = Arc::clone(&local_position);
        let allowed_peers = Arc::clone(&allowed_replication_peers);
        let shutdown = shutdown_rx.clone();
        Some(tokio::spawn(async move {
            if let Err(error) = server::serve_replication_position_with_peers(
                listener,
                node_identity,
                position,
                allowed_peers,
                shutdown,
            )
            .await
            {
                tracing::warn!(error = %error, "replication position listener stopped");
            }
        }))
    } else {
        None
    };
    let replication_handoff_listener_task = if let Some(addr) = args.replication_handoff_listen {
        let listener = TcpListener::bind(addr).await?;
        let log = Arc::clone(
            replication_log
                .as_ref()
                .expect("replication log configured"),
        );
        let allowed_peers = Arc::clone(&allowed_replication_peers);
        let shutdown = shutdown_rx.clone();
        Some(tokio::spawn(async move {
            if let Err(error) = server::serve_replication_handoff_with_peers(
                listener,
                node_identity,
                log,
                allowed_peers,
                shutdown,
            )
            .await
            {
                tracing::warn!(error = %error, "replication handoff listener stopped");
            }
        }))
    } else {
        None
    };
    let replication_log_task = replication_log.as_ref().map(|log| {
        tokio::spawn(run_replication_log_maintenance(
            Arc::clone(log),
            Arc::clone(&local_position),
            args.replication_log.clone(),
            shutdown_rx.clone(),
        ))
    });
    let handoff_task = if !replication_peers.is_empty() {
        let log = Arc::clone(
            replication_log
                .as_ref()
                .expect("replication log configured"),
        );
        let peers = replication_peers
            .iter()
            .map(|peer| {
                (
                    peer.addr,
                    NodeIdentity {
                        cluster_id: node_identity.cluster_id,
                        node_id: peer.node_id,
                        incarnation: 1,
                    },
                )
            })
            .collect::<Vec<_>>();
        Some(tokio::spawn(run_replication_handoff_loop(
            node_identity,
            peers,
            log,
            Arc::clone(&db),
            Arc::clone(&failover_candidate),
            Arc::clone(&local_position),
            shutdown_rx.clone(),
        )))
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
    if let Some(task) = position_monitor_task {
        task.abort();
    }
    if let Some(task) = replication_position_listener_task {
        task.abort();
    }
    if let Some(task) = replication_handoff_listener_task {
        task.abort();
    }
    if let Some(task) = handoff_task {
        task.abort();
    }
    if let Some(task) = replication_log_task {
        task.await?;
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
    let mut detector =
        match FailureDetector::new(identity, Duration::from_secs(5), Duration::from_secs(10)) {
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

struct FailoverStateContext {
    membership: Arc<Mutex<PeerMembership>>,
    failed_leader: Arc<Mutex<Option<NodeId>>>,
    active_candidate: Arc<Mutex<Option<PeerMember>>>,
    local_position: Arc<RwLock<Option<LogPosition>>>,
    failure_state: Arc<AtomicU8>,
}

fn update_failover_state(
    local: NodeIdentity,
    node_id: NodeId,
    state: FailureState,
    observed_position: Option<LogPosition>,
    context: &FailoverStateContext,
) {
    context
        .failure_state
        .store(failure_state_value(state), Ordering::Relaxed);
    let mut membership_guard = context.membership.lock();
    let Some(peer) = membership_guard.get(node_id) else {
        return;
    };
    let peer_position = observed_position.or(peer.last_log);
    if membership_guard
        .update_state(node_id, state, peer_position)
        .is_err()
    {
        return;
    }
    let mut failed_leader_guard = context.failed_leader.lock();
    match state {
        FailureState::Down => *failed_leader_guard = Some(node_id),
        FailureState::Alive if *failed_leader_guard == Some(node_id) => *failed_leader_guard = None,
        FailureState::Alive | FailureState::Suspect => {}
    }
    let failed_leader_id = *failed_leader_guard;
    let decision = (*failed_leader_guard).map_or(FailoverDecision::NoCandidate, |leader| {
        membership_guard.select_failover_candidate(leader)
    });
    match decision {
        FailoverDecision::Candidate(candidate) => {
            let mut active = context.active_candidate.lock();
            if *active != Some(candidate) {
                let local_last = *context.local_position.read();
                let plan = RecoveryProtocol::new(8, Duration::from_secs(30))
                    .plan_with_peer_member(local, local_last, candidate);
                match plan {
                    Ok(plan) => {
                        tracing::info!(
                            failed_leader = ?failed_leader_id,
                            candidate = ?candidate.identity.node_id,
                            candidate_last = ?candidate.last_log,
                            recovery_decision = ?plan.decision,
                            "automatic R5 failover candidate selected"
                        );
                        *active = Some(candidate);
                    }
                    Err(error) => {
                        tracing::warn!(error = %error, "automatic R5 failover candidate rejected");
                        *active = None;
                    }
                }
            }
        }
        FailoverDecision::NoCandidate => {
            let mut active = context.active_candidate.lock();
            if active.is_some() {
                *active = None;
                tracing::info!(
                    failed_leader = ?failed_leader_id,
                    "automatic R5 failover candidate cleared"
                );
            }
        }
    }
}

async fn run_replication_position_monitor(
    local: NodeIdentity,
    peers: Vec<(SocketAddr, NodeIdentity)>,
    context: FailoverStateContext,
    interval_duration: Duration,
    mut shutdown: watch::Receiver<bool>,
) {
    let mut interval = tokio::time::interval(interval_duration);
    let mut failures = HashMap::<NodeId, Instant>::new();
    loop {
        tokio::select! {
            changed = shutdown.changed() => {
                if changed.is_err() || *shutdown.borrow_and_update() {
                    break;
                }
            }
            _ = interval.tick() => {
                for (peer_addr, peer_id) in &peers {
                    let position = *context.local_position.read();
                    match server::probe_replication_position_at_with_identity(
                        *peer_addr,
                        local,
                        position,
                        *peer_id,
                        interval_duration.max(Duration::from_millis(250)),
                    )
                    .await
                    {
                        Ok(message) => {
                            failures.remove(&peer_id.node_id);
                            observe_peer_identity(&context, message.identity());
                            update_failover_state(
                                local,
                                peer_id.node_id,
                                FailureState::Alive,
                                message.position(),
                            &context,
                            );
                        }
                        Err(error) => {
                            let first_failure = failures
                                .entry(peer_id.node_id)
                                .or_insert_with(Instant::now);
                            let elapsed = first_failure.elapsed();
                            let state = if elapsed >= Duration::from_secs(10) {
                                FailureState::Down
                            } else if elapsed >= Duration::from_secs(5) {
                                FailureState::Suspect
                            } else {
                                continue;
                            };
                            update_failover_state(
                                local,
                                peer_id.node_id,
                                state,
                                None,
                                &context,
                            );
                            tracing::debug!(peer = ?peer_id, error = %error, "replication position probe failed");
                        }
                    }
                }
            }
        }
    }
}

fn observe_peer_identity(context: &FailoverStateContext, identity: NodeIdentity) {
    let mut membership = context.membership.lock();
    let Some(mut member) = membership.get(identity.node_id) else {
        return;
    };
    if identity.cluster_id != member.identity.cluster_id
        || identity.incarnation < member.identity.incarnation
    {
        return;
    }
    member.identity = identity;
    let _ = membership.update(member);
}

async fn run_replication_log_maintenance(
    log: ReplicationLogHandle,
    position: Arc<RwLock<Option<LogPosition>>>,
    path: PathBuf,
    mut shutdown: watch::Receiver<bool>,
) {
    let mut interval = tokio::time::interval(Duration::from_secs(1));
    loop {
        let shutting_down = tokio::select! {
            changed = shutdown.changed() => {
                changed.is_err() || *shutdown.borrow_and_update()
            }
            _ = interval.tick() => false,
        };
        let (last, entries) = {
            let guard = log.lock();
            let last = guard.last_position();
            let entries = guard
                .suffix_from(1)
                .map(|suffix| suffix.to_vec())
                .unwrap_or_default();
            (last, entries)
        };
        *position.write() = last;
        if let Err(error) = persistence::persist_replication_log(&path, &entries).await {
            tracing::warn!(error = %error, "replication log persistence failed");
        }
        if shutting_down {
            break;
        }
    }
}

async fn run_replication_handoff_loop(
    local: NodeIdentity,
    peers: Vec<(SocketAddr, NodeIdentity)>,
    log: ReplicationLogHandle,
    database: Arc<ShardedDb>,
    active_candidate: Arc<Mutex<Option<PeerMember>>>,
    local_position: Arc<RwLock<Option<LogPosition>>>,
    mut shutdown: watch::Receiver<bool>,
) {
    let replay_dispatcher = Dispatcher::new(database);
    let mut interval = tokio::time::interval(Duration::from_secs(1));
    let mut applied_source = None;
    loop {
        tokio::select! {
            changed = shutdown.changed() => {
                if changed.is_err() || *shutdown.borrow_and_update() {
                    break;
                }
            }
            _ = interval.tick() => {
                let Some(candidate) = *active_candidate.lock() else {
                    applied_source = None;
                    continue;
                };
                if applied_source == Some(candidate.identity.node_id) {
                    continue;
                }
                let Some((peer_addr, expected_peer)) = peers.iter().find(|(_, peer_id)| {
                    peer_id.node_id == candidate.identity.node_id
                }) else {
                    tracing::warn!(candidate = ?candidate.identity.node_id, "R5 handoff candidate has no configured transport");
                    continue;
                };
                let local_last = *local_position.read();
                let handoff = match server::probe_replication_handoff_with_identity(
                    *peer_addr,
                    local,
                    *expected_peer,
                    local_last,
                    Duration::from_secs(2),
                )
                .await
                {
                    Ok((message, entries)) => {
                        let observed = match PeerMember::new(
                            message.identity(),
                            FailureState::Alive,
                            message.position(),
                        ) {
                            Ok(peer) => peer,
                            Err(error) => {
                                tracing::warn!(error = %error, "R5 handoff peer identity rejected");
                                continue;
                            }
                        };
                        match ReplicationHandoff::prepare(
                            RecoveryProtocol::new(8, Duration::from_secs(30)),
                            local,
                            local_last,
                            observed,
                        ) {
                            Ok(handoff) => (handoff, entries),
                            Err(error) => {
                                tracing::warn!(error = %error, candidate = ?candidate.identity.node_id, "R5 handoff plan rejected");
                                continue;
                            }
                        }
                    }
                    Err(error) => {
                        tracing::debug!(error = %error, candidate = ?candidate.identity.node_id, "R5 handoff probe failed");
                        continue;
                    }
                };
                let (handoff, entries) = handoff;
                let mut log_guard = log.lock();
                let mut staged_log = log_guard.clone();
                if let Err(error) = handoff.apply_suffix(&mut staged_log, &entries) {
                    tracing::warn!(error = %error, candidate = ?candidate.identity.node_id, "R5 handoff log apply rejected");
                    continue;
                }
                let mut replay_failed = None;
                for entry in &entries {
                    if entry.kind != rudis::replication::LogEntryKind::Command {
                        replay_failed = Some("R5 handoff contains a non-command entry".to_owned());
                        break;
                    }
                    let mut payload = BytesMut::from(entry.payload.as_ref());
                    let frame = match RespParser::parse(&mut payload) {
                        Ok(Some(frame)) if payload.is_empty() => frame,
                        Ok(Some(_)) => {
                            replay_failed = Some("R5 handoff command contains trailing RESP bytes".to_owned());
                            break;
                        }
                        Ok(None) => {
                            replay_failed = Some("R5 handoff command is incomplete RESP".to_owned());
                            break;
                        }
                        Err(error) => {
                            replay_failed = Some(format!("R5 handoff command RESP decode failed: {error}"));
                            break;
                        }
                    };
                    if matches!(replay_dispatcher.execute_sync(frame), Frame::Error(_)) {
                        replay_failed = Some("R5 handoff command replay returned an error".to_owned());
                        break;
                    }
                }
                if let Some(error) = replay_failed {
                    tracing::warn!(error = %error, candidate = ?candidate.identity.node_id, "R5 handoff replay rejected");
                    continue;
                }
                let next_term = staged_log
                    .last_position()
                    .map_or(1, |position| position.term.saturating_add(1));
                let takeover_position = match handoff.complete_takeover(&mut staged_log, next_term) {
                    Ok(position) => position,
                    Err(error) => {
                        tracing::warn!(error = %error, candidate = ?candidate.identity.node_id, "R5 handoff takeover rejected");
                        continue;
                    }
                };
                *log_guard = staged_log;
                *local_position.write() = Some(takeover_position);
                applied_source = Some(candidate.identity.node_id);
                tracing::info!(
                    candidate = ?candidate.identity.node_id,
                    last_index = takeover_position.index,
                    term = takeover_position.term,
                    replayed_entries = entries.len(),
                    "R5 data-plane automatic takeover completed"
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
