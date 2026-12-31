use crate::{
    metrics::MetricsRegistry,
    protocol::Decoder,
    replication::{
        FailureDetector, FailureState, HeartbeatMessage, LogEntryKind, LogPosition, NodeId,
        NodeIdentity, ReplicationLog, ReplicationLogEntry, ReplicationPositionMessage,
        HEARTBEAT_WIRE_LEN, REPLICATION_POSITION_WIRE_LEN,
    },
    CommandExecutor,
};
use crate::{protocol::Frame, CommandExecution};
use bytes::{Bytes, BytesMut};
use parking_lot::{Mutex, RwLock};
use std::{
    collections::HashMap,
    future::Future,
    io,
    net::SocketAddr,
    sync::{
        atomic::{AtomicU8, Ordering},
        Arc,
    },
};
use tokio::{
    io::{AsyncReadExt, AsyncWrite, AsyncWriteExt},
    net::{TcpListener, TcpStream},
    sync::{mpsc, watch, OwnedSemaphorePermit, Semaphore},
    task::JoinSet,
    time::timeout,
};

const READ_BUFFER_CAPACITY: usize = 16 * 1024;
const WRITE_BUFFER_CAPACITY: usize = 16 * 1024;
const MAX_RETAINED_BUFFER_CAPACITY: usize = 64 * 1024;
const HANDOFF_ENTRY_HEADER_LEN: usize = 8 + 8 + 16 + 1 + 8 + 4;
const MAX_HANDOFF_ENTRIES: usize = 1024;
const MAX_HANDOFF_BYTES: usize = 16 * 1024 * 1024;

fn validate_request_identity(
    request: NodeIdentity,
    local: NodeIdentity,
    allowed_peers: Option<&[NodeIdentity]>,
    scope: &str,
) -> io::Result<()> {
    if request.cluster_id != local.cluster_id {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!("{scope} cluster identity mismatch"),
        ));
    }
    if let Some(allowed_peers) = allowed_peers {
        if !allowed_peers.iter().any(|peer| {
            peer.cluster_id == request.cluster_id
                && peer.node_id == request.node_id
                && request.incarnation >= peer.incarnation
        }) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!("{scope} requester identity is not an allowed peer"),
            ));
        }
    }
    Ok(())
}

fn validate_position_progress(
    requested: Option<LogPosition>,
    response: Option<LogPosition>,
    scope: &str,
) -> io::Result<()> {
    match (requested, response) {
        (Some(requested), Some(response))
            if response.index < requested.index
                || (response.index == requested.index && response.term < requested.term) =>
        {
            Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!("{scope} response position is stale"),
            ))
        }
        (Some(_), None) => Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!("{scope} response position is stale"),
        )),
        _ => Ok(()),
    }
}

fn validate_handoff_response_position(
    requested: Option<LogPosition>,
    response: Option<LogPosition>,
    entries: &[ReplicationLogEntry],
) -> io::Result<()> {
    validate_position_progress(requested, response, "replication handoff")?;
    let expected = entries.last().map(|entry| entry.position).or(requested);
    if response != expected {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "replication handoff response position does not match suffix",
        ));
    }
    Ok(())
}

fn validate_handoff_term(previous: u64, current: u64) -> io::Result<()> {
    if current < previous {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "replication handoff entry term regressed",
        ));
    }
    Ok(())
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ServerLimits {
    pub max_connections: usize,
    pub max_concurrent_tasks: usize,
}

impl Default for ServerLimits {
    fn default() -> Self {
        Self {
            max_connections: 1_024,
            max_concurrent_tasks: 1_024,
        }
    }
}

impl ServerLimits {
    fn validate(self) -> io::Result<()> {
        if self.max_connections == 0 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "max_connections must be greater than zero",
            ));
        }
        if self.max_concurrent_tasks == 0 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "max_concurrent_tasks must be greater than zero",
            ));
        }
        Ok(())
    }
}

pub async fn run(
    addr: SocketAddr,
    executor: Arc<dyn CommandExecutor>,
    shutdown: watch::Receiver<bool>,
) -> io::Result<()> {
    run_with_limits(addr, executor, shutdown, ServerLimits::default()).await
}

/// Probe a configured peer over the dedicated heartbeat transport.
///
/// This path is intentionally separate from the Redis RESP listener so peer
/// liveness checks cannot add work to the command hot path.
pub async fn probe_peer_once(
    peer_addr: SocketAddr,
    local: NodeIdentity,
    expected_peer: NodeId,
    timeout_duration: std::time::Duration,
) -> io::Result<NodeIdentity> {
    let request = HeartbeatMessage::new(local)
        .map_err(|error| io::Error::new(io::ErrorKind::InvalidInput, error.to_string()))?;
    let response = timeout(timeout_duration, async {
        let mut stream = TcpStream::connect(peer_addr).await?;
        stream.write_all(&request.encode()).await?;
        stream.flush().await?;
        let mut bytes = [0_u8; HEARTBEAT_WIRE_LEN];
        stream.read_exact(&mut bytes).await?;
        let heartbeat = HeartbeatMessage::decode(&bytes)
            .map_err(|error| io::Error::new(io::ErrorKind::InvalidData, error.to_string()))?;
        let identity = heartbeat.identity();
        if identity.cluster_id != local.cluster_id {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "heartbeat cluster identity mismatch",
            ));
        }
        if identity.node_id != expected_peer {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "heartbeat peer identity mismatch",
            ));
        }
        Ok(identity)
    })
    .await
    .map_err(|_| io::Error::new(io::ErrorKind::TimedOut, "heartbeat probe timed out"))??;
    Ok(response)
}

/// Probe a peer for its current R5 replication log position.
///
/// The exchange uses a dedicated control-plane listener and never enters the
/// RESP2 command path. The request position is optional so a node can join the
/// exchange before its local replication log has an entry.
pub async fn probe_replication_position_at(
    peer_addr: SocketAddr,
    local: NodeIdentity,
    local_position: Option<LogPosition>,
    expected_peer: NodeId,
    timeout_duration: std::time::Duration,
) -> io::Result<ReplicationPositionMessage> {
    probe_replication_position_at_checked(
        peer_addr,
        local,
        local_position,
        expected_peer,
        None,
        timeout_duration,
    )
    .await
}

/// Probe a peer and require an exact configured peer identity, including incarnation.
pub async fn probe_replication_position_at_with_identity(
    peer_addr: SocketAddr,
    local: NodeIdentity,
    local_position: Option<LogPosition>,
    expected_peer: NodeIdentity,
    timeout_duration: std::time::Duration,
) -> io::Result<ReplicationPositionMessage> {
    if expected_peer.cluster_id != local.cluster_id {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "replication position expected peer cluster mismatch",
        ));
    }
    probe_replication_position_at_checked(
        peer_addr,
        local,
        local_position,
        expected_peer.node_id,
        Some(expected_peer.incarnation),
        timeout_duration,
    )
    .await
}

async fn probe_replication_position_at_checked(
    peer_addr: SocketAddr,
    local: NodeIdentity,
    local_position: Option<LogPosition>,
    expected_peer: NodeId,
    expected_incarnation: Option<u64>,
    timeout_duration: std::time::Duration,
) -> io::Result<ReplicationPositionMessage> {
    let request = ReplicationPositionMessage::new(local, local_position)
        .map_err(|error| io::Error::new(io::ErrorKind::InvalidInput, error.to_string()))?;
    let response = timeout(timeout_duration, async {
        let mut stream = TcpStream::connect(peer_addr).await?;
        stream.write_all(&request.encode()).await?;
        stream.flush().await?;
        let mut bytes = [0_u8; REPLICATION_POSITION_WIRE_LEN];
        stream.read_exact(&mut bytes).await?;
        let message = ReplicationPositionMessage::decode(&bytes)
            .map_err(|error| io::Error::new(io::ErrorKind::InvalidData, error.to_string()))?;
        let identity = message.identity();
        if identity.cluster_id != local.cluster_id {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "replication position cluster identity mismatch",
            ));
        }
        if identity.node_id != expected_peer {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "replication position peer identity mismatch",
            ));
        }
        if expected_incarnation.is_some_and(|incarnation| identity.incarnation < incarnation) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "replication position peer incarnation mismatch",
            ));
        }
        Ok(message)
    })
    .await
    .map_err(|_| {
        io::Error::new(
            io::ErrorKind::TimedOut,
            "replication position probe timed out",
        )
    })??;
    Ok(response)
}

/// Probe a peer for its current R5 replication log position without a local
/// position hint.
pub async fn probe_replication_position_once(
    peer_addr: SocketAddr,
    local: NodeIdentity,
    expected_peer: NodeId,
    timeout_duration: std::time::Duration,
) -> io::Result<ReplicationPositionMessage> {
    probe_replication_position_at(peer_addr, local, None, expected_peer, timeout_duration).await
}

/// Serve R5 replication position exchanges on a dedicated control-plane port.
pub async fn serve_replication_position(
    listener: TcpListener,
    local: NodeIdentity,
    position: Arc<RwLock<Option<LogPosition>>>,
    shutdown: watch::Receiver<bool>,
) -> io::Result<()> {
    serve_replication_position_inner(listener, local, position, None, shutdown).await
}

/// Serve replication positions while requiring requesters to be in the allowlist.
pub async fn serve_replication_position_with_peers(
    listener: TcpListener,
    local: NodeIdentity,
    position: Arc<RwLock<Option<LogPosition>>>,
    allowed_peers: Arc<Vec<NodeIdentity>>,
    shutdown: watch::Receiver<bool>,
) -> io::Result<()> {
    serve_replication_position_inner(listener, local, position, Some(allowed_peers), shutdown).await
}

async fn serve_replication_position_inner(
    listener: TcpListener,
    local: NodeIdentity,
    position: Arc<RwLock<Option<LogPosition>>>,
    allowed_peers: Option<Arc<Vec<NodeIdentity>>>,
    mut shutdown: watch::Receiver<bool>,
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
                let current_position = Arc::clone(&position);
                connections.spawn(handle_replication_position_connection(
                    stream,
                    local,
                    current_position,
                    allowed_peers.clone(),
                ));
            }
            completed = connections.join_next(), if !connections.is_empty() => {
                if let Some(result) = completed {
                    match result {
                        Ok(Ok(())) => {}
                        Ok(Err(error)) => {
                            tracing::debug!(error = %error, "replication position connection failed");
                        }
                        Err(error) => {
                            tracing::debug!(error = %error, "replication position task failed");
                        }
                    }
                }
            }
        }
    }
    while let Some(result) = connections.join_next().await {
        if let Err(error) = result {
            tracing::debug!(error = %error, "replication position task failed during shutdown");
        }
    }
    Ok(())
}

async fn handle_replication_position_connection(
    mut stream: TcpStream,
    local: NodeIdentity,
    position: Arc<RwLock<Option<LogPosition>>>,
    allowed_peers: Option<Arc<Vec<NodeIdentity>>>,
) -> io::Result<()> {
    let mut request = [0_u8; REPLICATION_POSITION_WIRE_LEN];
    timeout(
        std::time::Duration::from_secs(5),
        stream.read_exact(&mut request),
    )
    .await
    .map_err(|_| {
        io::Error::new(
            io::ErrorKind::TimedOut,
            "replication position request timed out",
        )
    })??;
    let message = ReplicationPositionMessage::decode(&request)
        .map_err(|error| io::Error::new(io::ErrorKind::InvalidData, error.to_string()))?;
    validate_request_identity(
        message.identity(),
        local,
        allowed_peers.as_ref().map(|peers| peers.as_slice()),
        "replication position",
    )?;
    let response = ReplicationPositionMessage::new(local, *position.read())
        .map_err(|error| io::Error::new(io::ErrorKind::InvalidInput, error.to_string()))?;
    stream.write_all(&response.encode()).await?;
    stream.shutdown().await
}

/// Probe a peer and fetch the suffix after the supplied local log position.
///
/// The request and response headers use the fixed replication-position frame.
/// Entry records remain on the dedicated handoff channel and never enter the
/// RESP2 command listener.
pub async fn probe_replication_handoff(
    peer_addr: SocketAddr,
    local: NodeIdentity,
    expected_peer: NodeId,
    local_position: Option<LogPosition>,
    timeout_duration: std::time::Duration,
) -> io::Result<(ReplicationPositionMessage, Vec<ReplicationLogEntry>)> {
    probe_replication_handoff_checked(
        peer_addr,
        local,
        expected_peer,
        None,
        local_position,
        timeout_duration,
    )
    .await
}

/// Probe a peer handoff and require an exact configured peer identity.
pub async fn probe_replication_handoff_with_identity(
    peer_addr: SocketAddr,
    local: NodeIdentity,
    expected_peer: NodeIdentity,
    local_position: Option<LogPosition>,
    timeout_duration: std::time::Duration,
) -> io::Result<(ReplicationPositionMessage, Vec<ReplicationLogEntry>)> {
    if expected_peer.cluster_id != local.cluster_id {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "replication handoff expected peer cluster mismatch",
        ));
    }
    probe_replication_handoff_checked(
        peer_addr,
        local,
        expected_peer.node_id,
        Some(expected_peer.incarnation),
        local_position,
        timeout_duration,
    )
    .await
}

async fn probe_replication_handoff_checked(
    peer_addr: SocketAddr,
    local: NodeIdentity,
    expected_peer: NodeId,
    expected_incarnation: Option<u64>,
    local_position: Option<LogPosition>,
    timeout_duration: std::time::Duration,
) -> io::Result<(ReplicationPositionMessage, Vec<ReplicationLogEntry>)> {
    let request = ReplicationPositionMessage::new(local, local_position)
        .map_err(|error| io::Error::new(io::ErrorKind::InvalidInput, error.to_string()))?;
    timeout(timeout_duration, async {
        let mut stream = TcpStream::connect(peer_addr).await?;
        stream.write_all(&request.encode()).await?;
        stream.flush().await?;

        let mut header = [0_u8; REPLICATION_POSITION_WIRE_LEN];
        stream.read_exact(&mut header).await.map_err(|error| {
            if error.kind() == io::ErrorKind::UnexpectedEof {
                io::Error::new(
                    io::ErrorKind::InvalidData,
                    "replication handoff peer closed before sending a position",
                )
            } else {
                error
            }
        })?;
        let response = ReplicationPositionMessage::decode(&header)
            .map_err(|error| io::Error::new(io::ErrorKind::InvalidData, error.to_string()))?;
        let identity = response.identity();
        if identity.cluster_id != local.cluster_id {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "replication handoff cluster identity mismatch",
            ));
        }
        if identity.node_id != expected_peer {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "replication handoff peer identity mismatch",
            ));
        }
        if expected_incarnation.is_some_and(|incarnation| identity.incarnation < incarnation) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "replication handoff peer incarnation mismatch",
            ));
        }
        let mut count_bytes = [0_u8; 4];
        stream.read_exact(&mut count_bytes).await?;
        let count = usize::try_from(u32::from_be_bytes(count_bytes))
            .map_err(|_| io::Error::new(io::ErrorKind::InvalidData, "invalid handoff count"))?;
        if count > MAX_HANDOFF_ENTRIES {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "replication handoff entry count exceeds limit",
            ));
        }
        let request_next = local_position
            .map(|position| position.index.checked_add(1))
            .unwrap_or(Some(1))
            .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidData, "handoff index overflow"))?;
        let mut entries = Vec::with_capacity(count);
        let mut total_bytes = 0_usize;
        let mut previous_term = local_position.map_or(0, |position| position.term);
        for offset in 0..count {
            let mut fixed = [0_u8; HANDOFF_ENTRY_HEADER_LEN];
            stream.read_exact(&mut fixed).await?;
            let term = u64::from_be_bytes(fixed[..8].try_into().unwrap());
            let index = u64::from_be_bytes(fixed[8..16].try_into().unwrap());
            let leader_id = NodeId::from_bytes(fixed[16..32].try_into().unwrap());
            let kind = match fixed[32] {
                1 => LogEntryKind::Command,
                2 => LogEntryKind::Checkpoint,
                3 => LogEntryKind::RecoveryBarrier,
                _ => {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidData,
                        "invalid replication handoff entry kind",
                    ));
                }
            };
            let checksum = u64::from_be_bytes(fixed[33..41].try_into().unwrap());
            let payload_len = usize::try_from(u32::from_be_bytes(
                fixed[41..45].try_into().unwrap(),
            ))
            .map_err(|_| {
                io::Error::new(io::ErrorKind::InvalidData, "invalid handoff payload length")
            })?;
            total_bytes = total_bytes
                .checked_add(HANDOFF_ENTRY_HEADER_LEN)
                .and_then(|value| value.checked_add(payload_len))
                .ok_or_else(|| {
                    io::Error::new(io::ErrorKind::InvalidData, "handoff payload overflow")
                })?;
            if total_bytes > MAX_HANDOFF_BYTES {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "replication handoff payload exceeds limit",
                ));
            }
            let mut payload = vec![0_u8; payload_len];
            stream.read_exact(&mut payload).await?;
            let expected_index = request_next
                .checked_add(u64::try_from(offset).map_err(|_| {
                    io::Error::new(io::ErrorKind::InvalidData, "handoff entry index overflow")
                })?)
                .ok_or_else(|| {
                    io::Error::new(io::ErrorKind::InvalidData, "handoff index overflow")
                })?;
            if index != expected_index || leader_id != expected_peer {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "replication handoff entry identity or index mismatch",
                ));
            }
            validate_handoff_term(previous_term, term)?;
            previous_term = term;
            let entry = ReplicationLogEntry {
                position: LogPosition::new(term, index),
                leader_id,
                kind,
                payload: Bytes::from(payload),
                checksum,
            };
            entry
                .verify()
                .map_err(|error| io::Error::new(io::ErrorKind::InvalidData, error.to_string()))?;
            entries.push(entry);
        }
        validate_handoff_response_position(local_position, response.position(), &entries)?;
        Ok((response, entries))
    })
    .await
    .map_err(|_| io::Error::new(io::ErrorKind::TimedOut, "replication handoff timed out"))?
}

/// Serve R5 replication suffix handoffs on a dedicated control-plane port.
pub async fn serve_replication_handoff(
    listener: TcpListener,
    local: NodeIdentity,
    log: Arc<Mutex<ReplicationLog>>,
    shutdown: watch::Receiver<bool>,
) -> io::Result<()> {
    serve_replication_handoff_inner(listener, local, log, None, shutdown).await
}

/// Serve replication handoffs while requiring requesters to be in the allowlist.
pub async fn serve_replication_handoff_with_peers(
    listener: TcpListener,
    local: NodeIdentity,
    log: Arc<Mutex<ReplicationLog>>,
    allowed_peers: Arc<Vec<NodeIdentity>>,
    shutdown: watch::Receiver<bool>,
) -> io::Result<()> {
    serve_replication_handoff_inner(listener, local, log, Some(allowed_peers), shutdown).await
}

async fn serve_replication_handoff_inner(
    listener: TcpListener,
    local: NodeIdentity,
    log: Arc<Mutex<ReplicationLog>>,
    allowed_peers: Option<Arc<Vec<NodeIdentity>>>,
    mut shutdown: watch::Receiver<bool>,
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
                connections.spawn(handle_replication_handoff_connection(
                    stream,
                    local,
                    Arc::clone(&log),
                    allowed_peers.clone(),
                ));
            }
            completed = connections.join_next(), if !connections.is_empty() => {
                if let Some(result) = completed {
                    match result {
                        Ok(Ok(())) => {}
                        Ok(Err(error)) => tracing::debug!(error = %error, "replication handoff connection failed"),
                        Err(error) => tracing::debug!(error = %error, "replication handoff task failed"),
                    }
                }
            }
        }
    }
    while let Some(result) = connections.join_next().await {
        if let Err(error) = result {
            tracing::debug!(error = %error, "replication handoff task failed during shutdown");
        }
    }
    Ok(())
}

async fn handle_replication_handoff_connection(
    mut stream: TcpStream,
    local: NodeIdentity,
    log: Arc<Mutex<ReplicationLog>>,
    allowed_peers: Option<Arc<Vec<NodeIdentity>>>,
) -> io::Result<()> {
    let mut request_bytes = [0_u8; REPLICATION_POSITION_WIRE_LEN];
    timeout(
        std::time::Duration::from_secs(5),
        stream.read_exact(&mut request_bytes),
    )
    .await
    .map_err(|_| {
        io::Error::new(
            io::ErrorKind::TimedOut,
            "replication handoff request timed out",
        )
    })??;
    let request = ReplicationPositionMessage::decode(&request_bytes)
        .map_err(|error| io::Error::new(io::ErrorKind::InvalidData, error.to_string()))?;
    validate_request_identity(
        request.identity(),
        local,
        allowed_peers.as_ref().map(|peers| peers.as_slice()),
        "replication handoff",
    )?;
    let from_index = request
        .position()
        .map(|position| position.index.checked_add(1))
        .unwrap_or(Some(1))
        .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "handoff index overflow"))?;
    let (last_position, entries) = {
        let guard = log.lock();
        let last = guard.last_position();
        let suffix = guard
            .suffix_from(from_index)
            .map_err(|error| io::Error::new(io::ErrorKind::InvalidInput, error.to_string()))?;
        if suffix.len() > MAX_HANDOFF_ENTRIES {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "replication handoff entry count exceeds limit",
            ));
        }
        let total_bytes = suffix.iter().try_fold(0_usize, |total, entry| {
            total
                .checked_add(HANDOFF_ENTRY_HEADER_LEN)
                .and_then(|value| value.checked_add(entry.payload.len()))
                .ok_or(())
        });
        if !matches!(total_bytes, Ok(value) if value <= MAX_HANDOFF_BYTES) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "replication handoff payload exceeds limit",
            ));
        }
        (last, suffix.to_vec())
    };
    let response = ReplicationPositionMessage::new(local, last_position)
        .map_err(|error| io::Error::new(io::ErrorKind::InvalidInput, error.to_string()))?;
    stream.write_all(&response.encode()).await?;
    let count = u32::try_from(entries.len())
        .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "handoff entry count overflow"))?;
    stream.write_all(&count.to_be_bytes()).await?;
    for entry in entries {
        let payload_len = u32::try_from(entry.payload.len()).map_err(|_| {
            io::Error::new(
                io::ErrorKind::InvalidInput,
                "handoff payload length overflow",
            )
        })?;
        let mut fixed = [0_u8; HANDOFF_ENTRY_HEADER_LEN];
        fixed[..8].copy_from_slice(&entry.position.term.to_be_bytes());
        fixed[8..16].copy_from_slice(&entry.position.index.to_be_bytes());
        fixed[16..32].copy_from_slice(&entry.leader_id.as_bytes());
        fixed[32] = match entry.kind {
            LogEntryKind::Command => 1,
            LogEntryKind::Checkpoint => 2,
            LogEntryKind::RecoveryBarrier => 3,
        };
        fixed[33..41].copy_from_slice(&entry.checksum.to_be_bytes());
        fixed[41..45].copy_from_slice(&payload_len.to_be_bytes());
        stream.write_all(&fixed).await?;
        stream.write_all(&entry.payload).await?;
    }
    stream.shutdown().await
}

#[derive(Clone, Copy, Debug)]
pub struct HeartbeatMonitorConfig {
    pub interval: std::time::Duration,
    pub suspect_after: std::time::Duration,
    pub down_after: std::time::Duration,
}

/// Monitor one configured peer over the dedicated heartbeat transport.
pub async fn monitor_peer_heartbeat(
    local: NodeIdentity,
    peer_addr: SocketAddr,
    peer_id: NodeId,
    state: Arc<AtomicU8>,
    config: HeartbeatMonitorConfig,
    shutdown: watch::Receiver<bool>,
) -> io::Result<()> {
    monitor_peer_heartbeats(
        local,
        vec![(peer_addr, peer_id)],
        state,
        config,
        shutdown,
        None,
    )
    .await
}

pub type HeartbeatMembershipUpdate = Arc<dyn Fn(NodeId, FailureState) + Send + Sync>;

/// Monitor multiple configured peers with independent failure detectors.
pub async fn monitor_peer_heartbeats(
    local: NodeIdentity,
    peers: Vec<(SocketAddr, NodeId)>,
    state: Arc<AtomicU8>,
    config: HeartbeatMonitorConfig,
    mut shutdown: watch::Receiver<bool>,
    membership_update: Option<HeartbeatMembershipUpdate>,
) -> io::Result<()> {
    if config.interval.is_zero() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "heartbeat interval must be greater than zero",
        ));
    }
    if config.suspect_after.is_zero() || config.down_after <= config.suspect_after {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "heartbeat failure timeouts are invalid",
        ));
    }
    if peers.is_empty() {
        state.store(0, Ordering::Relaxed);
        return Ok(());
    }

    let (update_tx, mut update_rx) = mpsc::unbounded_channel();
    let mut tasks = JoinSet::new();
    let mut states = HashMap::with_capacity(peers.len());
    for (peer_addr, peer_id) in peers {
        states.insert(peer_id, FailureState::Suspect);
        tasks.spawn(monitor_one_peer(
            local,
            peer_addr,
            peer_id,
            config,
            shutdown.clone(),
            update_tx.clone(),
        ));
    }
    drop(update_tx);
    state.store(1, Ordering::Relaxed);
    let mut is_shutting_down = *shutdown.borrow_and_update();
    while !is_shutting_down || !tasks.is_empty() {
        tokio::select! {
            changed = shutdown.changed(), if !is_shutting_down => {
                if changed.is_err() || *shutdown.borrow_and_update() {
                    is_shutting_down = true;
                }
            }
            update = update_rx.recv(), if !is_shutting_down => {
                match update {
                    Some((peer_id, peer_state)) => {
                        states.insert(peer_id, peer_state);
                        let aggregate = states
                            .values()
                            .copied()
                            .max_by_key(|value| failure_state_value(*value))
                            .unwrap_or(FailureState::Alive);
                        state.store(failure_state_value(aggregate), Ordering::Relaxed);
                        if let Some(callback) = &membership_update {
                            callback(peer_id, peer_state);
                        }
                    }
                    None => is_shutting_down = true,
                }
            }
            completed = tasks.join_next(), if !tasks.is_empty() => {
                if let Some(Err(error)) = completed {
                    tracing::debug!(error = %error, "heartbeat peer monitor task failed");
                }
            }
        }
    }
    while tasks.join_next().await.is_some() {}
    Ok(())
}

async fn monitor_one_peer(
    local: NodeIdentity,
    peer_addr: SocketAddr,
    peer_id: NodeId,
    config: HeartbeatMonitorConfig,
    mut shutdown: watch::Receiver<bool>,
    update_tx: mpsc::UnboundedSender<(NodeId, FailureState)>,
) -> io::Result<()> {
    let expected_peer = NodeIdentity {
        cluster_id: local.cluster_id,
        node_id: peer_id,
        incarnation: 1,
    };
    let mut detector = FailureDetector::new(expected_peer, config.suspect_after, config.down_after)
        .map_err(|error| io::Error::new(io::ErrorKind::InvalidInput, error.to_string()))?;
    let probe_timeout = config.interval.max(std::time::Duration::from_millis(250));
    let mut interval = tokio::time::interval(config.interval);
    loop {
        tokio::select! {
            changed = shutdown.changed() => {
                if changed.is_err() || *shutdown.borrow_and_update() {
                    break;
                }
            }
            _ = interval.tick() => {
                let now = std::time::Instant::now();
                if let Ok(identity) = probe_peer_once(peer_addr, local, peer_id, probe_timeout).await {
                    let _ = detector.observe(identity, now);
                }
                let peer_state = detector.state_at(std::time::Instant::now());
                let _ = update_tx.send((peer_id, peer_state));
            }
        }
    }
    Ok(())
}

fn failure_state_value(state: FailureState) -> u8 {
    match state {
        FailureState::Alive => 0,
        FailureState::Suspect => 1,
        FailureState::Down => 2,
    }
}

/// Serve heartbeat frames on a dedicated TCP listener.
pub async fn serve_heartbeat(
    listener: TcpListener,
    local: NodeIdentity,
    mut shutdown: watch::Receiver<bool>,
) -> io::Result<()> {
    let response = HeartbeatMessage::new(local)
        .map_err(|error| io::Error::new(io::ErrorKind::InvalidInput, error.to_string()))?
        .encode();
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
                connections.spawn(handle_heartbeat_connection(stream, response, local.cluster_id));
            }
            completed = connections.join_next(), if !connections.is_empty() => {
                if let Some(result) = completed {
                    match result {
                        Ok(Ok(())) => {}
                        Ok(Err(error)) => {
                            tracing::debug!(error = %error, "heartbeat connection failed");
                        }
                        Err(error) => {
                            tracing::debug!(error = %error, "heartbeat connection task failed");
                        }
                    }
                }
            }
        }
    }
    while let Some(result) = connections.join_next().await {
        if let Err(error) = result {
            tracing::debug!(error = %error, "heartbeat connection task failed during shutdown");
        }
    }
    Ok(())
}

async fn handle_heartbeat_connection(
    mut stream: TcpStream,
    response: [u8; HEARTBEAT_WIRE_LEN],
    local_cluster_id: NodeId,
) -> io::Result<()> {
    let mut request = [0_u8; HEARTBEAT_WIRE_LEN];
    timeout(
        std::time::Duration::from_secs(5),
        stream.read_exact(&mut request),
    )
    .await
    .map_err(|_| io::Error::new(io::ErrorKind::TimedOut, "heartbeat request timed out"))??;
    let heartbeat = HeartbeatMessage::decode(&request)
        .map_err(|error| io::Error::new(io::ErrorKind::InvalidData, error.to_string()))?;
    if heartbeat.identity().cluster_id != local_cluster_id {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "heartbeat cluster identity mismatch",
        ));
    }
    stream.write_all(&response).await?;
    stream.shutdown().await
}

pub async fn run_with_limits(
    addr: SocketAddr,
    executor: Arc<dyn CommandExecutor>,
    shutdown: watch::Receiver<bool>,
    limits: ServerLimits,
) -> io::Result<()> {
    limits.validate()?;
    let listener = TcpListener::bind(addr).await?;
    serve_with_metrics_and_limits(listener, executor, shutdown, None, limits).await
}

pub async fn run_with_metrics(
    addr: SocketAddr,
    executor: Arc<dyn CommandExecutor>,
    shutdown: watch::Receiver<bool>,
    metrics: Arc<MetricsRegistry>,
) -> io::Result<()> {
    run_with_metrics_and_limits(addr, executor, shutdown, metrics, ServerLimits::default()).await
}

pub async fn run_with_metrics_and_limits(
    addr: SocketAddr,
    executor: Arc<dyn CommandExecutor>,
    shutdown: watch::Receiver<bool>,
    metrics: Arc<MetricsRegistry>,
    limits: ServerLimits,
) -> io::Result<()> {
    limits.validate()?;
    let listener = TcpListener::bind(addr).await?;
    serve_with_metrics_and_limits(listener, executor, shutdown, Some(metrics), limits).await
}

async fn serve_with_metrics_and_limits(
    listener: TcpListener,
    executor: Arc<dyn CommandExecutor>,
    mut shutdown: watch::Receiver<bool>,
    metrics: Option<Arc<MetricsRegistry>>,
    limits: ServerLimits,
) -> io::Result<()> {
    let mut connections = JoinSet::new();
    let connection_slots = Arc::new(Semaphore::new(limits.max_connections));
    let task_slots = Arc::new(Semaphore::new(limits.max_concurrent_tasks));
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
                let connection_permit = match Arc::clone(&connection_slots).try_acquire_owned() {
                    Ok(permit) => permit,
                    Err(_) => {
                        if let Some(metrics) = &metrics {
                            metrics.connection_rejected();
                        }
                        reject_connection(stream).await?;
                        continue;
                    }
                };
                connections.spawn(handle_connection(
                    stream,
                    Arc::clone(&executor),
                    shutdown.clone(),
                    metrics.clone(),
                    connection_permit,
                    Arc::clone(&task_slots),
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
    _connection_permit: OwnedSemaphorePermit,
    task_slots: Arc<Semaphore>,
) -> io::Result<()> {
    let _connection = metrics
        .as_ref()
        .map(|metrics| ActiveConnectionGuard::new(Arc::clone(metrics)));
    stream.set_nodelay(true)?;
    let client_addr = stream.peer_addr()?;
    let mut decoder = Decoder::with_capacity(READ_BUFFER_CAPACITY);
    let mut output = BytesMut::with_capacity(WRITE_BUFFER_CAPACITY);

    loop {
        if *shutdown.borrow_and_update() {
            return Ok(());
        }

        let read = tokio::select! {
            result = stream.read_buf(decoder.buffer_mut()) => result?,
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

        let mut close_after_write = false;
        loop {
            match decoder.decode() {
                Ok(Some(request)) => {
                    if is_quit_request(&request) {
                        Frame::SimpleString(bytes::Bytes::from_static(b"OK")).encode(&mut output);
                        close_after_write = true;
                        break;
                    }

                    let response = match task_slots.clone().try_acquire_owned() {
                        Ok(task_permit) => {
                            if let Some(metrics) = &metrics {
                                metrics.task_started();
                            }
                            let _task_permit = TaskPermitGuard {
                                _permit: task_permit,
                                metrics: metrics.clone(),
                            };
                            let execution =
                                executor.execute_with_client_addr(request, Some(client_addr));
                            let response = match execution {
                                CommandExecution::DisconnectCancellable(future) => {
                                    if !output.is_empty() {
                                        if !write_response(&mut stream, &output, &mut shutdown)
                                            .await?
                                        {
                                            return Ok(());
                                        }
                                        output.clear();
                                        reset_oversized_empty_buffer(
                                            &mut output,
                                            WRITE_BUFFER_CAPACITY,
                                        );
                                    }
                                    await_command_or_disconnect(
                                        &mut stream,
                                        &mut decoder,
                                        &mut shutdown,
                                        future,
                                    )
                                    .await?
                                }
                                other => Some(other.await),
                            };
                            response
                        }
                        Err(_) => {
                            if let Some(metrics) = &metrics {
                                metrics.task_rejected();
                            }
                            Some(Frame::Error(bytes::Bytes::from_static(
                                b"ERR concurrent task limit reached",
                            )))
                        }
                    };
                    let Some(response) = response else {
                        return Ok(());
                    };
                    response.encode(&mut output);
                }
                Ok(None) => break,
                Err(error) => {
                    return Err(io::Error::new(io::ErrorKind::InvalidData, error));
                }
            }
        }

        decoder.reset_if_empty(MAX_RETAINED_BUFFER_CAPACITY);

        if !output.is_empty() {
            if !write_response(&mut stream, &output, &mut shutdown).await? {
                return Ok(());
            }
            output.clear();
            reset_oversized_empty_buffer(&mut output, WRITE_BUFFER_CAPACITY);
        }

        if close_after_write {
            return Ok(());
        }
    }
}

async fn reject_connection(mut stream: TcpStream) -> io::Result<()> {
    stream
        .write_all(b"-ERR max connections reached\r\n")
        .await?;
    stream.shutdown().await
}

fn is_quit_request(request: &Frame) -> bool {
    let Frame::Array(Some(arguments)) = request else {
        return false;
    };
    if arguments.len() != 1 {
        return false;
    }

    match &arguments[0] {
        Frame::BulkString(Some(command)) | Frame::SimpleString(command) => {
            command.as_ref().eq_ignore_ascii_case(b"QUIT")
        }
        _ => false,
    }
}

async fn await_command_or_disconnect<F>(
    stream: &mut TcpStream,
    decoder: &mut Decoder,
    shutdown: &mut watch::Receiver<bool>,
    execution: F,
) -> io::Result<Option<Frame>>
where
    F: Future<Output = Frame>,
{
    tokio::pin!(execution);

    loop {
        tokio::select! {
            response = &mut execution => return Ok(Some(response)),
            read = stream.read_buf(decoder.buffer_mut()) => {
                let read = read?;
                if read == 0 {
                    return Ok(None);
                }
            }
            changed = shutdown.changed() => {
                if changed.is_err() || *shutdown.borrow_and_update() {
                    return Ok(None);
                }
            }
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

struct TaskPermitGuard {
    _permit: OwnedSemaphorePermit,
    metrics: Option<Arc<MetricsRegistry>>,
}

impl Drop for TaskPermitGuard {
    fn drop(&mut self) {
        if let Some(metrics) = &self.metrics {
            metrics.task_finished();
        }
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

    loop {
        tokio::select! {
            result = writer.flush() => {
                result?;
                return Ok(true);
            }
            changed = shutdown.changed() => {
                if changed.is_err() || *shutdown.borrow_and_update() {
                    return Ok(false);
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::{
        monitor_peer_heartbeat, monitor_peer_heartbeats, probe_peer_once,
        probe_replication_handoff, probe_replication_position_at, probe_replication_position_once,
        serve_heartbeat, serve_replication_handoff, serve_replication_position,
        serve_with_metrics_and_limits, write_response, HeartbeatMembershipUpdate,
        HeartbeatMonitorConfig, RwLock, ServerLimits,
    };
    use crate::{
        cmd::Dispatcher,
        protocol::{Decoder, Frame},
        replication::{
            FailureState, LogEntryKind, LogPosition, NodeId, NodeIdentity, ReplicationLog,
            ReplicationLogEntry,
        },
        storage::ShardedDb,
        CommandExecution, CommandExecutor,
    };
    use bytes::{Bytes, BytesMut};
    use parking_lot::Mutex as ParkingMutex;
    use std::{
        collections::HashMap,
        io,
        pin::Pin,
        sync::{
            atomic::{AtomicBool, AtomicU8, Ordering},
            Mutex,
        },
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

    struct PendingDropExecutor {
        started: Mutex<Option<oneshot::Sender<()>>>,
        dropped: Arc<AtomicBool>,
    }

    struct PendingCompletionExecutor {
        started: Mutex<Option<oneshot::Sender<()>>>,
        release: Mutex<Option<oneshot::Receiver<()>>>,
        completed: Mutex<Option<oneshot::Sender<()>>>,
    }

    struct DropFlag(Arc<AtomicBool>);

    impl Drop for DropFlag {
        fn drop(&mut self) {
            self.0.store(true, Ordering::SeqCst);
        }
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

    impl CommandExecutor for PendingDropExecutor {
        fn execute(&self, _request: Frame) -> CommandExecution<'_> {
            CommandExecution::disconnect_cancellable(async {
                let _drop_flag = DropFlag(Arc::clone(&self.dropped));
                if let Some(started) = self.started.lock().unwrap().take() {
                    let _ = started.send(());
                }
                std::future::pending().await
            })
        }
    }

    impl CommandExecutor for PendingCompletionExecutor {
        fn execute(&self, _request: Frame) -> CommandExecution<'_> {
            let started = self.started.lock().unwrap().take();
            let release = self.release.lock().unwrap().take();
            let completed = self.completed.lock().unwrap().take();
            CommandExecution::pending(async move {
                if let Some(started) = started {
                    let _ = started.send(());
                }
                if let Some(release) = release {
                    let _ = release.await;
                }
                if let Some(completed) = completed {
                    let _ = completed.send(());
                }
                Frame::SimpleString(Bytes::from_static(b"DONE"))
            })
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
        let task = tokio::spawn(serve_with_metrics_and_limits(
            listener,
            executor,
            shutdown_rx,
            None,
            ServerLimits::default(),
        ));
        (addr, shutdown_tx, task)
    }

    async fn read_frame(stream: &mut TcpStream, decoder: &mut Decoder) -> io::Result<Frame> {
        loop {
            if let Some(frame) = decoder
                .decode()
                .map_err(|error| io::Error::new(io::ErrorKind::InvalidData, error))?
            {
                return Ok(frame);
            }
            if stream.read_buf(decoder.buffer_mut()).await? == 0 {
                return Err(io::Error::new(
                    io::ErrorKind::UnexpectedEof,
                    "connection closed before a complete RESP frame arrived",
                ));
            }
        }
    }

    fn command_frame(arguments: &[&[u8]]) -> Frame {
        Frame::Array(Some(
            arguments
                .iter()
                .map(|argument| bulk_frame(argument))
                .collect(),
        ))
    }

    fn bulk_frame(value: &[u8]) -> Frame {
        Frame::BulkString(Some(Bytes::copy_from_slice(value)))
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
    async fn info_build_metadata_has_exact_bulk_framing_in_a_real_dispatcher_pipeline() {
        let database = Arc::new(ShardedDb::new(4).unwrap());
        let executor = Arc::new(Dispatcher::new(database));
        let (addr, shutdown_tx, server_task) = start_server_with_executor(executor).await;
        let mut client = TcpStream::connect(addr).await.unwrap();

        let mut requests = BytesMut::new();
        command_frame(&[b"INFO"]).encode(&mut requests);
        command_frame(&[b"PING"]).encode(&mut requests);
        command_frame(&[b"INFO", b"server"]).encode(&mut requests);
        command_frame(&[b"PING"]).encode(&mut requests);
        client.write_all(&requests).await.unwrap();

        let payload = crate::INFO_SERVER.as_bytes();
        let header = format!("${}\r\n", payload.len());
        let mut expected = BytesMut::new();
        for _ in 0..2 {
            expected.extend_from_slice(header.as_bytes());
            expected.extend_from_slice(payload);
            expected.extend_from_slice(b"\r\n+PONG\r\n");
        }
        let mut received = vec![0; expected.len()];
        timeout(Duration::from_secs(1), client.read_exact(&mut received))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(received, expected.as_ref());

        let mut ping = BytesMut::new();
        command_frame(&[b"PING"]).encode(&mut ping);
        client.write_all(&ping).await.unwrap();
        let mut pong = [0; 7];
        timeout(Duration::from_secs(1), client.read_exact(&mut pong))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(&pong, b"+PONG\r\n");

        shutdown_tx.send(true).unwrap();
        timeout(Duration::from_secs(1), server_task)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
    }

    #[tokio::test]
    async fn info_argument_errors_and_unknown_sections_preserve_the_tcp_connection() {
        let database = Arc::new(ShardedDb::new(4).unwrap());
        let executor = Arc::new(Dispatcher::new(database));
        let (addr, shutdown_tx, server_task) = start_server_with_executor(executor).await;
        let mut client = TcpStream::connect(addr).await.unwrap();
        let mut decoder = Decoder::with_capacity(1024);

        let mut requests = BytesMut::new();
        command_frame(&[b"INFO", b"server", b"extra"]).encode(&mut requests);
        command_frame(&[b"INFO", b"unsupported-section"]).encode(&mut requests);
        command_frame(&[b"PING"]).encode(&mut requests);
        client.write_all(&requests).await.unwrap();

        let error = timeout(
            Duration::from_secs(1),
            read_frame(&mut client, &mut decoder),
        )
        .await
        .unwrap()
        .unwrap();
        assert!(matches!(error, Frame::Error(_)));
        let empty = timeout(
            Duration::from_secs(1),
            read_frame(&mut client, &mut decoder),
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(empty, Frame::BulkString(Some(Bytes::new())));
        let pong = timeout(
            Duration::from_secs(1),
            read_frame(&mut client, &mut decoder),
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(pong, Frame::SimpleString(Bytes::from_static(b"PONG")));

        shutdown_tx.send(true).unwrap();
        timeout(Duration::from_secs(1), server_task)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
    }

    #[tokio::test]
    async fn pipeline_reply_is_flushed_before_blocking_xread() {
        let database = Arc::new(ShardedDb::new(4).unwrap());
        let executor = Arc::new(Dispatcher::new(database));
        let (addr, shutdown_tx, server_task) = start_server_with_executor(executor).await;
        let mut blocking_client = TcpStream::connect(addr).await.unwrap();
        let mut blocking_decoder = Decoder::with_capacity(1024);

        let mut requests = BytesMut::new();
        command_frame(&[b"PING"]).encode(&mut requests);
        command_frame(&[b"XREAD", b"BLOCK", b"0", b"STREAMS", b"events", b"$"])
            .encode(&mut requests);
        blocking_client.write_all(&requests).await.unwrap();

        let ping = timeout(
            Duration::from_secs(1),
            read_frame(&mut blocking_client, &mut blocking_decoder),
        )
        .await
        .expect("PING must be flushed before XREAD blocks")
        .unwrap();
        assert_eq!(ping, Frame::SimpleString(Bytes::from_static(b"PONG")));

        let mut writer = TcpStream::connect(addr).await.unwrap();
        let mut writer_decoder = Decoder::with_capacity(1024);
        let mut xadd = BytesMut::new();
        command_frame(&[b"XADD", b"events", b"1-0", b"kind", b"ready"]).encode(&mut xadd);
        writer.write_all(&xadd).await.unwrap();
        let xadd_response = timeout(
            Duration::from_secs(1),
            read_frame(&mut writer, &mut writer_decoder),
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(
            xadd_response,
            Frame::BulkString(Some(Bytes::from_static(b"1-0")))
        );

        let xread_response = timeout(
            Duration::from_secs(1),
            read_frame(&mut blocking_client, &mut blocking_decoder),
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(
            xread_response,
            Frame::Array(Some(vec![Frame::Array(Some(vec![
                bulk_frame(b"events"),
                Frame::Array(Some(vec![Frame::Array(Some(vec![
                    bulk_frame(b"1-0"),
                    Frame::Array(Some(vec![bulk_frame(b"kind"), bulk_frame(b"ready")])),
                ]))]))
            ]))]))
        );

        shutdown_tx.send(true).unwrap();
        timeout(Duration::from_secs(1), server_task)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
    }

    #[tokio::test]
    async fn quit_returns_ok_then_closes_the_connection() {
        let (addr, shutdown_tx, server_task) = start_server().await;
        let mut client = TcpStream::connect(addr).await.unwrap();
        let mut requests = BytesMut::new();
        Frame::Array(Some(vec![Frame::BulkString(Some(Bytes::from_static(
            b"QUIT",
        )))]))
        .encode(&mut requests);
        Frame::Array(Some(vec![Frame::BulkString(Some(Bytes::from_static(
            b"PING",
        )))]))
        .encode(&mut requests);
        client.write_all(&requests).await.unwrap();

        let mut response = [0; 5];
        timeout(Duration::from_secs(1), client.read_exact(&mut response))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(&response, b"+OK\r\n");

        let mut byte = [0; 1];
        assert_eq!(
            timeout(Duration::from_secs(1), client.read(&mut byte))
                .await
                .unwrap()
                .unwrap(),
            0,
            "QUIT must close the connection after its response"
        );

        shutdown_tx.send(true).unwrap();
        timeout(Duration::from_secs(1), server_task)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
    }

    #[tokio::test]
    async fn binary_unknown_command_error_does_not_inject_pipeline_responses() {
        let database = Arc::new(ShardedDb::new(64).unwrap());
        let executor = Arc::new(Dispatcher::new(database));
        let (addr, shutdown_tx, server_task) = start_server_with_executor(executor).await;
        let mut client = TcpStream::connect(addr).await.unwrap();
        let mut decoder = Decoder::with_capacity(1024);
        let mut requests = BytesMut::new();
        command_frame(&[b"bad\r\n+INJECTED\r\n\0tail"]).encode(&mut requests);
        command_frame(&[b"PING"]).encode(&mut requests);
        client.write_all(&requests).await.unwrap();

        let error = timeout(
            Duration::from_secs(5),
            read_frame(&mut client, &mut decoder),
        )
        .await
        .unwrap()
        .unwrap();
        let Frame::Error(message) = error else {
            panic!("unknown command must return an error");
        };
        assert!(message.starts_with(b"ERR unknown command "));
        assert!(!message.contains(&b'\r'));
        assert!(!message.contains(&b'\n'));
        let pong = timeout(
            Duration::from_secs(5),
            read_frame(&mut client, &mut decoder),
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(pong, Frame::SimpleString(Bytes::from_static(b"PONG")));

        shutdown_tx.send(true).unwrap();
        timeout(Duration::from_secs(5), server_task)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
    }

    #[tokio::test]
    async fn invalid_quit_and_client_metadata_acks_keep_the_connection_open() {
        let database = Arc::new(ShardedDb::new(64).unwrap());
        let executor = Arc::new(Dispatcher::new(database));
        let (addr, shutdown_tx, server_task) = start_server_with_executor(executor).await;
        let mut client = TcpStream::connect(addr).await.unwrap();
        let mut decoder = Decoder::with_capacity(1024);
        let mut requests = BytesMut::new();
        for request in [
            command_frame(&[b"CLIENT", b"SETNAME", b"compat-client"]),
            command_frame(&[b"CLIENT", b"SETINFO", b"LIB-NAME", b"compat-matrix"]),
            command_frame(&[b"QUIT", b"extra"]),
            command_frame(&[b"PING"]),
        ] {
            request.encode(&mut requests);
        }
        client.write_all(&requests).await.unwrap();

        for expected in [
            Frame::SimpleString(Bytes::from_static(b"OK")),
            Frame::SimpleString(Bytes::from_static(b"OK")),
            Frame::Error(Bytes::from_static(
                b"ERR wrong number of arguments for 'quit' command",
            )),
            Frame::SimpleString(Bytes::from_static(b"PONG")),
        ] {
            let received = timeout(
                Duration::from_secs(5),
                read_frame(&mut client, &mut decoder),
            )
            .await
            .unwrap()
            .unwrap();
            assert_eq!(received, expected);
        }

        shutdown_tx.send(true).unwrap();
        timeout(Duration::from_secs(5), server_task)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
    }

    #[tokio::test]
    async fn peer_fin_cancels_a_pending_command_future() {
        let (started_tx, started_rx) = oneshot::channel();
        let dropped = Arc::new(AtomicBool::new(false));
        let executor = Arc::new(PendingDropExecutor {
            started: Mutex::new(Some(started_tx)),
            dropped: Arc::clone(&dropped),
        });
        let (addr, shutdown_tx, server_task) = start_server_with_executor(executor).await;
        let mut client = TcpStream::connect(addr).await.unwrap();
        let mut request = BytesMut::new();
        Frame::BulkString(Some(Bytes::from_static(b"wait"))).encode(&mut request);
        client.write_all(&request).await.unwrap();
        timeout(Duration::from_secs(1), started_rx)
            .await
            .unwrap()
            .unwrap();

        let mut later_request = BytesMut::new();
        Frame::BulkString(Some(Bytes::from_static(b"later"))).encode(&mut later_request);
        client.write_all(&later_request).await.unwrap();
        client.shutdown().await.unwrap();
        let mut byte = [0; 1];
        assert_eq!(
            timeout(Duration::from_secs(1), client.read(&mut byte))
                .await
                .unwrap()
                .unwrap(),
            0,
            "the connection should close when the peer sends FIN"
        );
        assert!(dropped.load(Ordering::SeqCst));

        shutdown_tx.send(true).unwrap();
        timeout(Duration::from_secs(1), server_task)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
    }

    #[tokio::test]
    async fn peer_fin_does_not_cancel_an_ordinary_pending_command() {
        let (started_tx, started_rx) = oneshot::channel();
        let (release_tx, release_rx) = oneshot::channel();
        let (completed_tx, mut completed_rx) = oneshot::channel();
        let executor = Arc::new(PendingCompletionExecutor {
            started: Mutex::new(Some(started_tx)),
            release: Mutex::new(Some(release_rx)),
            completed: Mutex::new(Some(completed_tx)),
        });
        let (addr, shutdown_tx, server_task) = start_server_with_executor(executor).await;
        let mut client = TcpStream::connect(addr).await.unwrap();
        let mut request = BytesMut::new();
        Frame::BulkString(Some(Bytes::from_static(b"write"))).encode(&mut request);
        client.write_all(&request).await.unwrap();
        timeout(Duration::from_secs(1), started_rx)
            .await
            .unwrap()
            .unwrap();

        client.shutdown().await.unwrap();
        assert!(timeout(Duration::from_millis(50), &mut completed_rx)
            .await
            .is_err());
        release_tx.send(()).unwrap();
        timeout(Duration::from_secs(1), completed_rx)
            .await
            .unwrap()
            .unwrap();

        let mut response = [0; 7];
        timeout(Duration::from_secs(1), client.read_exact(&mut response))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(&response, b"+DONE\r\n");

        let mut byte = [0; 1];
        assert_eq!(
            timeout(Duration::from_secs(1), client.read(&mut byte))
                .await
                .unwrap()
                .unwrap(),
            0
        );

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

    fn heartbeat_identity(cluster: u8, node: u8) -> NodeIdentity {
        NodeIdentity {
            cluster_id: NodeId::from_bytes([cluster; 16]),
            node_id: NodeId::from_bytes([node; 16]),
            incarnation: 1,
        }
    }

    #[tokio::test]
    async fn heartbeat_probe_round_trips_over_dedicated_listener() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let server_identity = heartbeat_identity(7, 2);
        let client_identity = heartbeat_identity(7, 1);
        let (shutdown_tx, shutdown_rx) = watch::channel(false);
        let task = tokio::spawn(serve_heartbeat(listener, server_identity, shutdown_rx));

        let observed = probe_peer_once(
            address,
            client_identity,
            server_identity.node_id,
            Duration::from_secs(1),
        )
        .await
        .unwrap();
        assert_eq!(observed, server_identity);

        shutdown_tx.send(true).unwrap();
        timeout(Duration::from_secs(1), task)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
    }

    #[tokio::test]
    async fn heartbeat_probe_rejects_wrong_peer_identity() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let server_identity = heartbeat_identity(8, 2);
        let client_identity = heartbeat_identity(8, 1);
        let (shutdown_tx, shutdown_rx) = watch::channel(false);
        let task = tokio::spawn(serve_heartbeat(listener, server_identity, shutdown_rx));

        let error = probe_peer_once(
            address,
            client_identity,
            NodeId::from_bytes([9; 16]),
            Duration::from_secs(1),
        )
        .await
        .unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::InvalidData);

        shutdown_tx.send(true).unwrap();
        timeout(Duration::from_secs(1), task)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
    }

    #[tokio::test]
    async fn replication_position_probe_round_trips_over_dedicated_listener() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let server_identity = heartbeat_identity(11, 2);
        let client_identity = heartbeat_identity(11, 1);
        let position = Arc::new(RwLock::new(Some(LogPosition::new(3, 12))));
        let (shutdown_tx, shutdown_rx) = watch::channel(false);
        let task = tokio::spawn(serve_replication_position(
            listener,
            server_identity,
            Arc::clone(&position),
            shutdown_rx,
        ));

        let observed = probe_replication_position_at(
            address,
            client_identity,
            Some(LogPosition::new(3, 10)),
            server_identity.node_id,
            Duration::from_secs(1),
        )
        .await
        .unwrap();
        assert_eq!(observed.identity(), server_identity);
        assert_eq!(observed.position(), Some(LogPosition::new(3, 12)));

        shutdown_tx.send(true).unwrap();
        timeout(Duration::from_secs(1), task)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
    }

    #[tokio::test]
    async fn replication_position_probe_rejects_wrong_cluster_and_peer() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let server_identity = heartbeat_identity(12, 2);
        let client_identity = heartbeat_identity(13, 1);
        let position = Arc::new(RwLock::new(None));
        let (shutdown_tx, shutdown_rx) = watch::channel(false);
        let task = tokio::spawn(serve_replication_position(
            listener,
            server_identity,
            Arc::clone(&position),
            shutdown_rx,
        ));

        assert!(probe_replication_position_once(
            address,
            client_identity,
            server_identity.node_id,
            Duration::from_secs(1),
        )
        .await
        .is_err());
        assert_eq!(
            probe_replication_position_once(
                address,
                server_identity,
                NodeId::from_bytes([9; 16]),
                Duration::from_secs(1),
            )
            .await
            .unwrap_err()
            .kind(),
            io::ErrorKind::InvalidData
        );

        shutdown_tx.send(true).unwrap();
        timeout(Duration::from_secs(1), task)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
    }

    #[tokio::test]
    async fn replication_handoff_probe_round_trips_verified_suffix() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let server_identity = heartbeat_identity(14, 2);
        let client_identity = heartbeat_identity(14, 1);
        let mut log = ReplicationLog::for_leader(server_identity.node_id);
        for index in 1..=3 {
            log.append(ReplicationLogEntry::new(
                LogPosition::new(2, index),
                server_identity.node_id,
                LogEntryKind::Command,
                Bytes::from(format!("SET handoff:{index} {index}")),
            ))
            .unwrap();
        }
        let log = Arc::new(ParkingMutex::new(log));
        let (shutdown_tx, shutdown_rx) = watch::channel(false);
        let task = tokio::spawn(serve_replication_handoff(
            listener,
            server_identity,
            Arc::clone(&log),
            shutdown_rx,
        ));

        let (observed, entries) = probe_replication_handoff(
            address,
            client_identity,
            server_identity.node_id,
            Some(LogPosition::new(2, 1)),
            Duration::from_secs(1),
        )
        .await
        .unwrap();
        assert_eq!(observed.position(), Some(LogPosition::new(2, 3)));
        assert_eq!(entries.len(), 2);
        assert_eq!(entries[0].position, LogPosition::new(2, 2));
        assert_eq!(entries[1].position, LogPosition::new(2, 3));

        shutdown_tx.send(true).unwrap();
        timeout(Duration::from_secs(1), task)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
    }

    #[tokio::test]
    async fn replication_handoff_probe_rejects_wrong_identity() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let server_identity = heartbeat_identity(15, 2);
        let client_identity = heartbeat_identity(16, 1);
        let log = Arc::new(ParkingMutex::new(ReplicationLog::for_leader(
            server_identity.node_id,
        )));
        let (shutdown_tx, shutdown_rx) = watch::channel(false);
        let task = tokio::spawn(serve_replication_handoff(
            listener,
            server_identity,
            log,
            shutdown_rx,
        ));

        let error = probe_replication_handoff(
            address,
            client_identity,
            server_identity.node_id,
            None,
            Duration::from_secs(1),
        )
        .await
        .unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::InvalidData);

        shutdown_tx.send(true).unwrap();
        timeout(Duration::from_secs(1), task)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
    }

    #[tokio::test]
    async fn heartbeat_monitor_transitions_from_alive_to_down() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let server_identity = heartbeat_identity(9, 2);
        let client_identity = heartbeat_identity(9, 1);
        let (server_shutdown_tx, server_shutdown_rx) = watch::channel(false);
        let server_task = tokio::spawn(serve_heartbeat(
            listener,
            server_identity,
            server_shutdown_rx,
        ));
        let state = Arc::new(AtomicU8::new(1));
        let (monitor_shutdown_tx, monitor_shutdown_rx) = watch::channel(false);
        let monitor_task = tokio::spawn(monitor_peer_heartbeat(
            client_identity,
            address,
            server_identity.node_id,
            Arc::clone(&state),
            HeartbeatMonitorConfig {
                interval: Duration::from_millis(10),
                suspect_after: Duration::from_millis(20),
                down_after: Duration::from_millis(60),
            },
            monitor_shutdown_rx,
        ));

        timeout(Duration::from_secs(1), async {
            loop {
                if state.load(Ordering::Relaxed) == 0 {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap();

        server_shutdown_tx.send(true).unwrap();
        timeout(Duration::from_secs(1), server_task)
            .await
            .unwrap()
            .unwrap()
            .unwrap();

        timeout(Duration::from_secs(1), async {
            loop {
                if state.load(Ordering::Relaxed) == 2 {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap();

        monitor_shutdown_tx.send(true).unwrap();
        timeout(Duration::from_secs(1), monitor_task)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
    }

    #[tokio::test]
    async fn heartbeat_monitors_isolate_peer_failure_and_recover() {
        let listener_a = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let listener_b = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address_a = listener_a.local_addr().unwrap();
        let address_b = listener_b.local_addr().unwrap();
        let peer_a = heartbeat_identity(10, 2);
        let peer_b = heartbeat_identity(10, 3);
        let local = heartbeat_identity(10, 1);
        let (shutdown_a_tx, shutdown_a_rx) = watch::channel(false);
        let (shutdown_b_tx, shutdown_b_rx) = watch::channel(false);
        let task_a = tokio::spawn(serve_heartbeat(listener_a, peer_a, shutdown_a_rx));
        let task_b = tokio::spawn(serve_heartbeat(listener_b, peer_b, shutdown_b_rx));
        let aggregate = Arc::new(AtomicU8::new(1));
        let updates = Arc::new(Mutex::new(HashMap::new()));
        let callback_updates = Arc::clone(&updates);
        let callback: HeartbeatMembershipUpdate = Arc::new(move |node_id, state| {
            callback_updates.lock().unwrap().insert(node_id, state);
        });
        let (monitor_shutdown_tx, monitor_shutdown_rx) = watch::channel(false);
        let monitor_task = tokio::spawn(monitor_peer_heartbeats(
            local,
            vec![(address_a, peer_a.node_id), (address_b, peer_b.node_id)],
            Arc::clone(&aggregate),
            HeartbeatMonitorConfig {
                interval: Duration::from_millis(10),
                suspect_after: Duration::from_millis(20),
                down_after: Duration::from_millis(60),
            },
            monitor_shutdown_rx,
            Some(callback),
        ));

        timeout(Duration::from_secs(1), async {
            loop {
                let ready = {
                    let updates = updates.lock().unwrap();
                    updates.get(&peer_a.node_id) == Some(&FailureState::Alive)
                        && updates.get(&peer_b.node_id) == Some(&FailureState::Alive)
                };
                if ready {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap();
        assert_eq!(aggregate.load(Ordering::Relaxed), 0);

        shutdown_b_tx.send(true).unwrap();
        timeout(Duration::from_secs(1), task_b)
            .await
            .unwrap()
            .unwrap()
            .unwrap();

        timeout(Duration::from_secs(1), async {
            loop {
                let ready = {
                    let updates = updates.lock().unwrap();
                    updates.get(&peer_b.node_id) == Some(&FailureState::Down)
                        && updates.get(&peer_a.node_id) == Some(&FailureState::Alive)
                };
                if ready {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap();
        assert_eq!(aggregate.load(Ordering::Relaxed), 2);

        let listener_b = TcpListener::bind(address_b).await.unwrap();
        let (restart_b_tx, restart_b_rx) = watch::channel(false);
        let restart_b_task = tokio::spawn(serve_heartbeat(listener_b, peer_b, restart_b_rx));
        timeout(Duration::from_secs(1), async {
            loop {
                let ready = {
                    let updates = updates.lock().unwrap();
                    updates.get(&peer_b.node_id) == Some(&FailureState::Alive)
                };
                if ready {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap();
        assert_eq!(aggregate.load(Ordering::Relaxed), 0);

        shutdown_a_tx.send(true).unwrap();
        restart_b_tx.send(true).unwrap();
        monitor_shutdown_tx.send(true).unwrap();
        timeout(Duration::from_secs(1), task_a)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        timeout(Duration::from_secs(1), restart_b_task)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        timeout(Duration::from_secs(1), monitor_task)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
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
