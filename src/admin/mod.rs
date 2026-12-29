use std::{
    fmt::Write as _,
    io,
    net::SocketAddr,
    sync::Arc,
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

use axum::{
    body::Body,
    extract::{OriginalUri, Path, Query, State},
    http::{header, HeaderMap, HeaderValue, StatusCode},
    response::{IntoResponse, Response},
    routing::{get, post},
    Json, Router,
};
use bytes::Bytes;
use parking_lot::Mutex;
use rust_embed::RustEmbed;
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};
use tokio::{net::TcpListener, sync::watch};

use crate::{
    cmd::Dispatcher,
    metrics::{MetricsRegistry, ShardSnapshot},
    namespace::{is_system_key, parse_namespace},
    persistence::AofRecoveryState,
    protocol::Frame,
    storage::{DataValue, KeyScanPage, KeySnapshot, ShardedDb},
    CommandExecutor,
};

#[derive(RustEmbed)]
#[folder = "web/dist/"]
struct WebAssets;

const GATEWAY_MAX_CONTEXT_IDENTIFIER_BYTES: usize = 256;
const GATEWAY_MAX_MESSAGE_CONTENT_BYTES: usize = 64 * 1024;

#[derive(Clone)]
pub struct AdminState {
    database: Arc<ShardedDb>,
    dispatcher: Arc<Dispatcher>,
    metrics: Arc<MetricsRegistry>,
    aof_enabled: bool,
    qps: Arc<Mutex<QpsSample>>,
}

struct QpsSample {
    sampled_at: Instant,
    total_commands: u64,
}

impl AdminState {
    pub fn new(
        database: Arc<ShardedDb>,
        dispatcher: Arc<Dispatcher>,
        metrics: Arc<MetricsRegistry>,
        aof_enabled: bool,
    ) -> Self {
        Self {
            database,
            dispatcher,
            metrics,
            aof_enabled,
            qps: Arc::new(Mutex::new(QpsSample {
                sampled_at: Instant::now(),
                total_commands: 0,
            })),
        }
    }
}

pub async fn run(
    addr: SocketAddr,
    state: AdminState,
    shutdown: watch::Receiver<bool>,
) -> std::io::Result<()> {
    validate_admin_addr(addr)?;
    let listener = TcpListener::bind(addr).await?;
    axum::serve(listener, router(state))
        .with_graceful_shutdown(wait_for_shutdown(shutdown))
        .await
}

fn validate_admin_addr(addr: SocketAddr) -> io::Result<()> {
    if addr.ip().is_loopback() {
        return Ok(());
    }

    Err(io::Error::new(
        io::ErrorKind::InvalidInput,
        "admin API only supports loopback addresses",
    ))
}

fn router(state: AdminState) -> Router {
    Router::new()
        .route("/healthz", get(gateway_healthz))
        .route("/readyz", get(gateway_readyz))
        .route(
            "/v1/context/sessions/{session_key}/messages",
            post(gateway_append_message),
        )
        .route(
            "/v1/context/sessions/{session_key}/window",
            get(gateway_context_window),
        )
        .route("/v1/agent/leases", post(gateway_acquire_lease))
        .route(
            "/v1/agent/idempotency/{request_id}",
            get(gateway_get_idempotency).post(gateway_start_idempotency),
        )
        .route("/api/overview", get(get_overview))
        .route("/api/metrics", get(get_metrics))
        .route("/metrics", get(get_prometheus_metrics))
        .route("/api/keys", get(list_keys))
        .route(
            "/api/keys/{key}",
            get(get_key).put(put_key).delete(delete_key),
        )
        .route("/api/exec", post(execute_command))
        .route("/api/slowlog", get(get_slowlog))
        .fallback(get(serve_asset))
        .with_state(state)
}

#[derive(Serialize)]
struct GatewayHealthResponse {
    status: &'static str,
}

async fn gateway_healthz() -> Json<GatewayHealthResponse> {
    Json(GatewayHealthResponse { status: "ok" })
}

async fn gateway_readyz(
    State(state): State<AdminState>,
) -> Result<Json<GatewayHealthResponse>, ApiError> {
    if state.dispatcher.aof_recovery_status().state != AofRecoveryState::Ready {
        return Err(ApiError::new(
            StatusCode::SERVICE_UNAVAILABLE,
            "rudis recovery is not ready",
        ));
    }
    Ok(Json(GatewayHealthResponse { status: "ready" }))
}

#[derive(Serialize)]
struct GatewayResponse {
    request_id: String,
    trace_id: String,
    ok: bool,
    result: Value,
    #[serde(skip_serializing_if = "Option::is_none")]
    error: Option<String>,
}

fn gateway_request_ids(headers: &HeaderMap) -> (String, String) {
    let request_id = headers
        .get("x-request-id")
        .and_then(|value| value.to_str().ok())
        .filter(|value| !value.is_empty() && value.len() <= GATEWAY_MAX_CONTEXT_IDENTIFIER_BYTES)
        .map(ToOwned::to_owned)
        .unwrap_or_else(|| format!("rudis-{}", unix_time_ms()));
    let trace_id = headers
        .get("x-trace-id")
        .and_then(|value| value.to_str().ok())
        .filter(|value| !value.is_empty() && value.len() <= GATEWAY_MAX_CONTEXT_IDENTIFIER_BYTES)
        .map(ToOwned::to_owned)
        .unwrap_or_else(|| request_id.clone());
    (request_id, trace_id)
}

fn gateway_frame_value(frame: &Frame) -> Value {
    match frame {
        Frame::SimpleString(value) => Value::String(String::from_utf8_lossy(value).into_owned()),
        Frame::Error(value) => Value::String(String::from_utf8_lossy(value).into_owned()),
        Frame::Integer(value) => Value::Number((*value).into()),
        Frame::BulkString(Some(value)) => {
            Value::String(String::from_utf8_lossy(value).into_owned())
        }
        Frame::BulkString(None) => Value::Null,
        Frame::Array(Some(values)) => {
            Value::Array(values.iter().map(gateway_frame_value).collect())
        }
        Frame::Array(None) => Value::Null,
    }
}

async fn gateway_execute(
    state: &AdminState,
    headers: &HeaderMap,
    arguments: Vec<Bytes>,
) -> Json<GatewayResponse> {
    let (request_id, trace_id) = gateway_request_ids(headers);
    let response = state.dispatcher.execute(command_frame(arguments)).await;
    let (ok, error) = match &response {
        Frame::Error(message) => (false, Some(String::from_utf8_lossy(message).into_owned())),
        _ => (true, None),
    };
    Json(GatewayResponse {
        request_id,
        trace_id,
        ok,
        result: gateway_frame_value(&response),
        error,
    })
}

#[derive(Deserialize)]
struct GatewayMessageRequest {
    message_id: String,
    role: String,
    content: String,
    token_count: u64,
    #[serde(default = "default_gateway_importance")]
    importance: f64,
    #[serde(default)]
    ttl_seconds: u64,
    #[serde(default)]
    evidence_ids: Vec<String>,
    #[serde(default)]
    metadata: String,
}

fn default_gateway_importance() -> f64 {
    0.5
}

async fn gateway_append_message(
    State(state): State<AdminState>,
    Path(session_key): Path<String>,
    headers: HeaderMap,
    Json(request): Json<GatewayMessageRequest>,
) -> Result<Json<GatewayResponse>, ApiError> {
    validate_gateway_namespace(&session_key)?;
    if request.content.len() > GATEWAY_MAX_MESSAGE_CONTENT_BYTES {
        return Err(ApiError::unprocessable("content exceeds the context limit"));
    }
    if request.message_id.is_empty()
        || request.message_id.len() > GATEWAY_MAX_CONTEXT_IDENTIFIER_BYTES
    {
        return Err(ApiError::bad_request(
            "message_id is outside the supported range",
        ));
    }
    if request.role.is_empty() || request.role.len() > GATEWAY_MAX_CONTEXT_IDENTIFIER_BYTES {
        return Err(ApiError::bad_request("role is outside the supported range"));
    }
    if request.evidence_ids.len() > 64
        || request
            .evidence_ids
            .iter()
            .any(|value| value.is_empty() || value.len() > GATEWAY_MAX_CONTEXT_IDENTIFIER_BYTES)
    {
        return Err(ApiError::bad_request(
            "evidence_ids exceed the supported range",
        ));
    }
    if !request.importance.is_finite() || !(0.0..=1.0).contains(&request.importance) {
        return Err(ApiError::bad_request("importance must be between 0 and 1"));
    }
    let evidence_ids = request.evidence_ids.join(",");
    let arguments = vec![
        Bytes::from_static(b"AI.MSG.ADD"),
        Bytes::from(session_key),
        Bytes::from(request.message_id),
        Bytes::from(request.role),
        Bytes::from(request.content),
        Bytes::from(request.token_count.to_string()),
        Bytes::from(request.importance.to_string()),
        Bytes::from(request.ttl_seconds.to_string()),
        Bytes::from(evidence_ids),
        Bytes::from(request.metadata),
    ];
    Ok(gateway_execute(&state, &headers, arguments).await)
}

#[derive(Deserialize)]
struct GatewayWindowQuery {
    max_tokens: u64,
    #[serde(default = "default_gateway_strategy")]
    strategy: String,
}

fn default_gateway_strategy() -> String {
    "recent".to_owned()
}

async fn gateway_context_window(
    State(state): State<AdminState>,
    Path(session_key): Path<String>,
    headers: HeaderMap,
    Query(query): Query<GatewayWindowQuery>,
) -> Result<Json<GatewayResponse>, ApiError> {
    validate_gateway_namespace(&session_key)?;
    if query.max_tokens == 0 || query.max_tokens > 1_000_000 {
        return Err(ApiError::bad_request(
            "max_tokens is outside the supported range",
        ));
    }
    if !query.strategy.eq_ignore_ascii_case("recent")
        && !query.strategy.eq_ignore_ascii_case("summary_recent")
    {
        return Err(ApiError::bad_request(
            "strategy must be recent or summary_recent",
        ));
    }
    Ok(gateway_execute(
        &state,
        &headers,
        vec![
            Bytes::from_static(b"AI.MSG.WINDOW"),
            Bytes::from(session_key),
            Bytes::from(query.max_tokens.to_string()),
            Bytes::from(query.strategy),
        ],
    )
    .await)
}

#[derive(Deserialize)]
struct GatewayLeaseRequest {
    resource: String,
    owner: String,
    ttl_seconds: u64,
}

async fn gateway_acquire_lease(
    State(state): State<AdminState>,
    headers: HeaderMap,
    Json(request): Json<GatewayLeaseRequest>,
) -> Result<Json<GatewayResponse>, ApiError> {
    validate_gateway_namespace(&request.resource)?;
    if request.owner.is_empty() || request.owner.len() > GATEWAY_MAX_CONTEXT_IDENTIFIER_BYTES {
        return Err(ApiError::bad_request(
            "owner is outside the supported range",
        ));
    }
    if request.ttl_seconds == 0 {
        return Err(ApiError::bad_request("ttl_seconds must be positive"));
    }
    Ok(gateway_execute(
        &state,
        &headers,
        vec![
            Bytes::from_static(b"AI.LEASE.ACQUIRE"),
            Bytes::from(request.resource),
            Bytes::from(request.owner),
            Bytes::from(request.ttl_seconds.to_string()),
        ],
    )
    .await)
}

#[derive(Deserialize)]
struct GatewayIdempotencyRequest {
    fingerprint: String,
    ttl_seconds: u64,
}

async fn gateway_start_idempotency(
    State(state): State<AdminState>,
    Path(request_id): Path<String>,
    headers: HeaderMap,
    Json(request): Json<GatewayIdempotencyRequest>,
) -> Result<Json<GatewayResponse>, ApiError> {
    validate_gateway_identifier(&request_id, "request_id")?;
    validate_gateway_identifier(&request.fingerprint, "fingerprint")?;
    if request.ttl_seconds == 0 {
        return Err(ApiError::bad_request("ttl_seconds must be positive"));
    }
    Ok(gateway_execute(
        &state,
        &headers,
        vec![
            Bytes::from_static(b"AI.IDEMPOTENCY.START"),
            Bytes::from(request_id),
            Bytes::from(request.fingerprint),
            Bytes::from(request.ttl_seconds.to_string()),
        ],
    )
    .await)
}

async fn gateway_get_idempotency(
    State(state): State<AdminState>,
    Path(request_id): Path<String>,
    headers: HeaderMap,
) -> Result<Json<GatewayResponse>, ApiError> {
    validate_gateway_identifier(&request_id, "request_id")?;
    Ok(gateway_execute(
        &state,
        &headers,
        vec![
            Bytes::from_static(b"AI.IDEMPOTENCY.GET"),
            Bytes::from(request_id),
        ],
    )
    .await)
}

fn validate_gateway_namespace(value: &str) -> Result<(), ApiError> {
    parse_namespace(value.as_bytes())
        .map(|_| ())
        .map_err(|error| ApiError::bad_request(format!("invalid namespace: {error}")))
}

fn validate_gateway_identifier(value: &str, name: &str) -> Result<(), ApiError> {
    if value.is_empty() || value.len() > GATEWAY_MAX_CONTEXT_IDENTIFIER_BYTES {
        return Err(ApiError::bad_request(format!(
            "{name} is outside the supported range"
        )));
    }
    Ok(())
}

#[derive(Serialize)]
struct OverviewResponse {
    #[serde(flatten)]
    build: crate::BuildInfo,
    aof_enabled: bool,
    aof_file_size_bytes: u64,
    aof_rewriting: bool,
    last_aof_rewrite_duration_ms: Option<u64>,
    aof_recovery_state: &'static str,
    aof_checkpoint_file_size_bytes: Option<u64>,
    aof_checkpoint_frame_count: Option<u64>,
    aof_replay_file_size_bytes: Option<u64>,
    aof_replay_valid_bytes: Option<u64>,
    aof_replay_frame_count: Option<u64>,
    aof_replay_repaired_tail_bytes: Option<u64>,
}

async fn get_overview(State(state): State<AdminState>) -> Json<OverviewResponse> {
    let aof = state.dispatcher.aof_rewrite_status();
    let recovery = state.dispatcher.aof_recovery_status();
    Json(OverviewResponse {
        build: crate::BUILD_INFO,
        aof_enabled: aof.enabled,
        aof_file_size_bytes: aof.file_size_bytes,
        aof_rewriting: aof.rewriting,
        last_aof_rewrite_duration_ms: aof.last_rewrite_duration_ms,
        aof_recovery_state: recovery_state_name(recovery.state),
        aof_checkpoint_file_size_bytes: recovery
            .last_checkpoint
            .map(|checkpoint| checkpoint.file_size_bytes),
        aof_checkpoint_frame_count: recovery
            .last_checkpoint
            .map(|checkpoint| checkpoint.frame_count),
        aof_replay_file_size_bytes: recovery.last_replay.map(|replay| replay.file_size_bytes),
        aof_replay_valid_bytes: recovery.last_replay.map(|replay| replay.valid_bytes),
        aof_replay_frame_count: recovery.last_replay.map(|replay| replay.frame_count as u64),
        aof_replay_repaired_tail_bytes: recovery
            .last_replay
            .map(|replay| replay.repaired_tail_bytes),
    })
}

fn recovery_state_name(state: AofRecoveryState) -> &'static str {
    match state {
        AofRecoveryState::Ready => "ready",
        AofRecoveryState::Checkpointing => "checkpointing",
        AofRecoveryState::Rewriting => "rewriting",
    }
}

async fn wait_for_shutdown(mut shutdown: watch::Receiver<bool>) {
    loop {
        if *shutdown.borrow_and_update() {
            break;
        }
        if shutdown.changed().await.is_err() {
            break;
        }
    }
}

#[derive(Serialize)]
struct MetricsResponse {
    qps: f64,
    total_commands: u64,
    memory_bytes: u64,
    keyspace_hits: u64,
    keyspace_misses: u64,
    hit_rate: f64,
    active_connections: u64,
    connection_rejections: u64,
    active_tasks: u64,
    task_rejections: u64,
    max_active_tasks: u64,
    event_buffer_capacity: u64,
    event_buffer_len: u64,
    event_buffer_pushed: u64,
    event_buffer_dropped: u64,
    namespace_resources: Vec<NamespaceResourceResponse>,
    aof_enabled: bool,
    aof_status: &'static str,
    aof_recovery_state: &'static str,
    aof_checkpoint_file_size_bytes: u64,
    aof_checkpoint_frame_count: u64,
    aof_replay_file_size_bytes: u64,
    aof_replay_valid_bytes: u64,
    aof_replay_frame_count: u64,
    aof_replay_repaired_tail_bytes: u64,
    shards: Vec<ShardMetricsResponse>,
}

#[derive(Serialize)]
struct ShardMetricsResponse {
    index: usize,
    keys: u64,
    memory_bytes: u64,
}

#[derive(Serialize)]
struct NamespaceResourceResponse {
    namespace_hash: u64,
    namespace: String,
    keys: u64,
    memory_bytes: u64,
}

const NAMESPACE_SAMPLE_LIMIT: usize = 64;
const NAMESPACE_SCAN_PAGE_LIMIT: usize = 200;
const NAMESPACE_SCAN_PAGES: usize = 4;

fn refresh_namespace_resources(state: &AdminState) {
    state.metrics.clear_namespace_resources();
    let mut aggregates: Vec<(Vec<u8>, u64, u64)> = Vec::new();
    let mut cursor = 0;
    for _ in 0..NAMESPACE_SCAN_PAGES {
        let page = state
            .database
            .scan_keys(cursor, Some(b"ai:*"), None, NAMESPACE_SCAN_PAGE_LIMIT);
        for summary in page.keys {
            let Some(namespace) = namespace_resource_prefix(summary.key.as_ref()) else {
                continue;
            };
            if let Some((_, keys, memory_bytes)) = aggregates
                .iter_mut()
                .find(|(name, _, _)| name.as_slice() == namespace)
            {
                *keys = keys.saturating_add(1);
                *memory_bytes = memory_bytes.saturating_add(summary.size_bytes as u64);
            } else if aggregates.len() < NAMESPACE_SAMPLE_LIMIT {
                aggregates.push((namespace.to_vec(), 1, summary.size_bytes as u64));
            }
        }
        cursor = page.next_cursor;
        if cursor == 0 || aggregates.len() >= NAMESPACE_SAMPLE_LIMIT {
            break;
        }
    }
    for (namespace, keys, memory_bytes) in aggregates {
        let _ = state
            .metrics
            .record_namespace_resource(&namespace, keys, memory_bytes);
    }
}

fn namespace_resource_prefix(key: &[u8]) -> Option<&[u8]> {
    let mut separators = key
        .iter()
        .enumerate()
        .filter_map(|(index, byte)| (*byte == b':').then_some(index));
    let first = separators.next()?;
    let second = separators.next()?;
    let prefix_end = separators.next().unwrap_or(key.len());
    (first == 2 && second > first + 1 && prefix_end > second + 1).then_some(&key[..prefix_end])
}

async fn get_metrics(State(state): State<AdminState>) -> Json<MetricsResponse> {
    let snapshots = state
        .database
        .shard_snapshots()
        .into_iter()
        .map(|shard| ShardSnapshot {
            keys: u64::try_from(shard.keys).unwrap_or(u64::MAX),
            memory_bytes: u64::try_from(shard.memory_bytes).unwrap_or(u64::MAX),
        })
        .collect::<Vec<_>>();
    state.metrics.update_shards(&snapshots);
    refresh_namespace_resources(&state);

    let total_commands = state.metrics.total_commands();
    let qps = {
        let now = Instant::now();
        let mut sample = state.qps.lock();
        let elapsed = now.duration_since(sample.sampled_at).as_secs_f64();
        let qps = if elapsed > 0.0 {
            total_commands.saturating_sub(sample.total_commands) as f64 / elapsed
        } else {
            0.0
        };
        sample.sampled_at = now;
        sample.total_commands = total_commands;
        qps
    };

    let keyspace_hits = state.metrics.keyspace_hits();
    let keyspace_misses = state.metrics.keyspace_misses();
    let keyspace_total = keyspace_hits.saturating_add(keyspace_misses);
    let shards = state
        .metrics
        .shard_snapshots()
        .into_iter()
        .enumerate()
        .map(|(index, shard)| ShardMetricsResponse {
            index,
            keys: shard.keys,
            memory_bytes: shard.memory_bytes,
        })
        .collect();
    let recovery = state.dispatcher.aof_recovery_status();
    let checkpoint = recovery.last_checkpoint.unwrap_or_default();
    let replay = recovery.last_replay.unwrap_or_default();

    Json(MetricsResponse {
        qps,
        total_commands,
        memory_bytes: state.metrics.total_memory_bytes(),
        keyspace_hits,
        keyspace_misses,
        hit_rate: if keyspace_total == 0 {
            0.0
        } else {
            keyspace_hits as f64 * 100.0 / keyspace_total as f64
        },
        active_connections: state.metrics.active_connections(),
        connection_rejections: state.metrics.connection_rejections(),
        active_tasks: state.metrics.active_tasks(),
        task_rejections: state.metrics.task_rejections(),
        max_active_tasks: state.metrics.max_active_tasks(),
        event_buffer_capacity: state.metrics.event_buffer_capacity(),
        event_buffer_len: state.metrics.event_buffer_len(),
        event_buffer_pushed: state.metrics.event_buffer_pushed(),
        event_buffer_dropped: state.metrics.event_buffer_dropped(),
        namespace_resources: state
            .metrics
            .namespace_snapshots()
            .into_iter()
            .map(|snapshot| NamespaceResourceResponse {
                namespace_hash: snapshot.namespace_hash,
                namespace: snapshot.namespace,
                keys: snapshot.keys,
                memory_bytes: snapshot.memory_bytes,
            })
            .collect(),
        aof_enabled: state.aof_enabled,
        aof_status: if state.aof_enabled {
            "enabled"
        } else {
            "disabled"
        },
        aof_recovery_state: recovery_state_name(recovery.state),
        aof_checkpoint_file_size_bytes: checkpoint.file_size_bytes,
        aof_checkpoint_frame_count: checkpoint.frame_count,
        aof_replay_file_size_bytes: replay.file_size_bytes,
        aof_replay_valid_bytes: replay.valid_bytes,
        aof_replay_frame_count: replay.frame_count as u64,
        aof_replay_repaired_tail_bytes: replay.repaired_tail_bytes,
        shards,
    })
}

async fn get_prometheus_metrics(State(state): State<AdminState>) -> Response {
    let body = render_prometheus_metrics(&state);

    (
        [(
            header::CONTENT_TYPE,
            HeaderValue::from_static("text/plain; version=0.0.4; charset=utf-8"),
        )],
        body,
    )
        .into_response()
}

fn render_prometheus_metrics(state: &AdminState) -> String {
    let snapshots = state
        .database
        .shard_snapshots()
        .into_iter()
        .map(|shard| ShardSnapshot {
            keys: u64::try_from(shard.keys).unwrap_or(u64::MAX),
            memory_bytes: u64::try_from(shard.memory_bytes).unwrap_or(u64::MAX),
        })
        .collect::<Vec<_>>();
    state.metrics.update_shards(&snapshots);
    refresh_namespace_resources(state);

    let mut body = String::new();
    body.push_str("# HELP rudis_commands_total Total commands executed by Rudis.\n");
    body.push_str("# TYPE rudis_commands_total counter\n");
    let _ = writeln!(
        body,
        "rudis_commands_total {}",
        state.metrics.total_commands()
    );

    body.push_str("# HELP rudis_command_calls_total Commands executed by command name.\n");
    body.push_str("# TYPE rudis_command_calls_total counter\n");
    body.push_str(
        "# HELP rudis_command_duration_average_microseconds Average command execution time in microseconds.\n",
    );
    body.push_str("# TYPE rudis_command_duration_average_microseconds gauge\n");
    for stat in state.metrics.command_stats() {
        let _ = writeln!(
            body,
            "rudis_command_calls_total{{command=\"{}\"}} {}",
            stat.command, stat.calls
        );
        let _ = writeln!(
            body,
            "rudis_command_duration_average_microseconds{{command=\"{}\"}} {}",
            stat.command, stat.average_duration_micros
        );
    }

    body.push_str("# HELP rudis_connections_active Active client connections.\n");
    body.push_str("# TYPE rudis_connections_active gauge\n");
    let _ = writeln!(
        body,
        "rudis_connections_active {}",
        state.metrics.active_connections()
    );
    body.push_str("# HELP rudis_connections_rejected_total Connections rejected by the limit.\n");
    body.push_str("# TYPE rudis_connections_rejected_total counter\n");
    let _ = writeln!(
        body,
        "rudis_connections_rejected_total {}",
        state.metrics.connection_rejections()
    );
    body.push_str("# HELP rudis_tasks_active Active command tasks.\n");
    body.push_str("# TYPE rudis_tasks_active gauge\n");
    let _ = writeln!(body, "rudis_tasks_active {}", state.metrics.active_tasks());
    body.push_str(
        "# HELP rudis_tasks_rejected_total Commands rejected by the concurrency limit.\n",
    );
    body.push_str("# TYPE rudis_tasks_rejected_total counter\n");
    let _ = writeln!(
        body,
        "rudis_tasks_rejected_total {}",
        state.metrics.task_rejections()
    );
    body.push_str("# HELP rudis_tasks_max_active Maximum concurrent command tasks observed.\n");
    body.push_str("# TYPE rudis_tasks_max_active gauge\n");
    let _ = writeln!(
        body,
        "rudis_tasks_max_active {}",
        state.metrics.max_active_tasks()
    );
    body.push_str("# HELP rudis_event_buffer_capacity Event buffer capacity.\n");
    body.push_str("# TYPE rudis_event_buffer_capacity gauge\n");
    let _ = writeln!(
        body,
        "rudis_event_buffer_capacity {}",
        state.metrics.event_buffer_capacity()
    );
    body.push_str("# HELP rudis_event_buffer_length Current event buffer length.\n");
    body.push_str("# TYPE rudis_event_buffer_length gauge\n");
    let _ = writeln!(
        body,
        "rudis_event_buffer_length {}",
        state.metrics.event_buffer_len()
    );
    body.push_str("# HELP rudis_event_buffer_pushed_total Events accepted by the buffer.\n");
    body.push_str("# TYPE rudis_event_buffer_pushed_total counter\n");
    let _ = writeln!(
        body,
        "rudis_event_buffer_pushed_total {}",
        state.metrics.event_buffer_pushed()
    );
    body.push_str("# HELP rudis_event_buffer_dropped_total Events dropped at the buffer bound.\n");
    body.push_str("# TYPE rudis_event_buffer_dropped_total counter\n");
    let _ = writeln!(
        body,
        "rudis_event_buffer_dropped_total {}",
        state.metrics.event_buffer_dropped()
    );
    body.push_str("# HELP rudis_namespace_keys Current keys observed per Namespace.\n");
    body.push_str("# TYPE rudis_namespace_keys gauge\n");
    body.push_str("# HELP rudis_namespace_memory_bytes Current memory observed per Namespace.\n");
    body.push_str("# TYPE rudis_namespace_memory_bytes gauge\n");
    for snapshot in state.metrics.namespace_snapshots() {
        let namespace = escape_prometheus_label(&snapshot.namespace);
        let _ = writeln!(
            body,
            "rudis_namespace_keys{{namespace_hash=\"{}\",namespace=\"{}\"}} {}",
            snapshot.namespace_hash, namespace, snapshot.keys
        );
        let _ = writeln!(
            body,
            "rudis_namespace_memory_bytes{{namespace_hash=\"{}\",namespace=\"{}\"}} {}",
            snapshot.namespace_hash, namespace, snapshot.memory_bytes
        );
    }

    body.push_str("# HELP rudis_keyspace_hits_total Successful keyspace lookups.\n");
    body.push_str("# TYPE rudis_keyspace_hits_total counter\n");
    let _ = writeln!(
        body,
        "rudis_keyspace_hits_total {}",
        state.metrics.keyspace_hits()
    );
    body.push_str("# HELP rudis_keyspace_misses_total Failed keyspace lookups.\n");
    body.push_str("# TYPE rudis_keyspace_misses_total counter\n");
    let _ = writeln!(
        body,
        "rudis_keyspace_misses_total {}",
        state.metrics.keyspace_misses()
    );

    body.push_str("# HELP rudis_memory_bytes Estimated memory used by stored values.\n");
    body.push_str("# TYPE rudis_memory_bytes gauge\n");
    let _ = writeln!(
        body,
        "rudis_memory_bytes {}",
        state.metrics.total_memory_bytes()
    );
    body.push_str("# HELP rudis_shard_keys Number of live keys per shard.\n");
    body.push_str("# TYPE rudis_shard_keys gauge\n");
    body.push_str("# HELP rudis_shard_memory_bytes Estimated memory per shard.\n");
    body.push_str("# TYPE rudis_shard_memory_bytes gauge\n");
    for (index, shard) in state.metrics.shard_snapshots().into_iter().enumerate() {
        let _ = writeln!(body, "rudis_shard_keys{{shard=\"{index}\"}} {}", shard.keys);
        let _ = writeln!(
            body,
            "rudis_shard_memory_bytes{{shard=\"{index}\"}} {}",
            shard.memory_bytes
        );
    }

    body.push_str("# HELP rudis_aof_enabled Whether AOF is enabled.\n");
    body.push_str("# TYPE rudis_aof_enabled gauge\n");
    let _ = writeln!(body, "rudis_aof_enabled {}", u8::from(state.aof_enabled));

    let recovery = state.dispatcher.aof_recovery_status();
    let checkpoint = recovery.last_checkpoint.unwrap_or_default();
    let replay = recovery.last_replay.unwrap_or_default();
    body.push_str("# HELP rudis_aof_recovery_state Current AOF recovery state, one-hot encoded by state label.\n");
    body.push_str("# TYPE rudis_aof_recovery_state gauge\n");
    for state_name in ["ready", "checkpointing", "rewriting"] {
        let value = u8::from(recovery_state_name(recovery.state) == state_name);
        let _ = writeln!(
            body,
            "rudis_aof_recovery_state{{state=\"{state_name}\"}} {value}"
        );
    }
    body.push_str(
        "# HELP rudis_aof_checkpoint_file_size_bytes File size at the last AOF checkpoint.\n",
    );
    body.push_str("# TYPE rudis_aof_checkpoint_file_size_bytes gauge\n");
    let _ = writeln!(
        body,
        "rudis_aof_checkpoint_file_size_bytes {}",
        checkpoint.file_size_bytes
    );
    body.push_str("# HELP rudis_aof_checkpoint_frames Frame count at the last AOF checkpoint.\n");
    body.push_str("# TYPE rudis_aof_checkpoint_frames gauge\n");
    let _ = writeln!(
        body,
        "rudis_aof_checkpoint_frames {}",
        checkpoint.frame_count
    );
    body.push_str(
        "# HELP rudis_aof_replay_file_size_bytes File size observed during the last replay.\n",
    );
    body.push_str("# TYPE rudis_aof_replay_file_size_bytes gauge\n");
    let _ = writeln!(
        body,
        "rudis_aof_replay_file_size_bytes {}",
        replay.file_size_bytes
    );
    body.push_str(
        "# HELP rudis_aof_replay_valid_bytes Valid bytes consumed during the last replay.\n",
    );
    body.push_str("# TYPE rudis_aof_replay_valid_bytes gauge\n");
    let _ = writeln!(body, "rudis_aof_replay_valid_bytes {}", replay.valid_bytes);
    body.push_str("# HELP rudis_aof_replay_frames Frames applied during the last replay.\n");
    body.push_str("# TYPE rudis_aof_replay_frames gauge\n");
    let _ = writeln!(body, "rudis_aof_replay_frames {}", replay.frame_count);
    body.push_str(
        "# HELP rudis_aof_replay_repaired_tail_bytes Bytes removed from an incomplete AOF tail.\n",
    );
    body.push_str("# TYPE rudis_aof_replay_repaired_tail_bytes gauge\n");
    let _ = writeln!(
        body,
        "rudis_aof_replay_repaired_tail_bytes {}",
        replay.repaired_tail_bytes
    );

    body
}

fn escape_prometheus_label(value: &str) -> String {
    value
        .replace('\\', "\\\\")
        .replace('"', "\\\"")
        .replace('\n', "\\n")
}

#[derive(Deserialize)]
struct KeyListQuery {
    cursor: Option<String>,
    pattern: Option<String>,
    #[serde(rename = "type")]
    type_filter: Option<String>,
    limit: Option<usize>,
}

#[derive(Serialize)]
struct KeyListResponse {
    keys: Vec<KeyListItem>,
    next_cursor: String,
}

#[derive(Serialize)]
struct KeyListItem {
    key: String,
    #[serde(rename = "type")]
    value_type: &'static str,
    ttl_ms: i64,
    size_bytes: usize,
}

/// Returns one bounded scan batch. Sparse patterns can produce an empty page
/// with a nonzero cursor, which the client can use to continue the scan.
fn collect_key_page(
    database: &ShardedDb,
    cursor: u64,
    pattern: Option<&[u8]>,
    type_filter: Option<&str>,
    limit: usize,
) -> KeyScanPage {
    database.scan_keys(cursor, pattern, type_filter, limit)
}

async fn list_keys(
    State(state): State<AdminState>,
    Query(query): Query<KeyListQuery>,
) -> Result<Json<KeyListResponse>, ApiError> {
    let cursor = query
        .cursor
        .as_deref()
        .unwrap_or("0")
        .parse::<u64>()
        .map_err(|_| ApiError::bad_request("cursor must be an unsigned integer"))?;
    let type_filter = query.type_filter.as_deref();
    if query
        .pattern
        .as_deref()
        .is_some_and(|pattern| pattern.len() > 256)
    {
        return Err(ApiError::bad_request("pattern must not exceed 256 bytes"));
    }
    if type_filter.is_some_and(|value| {
        !["string", "hash", "list", "set", "zset"]
            .iter()
            .any(|supported| value.eq_ignore_ascii_case(supported))
    }) {
        return Err(ApiError::bad_request(
            "type must be string, hash, list, set, or zset",
        ));
    }
    let limit = query.limit.unwrap_or(50).clamp(1, 200);
    let page = collect_key_page(
        &state.database,
        cursor,
        query.pattern.as_deref().map(str::as_bytes),
        type_filter,
        limit,
    );

    Ok(Json(KeyListResponse {
        keys: page
            .keys
            .into_iter()
            .map(|entry| KeyListItem {
                key: String::from_utf8_lossy(entry.key.as_ref()).into_owned(),
                value_type: entry.value_type,
                ttl_ms: entry.ttl_ms,
                size_bytes: entry.size_bytes,
            })
            .collect(),
        next_cursor: page.next_cursor.to_string(),
    }))
}

#[derive(Serialize)]
struct KeyRecord {
    key: String,
    #[serde(rename = "type")]
    value_type: &'static str,
    value: Value,
    ttl_ms: i64,
    size_bytes: usize,
}

fn key_record(key: String, snapshot: KeySnapshot) -> KeyRecord {
    let value_type = snapshot.value.type_name();
    let value = match snapshot.value {
        DataValue::String(value) => {
            Value::String(String::from_utf8_lossy(value.as_ref()).into_owned())
        }
        DataValue::Hash(values) => Value::Object(
            values
                .into_iter()
                .map(|(field, value)| {
                    (
                        String::from_utf8_lossy(field.as_ref()).into_owned(),
                        Value::String(String::from_utf8_lossy(value.as_ref()).into_owned()),
                    )
                })
                .collect::<Map<_, _>>(),
        ),
        DataValue::List(values) => Value::Array(
            values
                .into_iter()
                .map(|value| Value::String(String::from_utf8_lossy(value.as_ref()).into_owned()))
                .collect(),
        ),
        DataValue::Set(values) => {
            let mut members = values
                .into_iter()
                .map(|value| String::from_utf8_lossy(value.as_ref()).into_owned())
                .collect::<Vec<_>>();
            members.sort();
            Value::Array(members.into_iter().map(Value::String).collect())
        }
        DataValue::ZSet(values) => Value::Array(
            values
                .iter_by_score()
                .map(|(member, score)| {
                    let mut entry = Map::new();
                    entry.insert(
                        "member".to_owned(),
                        Value::String(String::from_utf8_lossy(member).into_owned()),
                    );
                    entry.insert("member_hex".to_owned(), Value::String(hex_bytes(member)));
                    entry.insert("score".to_owned(), serde_json::json!(score));
                    Value::Object(entry)
                })
                .collect(),
        ),
        DataValue::Stream(stream) => {
            let entries = stream
                .entries
                .into_iter()
                .map(|(id, fields)| {
                    let fields = fields
                        .into_iter()
                        .map(|(field, value)| {
                            Value::Array(vec![
                                Value::String(String::from_utf8_lossy(field.as_ref()).into_owned()),
                                Value::String(String::from_utf8_lossy(value.as_ref()).into_owned()),
                            ])
                        })
                        .collect();
                    let mut entry = Map::new();
                    entry.insert("id".to_owned(), Value::String(id.to_string()));
                    entry.insert("fields".to_owned(), Value::Array(fields));
                    Value::Object(entry)
                })
                .collect();
            let mut stream_value = Map::new();
            stream_value.insert(
                "last_id".to_owned(),
                Value::String(stream.last_id.to_string()),
            );
            stream_value.insert("entries".to_owned(), Value::Array(entries));
            Value::Object(stream_value)
        }
    };

    KeyRecord {
        key,
        value_type,
        value,
        ttl_ms: snapshot.ttl_ms,
        size_bytes: snapshot.size_bytes,
    }
}

async fn get_key(
    State(state): State<AdminState>,
    Path(key): Path<String>,
) -> Result<Json<KeyRecord>, ApiError> {
    reject_reserved_key(&key)?;
    let snapshot = state
        .database
        .key_snapshot(&Bytes::from(key.clone()))
        .ok_or_else(|| ApiError::not_found("key not found"))?;
    Ok(Json(key_record(key, snapshot)))
}

#[derive(Deserialize)]
struct KeyEditRequest {
    #[serde(rename = "type")]
    value_type: String,
    value: Value,
    ttl_ms: Option<i64>,
}

async fn put_key(
    State(state): State<AdminState>,
    Path(key): Path<String>,
    Json(edit): Json<KeyEditRequest>,
) -> Result<Json<KeyRecord>, ApiError> {
    reject_reserved_key(&key)?;
    let value = parse_data_value(&edit.value_type, edit.value)?;
    let ttl = match edit.ttl_ms {
        None | Some(-1) => None,
        Some(value) if value > 0 => Some(Duration::from_millis(value as u64)),
        Some(_) => {
            return Err(ApiError::bad_request(
                "ttl_ms must be -1 or a positive integer",
            ))
        }
    };
    if state.aof_enabled {
        let commands = admin_edit_commands(key.clone(), value, edit.ttl_ms.filter(|ttl| *ttl > 0))?;
        execute_admin_commands(&state.dispatcher, commands)
            .await
            .map_err(|message| ApiError::new(StatusCode::INTERNAL_SERVER_ERROR, message))?;
    } else {
        state
            .database
            .set_value_with_ttl(Bytes::from(key.clone()), value, ttl)
            .map_err(|_| ApiError::unprocessable("ttl_ms exceeds the supported range"))?;
    }
    let snapshot = state
        .database
        .key_snapshot(&Bytes::from(key.clone()))
        .ok_or_else(|| {
            ApiError::new(
                StatusCode::INSUFFICIENT_STORAGE,
                "key was evicted by maxmemory",
            )
        })?;
    Ok(Json(key_record(key, snapshot)))
}

fn parse_data_value(value_type: &str, value: Value) -> Result<DataValue, ApiError> {
    match value_type.to_ascii_lowercase().as_str() {
        "string" => value
            .as_str()
            .map(|value| DataValue::String(Bytes::copy_from_slice(value.as_bytes())))
            .ok_or_else(|| ApiError::bad_request("string values must be JSON strings")),
        "hash" => {
            let Value::Object(fields) = value else {
                return Err(ApiError::bad_request(
                    "hash values must be JSON objects of strings",
                ));
            };
            if fields.is_empty() {
                return Err(ApiError::bad_request(
                    "hash values must contain at least one field",
                ));
            }
            let fields = fields
                .into_iter()
                .map(|(field, value)| {
                    let Value::String(value) = value else {
                        return Err(ApiError::bad_request("hash field values must be strings"));
                    };
                    Ok((Bytes::from(field), Bytes::from(value)))
                })
                .collect::<Result<Vec<_>, ApiError>>()?;
            Ok(DataValue::Hash(fields.into_iter().collect()))
        }
        "list" | "set" => {
            let Value::Array(values) = value else {
                return Err(ApiError::bad_request(
                    "list and set values must be JSON arrays of strings",
                ));
            };
            let values = values
                .into_iter()
                .map(|value| {
                    value
                        .as_str()
                        .map(|value| Bytes::copy_from_slice(value.as_bytes()))
                        .ok_or_else(|| {
                            ApiError::bad_request("list and set members must be strings")
                        })
                })
                .collect::<Result<Vec<_>, _>>()?;
            if values.is_empty() {
                return Err(ApiError::bad_request(
                    "list and set values must contain at least one member",
                ));
            }
            if value_type.eq_ignore_ascii_case("list") {
                Ok(DataValue::List(values.into_iter().collect()))
            } else {
                Ok(DataValue::Set(values.into_iter().collect()))
            }
        }
        "stream" => Err(ApiError::unprocessable(
            "stream values are read-only in the admin key editor",
        )),
        "zset" => Err(ApiError::unprocessable(
            "zset values are read-only in the admin key editor",
        )),
        _ => Err(ApiError::bad_request(
            "type must be string, hash, list, or set; stream and zset values are read-only",
        )),
    }
}

#[derive(Serialize)]
struct DeleteResponse {
    deleted: bool,
}

async fn delete_key(
    State(state): State<AdminState>,
    Path(key): Path<String>,
) -> Result<Json<DeleteResponse>, ApiError> {
    reject_reserved_key(&key)?;
    let deleted = if state.aof_enabled {
        let response = execute_admin_commands(
            &state.dispatcher,
            vec![command_frame(vec![
                Bytes::from_static(b"DEL"),
                Bytes::from(key),
            ])],
        )
        .await
        .map_err(|message| ApiError::new(StatusCode::INTERNAL_SERVER_ERROR, message))?;
        matches!(response.first(), Some(Frame::Integer(value)) if *value > 0)
    } else {
        state.database.delete_key(&Bytes::from(key))
    };
    Ok(Json(DeleteResponse { deleted }))
}

fn reject_reserved_key(key: &str) -> Result<(), ApiError> {
    if is_system_key(key.as_bytes()) {
        return Err(ApiError::bad_request("reserved Rudis system key"));
    }
    Ok(())
}

fn admin_edit_commands(
    key: String,
    value: DataValue,
    ttl_ms: Option<i64>,
) -> Result<Vec<Frame>, ApiError> {
    let key = Bytes::from(key);
    let mut commands = vec![command_frame(vec![Bytes::from_static(b"DEL"), key.clone()])];
    match value {
        DataValue::String(value) => commands.push(command_frame(vec![
            Bytes::from_static(b"SET"),
            key.clone(),
            value,
        ])),
        DataValue::Hash(fields) => {
            let mut arguments = vec![Bytes::from_static(b"HSET"), key.clone()];
            for (field, value) in fields {
                arguments.push(field);
                arguments.push(value);
            }
            commands.push(command_frame(arguments));
        }
        DataValue::List(values) => {
            let mut arguments = vec![Bytes::from_static(b"RPUSH"), key.clone()];
            arguments.extend(values);
            commands.push(command_frame(arguments));
        }
        DataValue::Set(members) => {
            let mut arguments = vec![Bytes::from_static(b"SADD"), key.clone()];
            arguments.extend(members);
            commands.push(command_frame(arguments));
        }
        DataValue::ZSet(_) => {
            return Err(ApiError::unprocessable(
                "zset values are read-only in the admin key editor",
            ));
        }
        DataValue::Stream(_) => {
            return Err(ApiError::unprocessable(
                "stream values are read-only in the admin key editor",
            ));
        }
    }

    if let Some(ttl_ms) = ttl_ms {
        let expires_at = unix_time_ms().saturating_add(ttl_ms as u64);
        commands.push(command_frame(vec![
            Bytes::from_static(b"PEXPIREAT"),
            key,
            Bytes::from(expires_at.to_string()),
        ]));
    }
    Ok(commands)
}

fn hex_bytes(value: &[u8]) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut encoded = String::with_capacity(value.len().saturating_mul(2));
    for byte in value {
        encoded.push(char::from(HEX[usize::from(byte >> 4)]));
        encoded.push(char::from(HEX[usize::from(byte & 0x0f)]));
    }
    encoded
}

fn command_frame(arguments: Vec<Bytes>) -> Frame {
    Frame::Array(Some(
        arguments
            .into_iter()
            .map(|argument| Frame::BulkString(Some(argument)))
            .collect(),
    ))
}

async fn execute_admin_commands(
    dispatcher: &Dispatcher,
    requests: Vec<Frame>,
) -> Result<Vec<Frame>, String> {
    let mut responses = Vec::with_capacity(requests.len());
    for request in requests {
        let response = dispatcher.execute(request).await;
        if let Frame::Error(message) = &response {
            return Err(String::from_utf8_lossy(message.as_ref()).into_owned());
        }
        responses.push(response);
    }
    Ok(responses)
}

fn unix_time_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|duration| u64::try_from(duration.as_millis()).unwrap_or(u64::MAX))
        .unwrap_or(0)
}

#[derive(Deserialize)]
struct ExecRequest {
    command: String,
}

#[derive(Serialize)]
struct ExecResponse {
    result: String,
    duration_micros: u64,
    ok: bool,
}

async fn execute_command(
    State(state): State<AdminState>,
    Json(request): Json<ExecRequest>,
) -> Result<Json<ExecResponse>, ApiError> {
    let arguments = tokenize_command(&request.command)?;
    if arguments.is_empty() {
        return Err(ApiError::bad_request("command must not be empty"));
    }
    let frame = Frame::Array(Some(
        arguments
            .into_iter()
            .map(|argument| Frame::BulkString(Some(Bytes::from(argument))))
            .collect(),
    ));
    let started = Instant::now();
    let response = state.dispatcher.execute(frame).await;
    Ok(Json(ExecResponse {
        result: format_frame(&response),
        duration_micros: u64::try_from(started.elapsed().as_micros()).unwrap_or(u64::MAX),
        ok: !matches!(response, Frame::Error(_)),
    }))
}

fn tokenize_command(command: &str) -> Result<Vec<String>, ApiError> {
    let mut arguments = Vec::new();
    let mut current = String::new();
    let mut quote = None;
    let mut escaped = false;
    let mut token_started = false;

    for character in command.chars() {
        if escaped {
            current.push(character);
            escaped = false;
            token_started = true;
        } else if character == '\\' {
            escaped = true;
            token_started = true;
        } else if let Some(delimiter) = quote {
            if character == delimiter {
                quote = None;
            } else {
                current.push(character);
            }
            token_started = true;
        } else if character == '\'' || character == '"' {
            quote = Some(character);
            token_started = true;
        } else if character.is_whitespace() {
            if token_started {
                arguments.push(std::mem::take(&mut current));
                token_started = false;
            }
        } else {
            current.push(character);
            token_started = true;
        }
    }

    if escaped {
        return Err(ApiError::bad_request(
            "command ends with an incomplete escape",
        ));
    }
    if quote.is_some() {
        return Err(ApiError::bad_request("command contains an unclosed quote"));
    }
    if token_started {
        arguments.push(current);
    }
    Ok(arguments)
}

fn format_frame(frame: &Frame) -> String {
    match frame {
        Frame::SimpleString(value) => String::from_utf8_lossy(value.as_ref()).into_owned(),
        Frame::Error(value) => format!("(error) {}", String::from_utf8_lossy(value.as_ref())),
        Frame::Integer(value) => value.to_string(),
        Frame::BulkString(Some(value)) => String::from_utf8_lossy(value.as_ref()).into_owned(),
        Frame::BulkString(None) => "(nil)".to_owned(),
        Frame::Array(None) => "(nil)".to_owned(),
        Frame::Array(Some(values)) => values
            .iter()
            .enumerate()
            .map(|(index, value)| format!("{}) {}", index + 1, format_frame(value)))
            .collect::<Vec<_>>()
            .join("\n"),
    }
}

#[derive(Serialize)]
struct SlowlogResponse {
    entries: Vec<SlowlogEntryResponse>,
    threshold_micros: u64,
}

#[derive(Serialize)]
struct SlowlogEntryResponse {
    id: u64,
    timestamp_ms: u64,
    duration_micros: u64,
    command: String,
}

async fn get_slowlog(State(state): State<AdminState>) -> Json<SlowlogResponse> {
    Json(SlowlogResponse {
        entries: state
            .metrics
            .recent_slowlog(100)
            .into_iter()
            .map(|entry| SlowlogEntryResponse {
                id: entry.id,
                timestamp_ms: entry.timestamp_ms,
                duration_micros: entry.duration_micros,
                command: entry.command,
            })
            .collect(),
        threshold_micros: 10_000,
    })
}

async fn serve_asset(OriginalUri(uri): OriginalUri) -> Response<Body> {
    let requested = uri.path().trim_start_matches('/');
    if requested == "api" || requested.starts_with("api/") {
        return StatusCode::NOT_FOUND.into_response();
    }
    let requested = if requested.is_empty() {
        "index.html"
    } else {
        requested
    };
    let (asset, asset_path) = if let Some(asset) = WebAssets::get(requested) {
        (asset, requested)
    } else if requested
        .rsplit('/')
        .next()
        .is_some_and(|name| !name.contains('.'))
    {
        let Some(asset) = WebAssets::get("index.html") else {
            return StatusCode::NOT_FOUND.into_response();
        };
        (asset, "index.html")
    } else {
        return StatusCode::NOT_FOUND.into_response();
    };
    let content_type = content_type(asset_path);
    let mut response = Response::new(Body::from(asset.data.into_owned()));
    response
        .headers_mut()
        .insert(header::CONTENT_TYPE, HeaderValue::from_static(content_type));
    response
}

fn content_type(path: &str) -> &'static str {
    match path.rsplit('.').next().unwrap_or_default() {
        "html" => "text/html; charset=utf-8",
        "js" | "mjs" => "text/javascript; charset=utf-8",
        "css" => "text/css; charset=utf-8",
        "svg" => "image/svg+xml",
        "json" => "application/json; charset=utf-8",
        "png" => "image/png",
        "jpg" | "jpeg" => "image/jpeg",
        "ico" => "image/x-icon",
        "woff" => "font/woff",
        "woff2" => "font/woff2",
        _ => "application/octet-stream",
    }
}

#[derive(Serialize)]
struct ApiErrorBody {
    error: String,
}

#[derive(Debug)]
struct ApiError {
    status: StatusCode,
    message: String,
}

impl ApiError {
    fn new(status: StatusCode, message: impl Into<String>) -> Self {
        Self {
            status,
            message: message.into(),
        }
    }

    fn bad_request(message: impl Into<String>) -> Self {
        Self::new(StatusCode::BAD_REQUEST, message)
    }

    fn not_found(message: impl Into<String>) -> Self {
        Self::new(StatusCode::NOT_FOUND, message)
    }

    fn unprocessable(message: impl Into<String>) -> Self {
        Self::new(StatusCode::UNPROCESSABLE_ENTITY, message)
    }
}

impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        (
            self.status,
            Json(ApiErrorBody {
                error: self.message,
            }),
        )
            .into_response()
    }
}

#[cfg(test)]
mod tests {
    use super::{
        admin_edit_commands, collect_key_page, format_frame, key_record, parse_data_value,
        tokenize_command, validate_admin_addr, AdminState, GatewayIdempotencyRequest,
        GatewayMessageRequest, GatewayWindowQuery, HeaderMap, StatusCode,
    };
    use crate::cmd::Dispatcher;
    use crate::metrics::MetricsRegistry;
    use crate::protocol::Frame;
    use crate::storage::{DataValue, KeyScanPage, KeySnapshot, ShardedDb, StreamData, StreamId};
    use bytes::Bytes;
    use serde_json::json;
    use std::collections::{BTreeMap, HashSet};
    use std::net::SocketAddr;
    use std::sync::Arc;
    use std::time::Duration;

    #[tokio::test]
    async fn overview_exposes_build_info_and_aof_state() {
        let database = Arc::new(ShardedDb::new(64).unwrap());
        let metrics = Arc::new(MetricsRegistry::new(64));
        let dispatcher = Arc::new(Dispatcher::with_metrics(
            Arc::clone(&database),
            Arc::clone(&metrics),
        ));
        let state = AdminState::new(database, dispatcher, metrics, false);
        let response = super::get_overview(super::State(state)).await;
        assert_eq!(
            serde_json::to_value(response.0).unwrap(),
            json!({
                "version": crate::BUILD_INFO.version,
                "git_sha": crate::BUILD_INFO.git_sha,
                "git_sha_full": crate::BUILD_INFO.git_sha_full,
                "dirty": crate::BUILD_INFO.dirty,
                "build_time": crate::BUILD_INFO.build_time,
                "profile": crate::BUILD_INFO.profile,
                "target": crate::BUILD_INFO.target,
                "aof_enabled": false,
                "aof_file_size_bytes": 0,
                "aof_rewriting": false,
                "last_aof_rewrite_duration_ms": null,
                "aof_recovery_state": "ready",
                "aof_checkpoint_file_size_bytes": null,
                "aof_checkpoint_frame_count": null,
                "aof_replay_file_size_bytes": null,
                "aof_replay_valid_bytes": null,
                "aof_replay_frame_count": null,
                "aof_replay_repaired_tail_bytes": null,
            })
        );
    }

    #[tokio::test]
    async fn gateway_context_and_idempotency_endpoints_use_bounded_ai_commands() {
        let database = Arc::new(ShardedDb::new(8).unwrap());
        let metrics = Arc::new(MetricsRegistry::new(8));
        let dispatcher = Arc::new(Dispatcher::with_metrics(
            Arc::clone(&database),
            Arc::clone(&metrics),
        ));
        let state = AdminState::new(database, dispatcher, metrics, false);
        let session_key = "ai:tenant:app:agent:actor:session:context:v1".to_owned();
        let append = super::gateway_append_message(
            super::State(state.clone()),
            super::Path(session_key.clone()),
            HeaderMap::new(),
            super::Json(GatewayMessageRequest {
                message_id: "m-1".to_owned(),
                role: "user".to_owned(),
                content: "hello".to_owned(),
                token_count: 2,
                importance: 0.5,
                ttl_seconds: 0,
                evidence_ids: vec!["e-1".to_owned()],
                metadata: "{}".to_owned(),
            }),
        )
        .await
        .unwrap();
        assert!(append.0.ok);

        let window = super::gateway_context_window(
            super::State(state.clone()),
            super::Path(session_key),
            HeaderMap::new(),
            super::Query(GatewayWindowQuery {
                max_tokens: 128,
                strategy: "recent".to_owned(),
            }),
        )
        .await
        .unwrap();
        assert!(window.0.ok);
        assert!(window.0.result.is_array());

        let idempotency = super::gateway_start_idempotency(
            super::State(state.clone()),
            super::Path("request-1".to_owned()),
            HeaderMap::new(),
            super::Json(GatewayIdempotencyRequest {
                fingerprint: "fingerprint-1".to_owned(),
                ttl_seconds: 30,
            }),
        )
        .await
        .unwrap();
        assert!(idempotency.0.ok);
        let fetched = super::gateway_get_idempotency(
            super::State(state),
            super::Path("request-1".to_owned()),
            HeaderMap::new(),
        )
        .await
        .unwrap();
        assert!(fetched.0.ok);
    }

    #[test]
    fn gateway_namespace_validation_rejects_plain_and_reserved_keys() {
        assert!(super::validate_gateway_namespace("plain-key").is_err());
        assert!(super::validate_gateway_namespace("__ai__:context").is_err());
        assert!(super::validate_gateway_namespace("ai:t:a:g:actor:s:r:v").is_ok());
    }

    #[test]
    fn prometheus_metrics_emit_stable_types_and_samples() {
        let database = Arc::new(ShardedDb::new(4).unwrap());
        let metrics = Arc::new(MetricsRegistry::new(4));
        metrics.record_command(b"GET", Duration::from_micros(12), Some(0), None);
        metrics.record_keyspace_access(1, 2);
        let dispatcher = Arc::new(Dispatcher::with_metrics(
            Arc::clone(&database),
            Arc::clone(&metrics),
        ));
        let state = AdminState::new(database, dispatcher, metrics, true);

        let body = super::render_prometheus_metrics(&state);

        assert!(body.contains("# TYPE rudis_commands_total counter\n"));
        assert!(body.contains("rudis_commands_total 1\n"));
        assert!(body.contains("rudis_command_calls_total{command=\"GET\"} 1\n"));
        assert!(body.contains("rudis_command_duration_average_microseconds{command=\"GET\"} 12\n"));
        assert!(body.contains("rudis_keyspace_hits_total 1\n"));
        assert!(body.contains("rudis_keyspace_misses_total 2\n"));
        assert!(body.contains("rudis_aof_enabled 1\n"));
        assert!(body.contains("rudis_shard_keys{shard=\"0\"} 0\n"));
    }

    #[test]
    fn console_tokenizer_preserves_quoted_and_escaped_arguments() {
        assert_eq!(
            tokenize_command("SET message \"hello world\" tail\\ value")
                .unwrap()
                .into_iter()
                .collect::<Vec<_>>(),
            ["SET", "message", "hello world", "tail value"]
        );
        assert!(tokenize_command("SET key 'unterminated").is_err());
    }

    #[test]
    fn formats_nested_resp_arrays_for_the_console() {
        assert_eq!(
            format_frame(&Frame::Array(Some(vec![
                Frame::BulkString(Some(Bytes::from_static(b"one"))),
                Frame::Integer(2),
            ]))),
            "1) one\n2) 2"
        );
        assert_eq!(
            format_frame(&Frame::Error(Bytes::from_static(b"ERR failed"))),
            "(error) ERR failed"
        );
    }

    #[test]
    fn parses_all_supported_editable_key_types() {
        assert_eq!(
            parse_data_value("string", json!("value")).unwrap(),
            crate::storage::DataValue::String(Bytes::from_static(b"value"))
        );
        assert!(parse_data_value("hash", json!({"field": 1})).is_err());
    }

    #[test]
    fn stream_key_record_displays_entry_ids_and_preserved_last_id() {
        let id = StreamId { ms: 12, seq: 3 };
        let last_id = StreamId { ms: 99, seq: 0 };
        let stream = StreamData {
            last_id,
            entries: BTreeMap::from([(
                id,
                vec![(Bytes::from_static(b"field"), Bytes::from_static(b"value"))],
            )]),
        };

        let record = key_record(
            "events".to_owned(),
            KeySnapshot {
                value: DataValue::Stream(stream),
                ttl_ms: -1,
                size_bytes: 42,
            },
        );

        assert_eq!(record.value_type, "stream");
        assert_eq!(
            record.value,
            json!({
                "last_id": "99-0",
                "entries": [{
                    "id": "12-3",
                    "fields": [["field", "value"]]
                }]
            })
        );
    }

    #[test]
    fn stream_keys_are_read_only_in_admin_edit_paths() {
        let stream = DataValue::Stream(StreamData {
            last_id: StreamId { ms: 99, seq: 0 },
            entries: BTreeMap::new(),
        });

        let error = admin_edit_commands("events".to_owned(), stream, None)
            .expect_err("editing a stream must not delete or recreate it");
        assert_eq!(error.status, StatusCode::UNPROCESSABLE_ENTITY);
        assert_eq!(
            error.message,
            "stream values are read-only in the admin key editor"
        );
        assert!(parse_data_value("stream", json!({"entries": []})).is_err());
    }

    #[test]
    fn admin_listener_rejects_non_loopback_addresses() {
        let loopback_v4 = "127.0.0.1:8080".parse::<SocketAddr>().unwrap();
        let loopback_v6 = "[::1]:8080".parse::<SocketAddr>().unwrap();
        let public = "0.0.0.0:8080".parse::<SocketAddr>().unwrap();

        assert!(validate_admin_addr(loopback_v4).is_ok());
        assert!(validate_admin_addr(loopback_v6).is_ok());
        assert_eq!(
            validate_admin_addr(public).unwrap_err().kind(),
            std::io::ErrorKind::InvalidInput
        );
    }

    /// Mirrors the production reproduction: a dense `sim:str:*` family
    /// (20,000 keys) plus the sparse `sim:hot:{0..7}` family. A single
    /// `scan_keys` call only examines `limit * 4` entries, so the hot keys sit
    /// far beyond its first batch and used to come back as an empty page.
    fn seed_sim_families(db: &ShardedDb) {
        for index in 0..20_000 {
            db.set_value_with_ttl(
                Bytes::from(format!("sim:str:{index}")),
                DataValue::String(Bytes::from_static(b"v")),
                None,
            )
            .unwrap();
        }
        for index in 0..8 {
            db.set_value_with_ttl(
                Bytes::from(format!("sim:hot:{index}")),
                DataValue::String(Bytes::from_static(b"v")),
                None,
            )
            .unwrap();
        }
    }

    fn page_key_names(page: &KeyScanPage) -> HashSet<String> {
        page.keys
            .iter()
            .map(|key| String::from_utf8_lossy(key.key.as_ref()).into_owned())
            .collect()
    }

    fn scan_all_pages(
        db: &ShardedDb,
        pattern: Option<&[u8]>,
        type_filter: Option<&str>,
        limit: usize,
    ) -> Vec<KeyScanPage> {
        let mut pages = Vec::new();
        let mut cursor = 0;
        loop {
            let page = collect_key_page(db, cursor, pattern, type_filter, limit);
            cursor = page.next_cursor;
            let complete = cursor == 0;
            pages.push(page);
            if complete {
                return pages;
            }
        }
    }

    /// Sparse matches are returned over bounded requests. Individual requests
    /// may be empty while carrying a cursor for the next scan batch.
    #[test]
    fn sparse_wildcard_pages_advance_until_every_match_is_returned() {
        let db = ShardedDb::new(64).unwrap();
        seed_sim_families(&db);

        let first = collect_key_page(&db, 0, Some(b"sim:hot:*"), None, 50);
        assert!(first.keys.len() <= 50);
        assert_ne!(first.next_cursor, 0);
        let pages = scan_all_pages(&db, Some(b"sim:hot:*"), None, 50);
        let all_keys = pages
            .iter()
            .flat_map(page_key_names)
            .collect::<HashSet<_>>();
        assert_eq!(
            all_keys,
            (0..8)
                .map(|index| format!("sim:hot:{index}"))
                .collect::<HashSet<_>>()
        );
    }

    /// Exact pattern scanning reaches a sparse match through cursor batches.
    #[test]
    fn sparse_exact_pattern_pages_return_the_match() {
        let db = ShardedDb::new(64).unwrap();
        seed_sim_families(&db);

        let pages = scan_all_pages(&db, Some(b"sim:hot:3"), None, 50);
        let all_keys = pages
            .iter()
            .flat_map(page_key_names)
            .collect::<HashSet<_>>();
        assert_eq!(all_keys, ["sim:hot:3".to_owned()].into_iter().collect());
    }

    /// Unmatched patterns may return several empty pages before reaching the
    /// terminal cursor.
    #[test]
    fn unmatched_pattern_pages_advance_to_terminal_cursor() {
        let db = ShardedDb::new(64).unwrap();
        seed_sim_families(&db);

        let pages = scan_all_pages(&db, Some(b"sim:gone:*"), None, 50);
        assert!(pages.iter().all(|page| page.keys.is_empty()));
        assert_eq!(pages.last().unwrap().next_cursor, 0);
    }

    /// Dense family paginated with `limit=1`: every page holds exactly one
    /// match, cursors advance, and the walk terminates with cursor `0` having
    /// collected the whole family.
    #[test]
    fn wildcard_pages_with_limit_one_walk_the_whole_family() {
        let db = ShardedDb::new(8).unwrap();
        for index in 0..10 {
            db.set_value_with_ttl(
                Bytes::from(format!("dense:{index}")),
                DataValue::String(Bytes::from_static(b"v")),
                None,
            )
            .unwrap();
        }

        let mut collected = HashSet::new();
        let mut cursor = 0;
        loop {
            let page = collect_key_page(&db, cursor, Some(b"dense:*"), None, 1);
            if page.next_cursor == 0 {
                // Terminal page: either carries the final key or is the empty
                // tail scan_keys produces past the last match.
                collected.extend(page_key_names(&page));
                break;
            }
            assert_eq!(page.keys.len(), 1);
            collected.extend(page_key_names(&page));
            cursor = page.next_cursor;
        }
        assert_eq!(
            collected,
            (0..10)
                .map(|index| format!("dense:{index}"))
                .collect::<HashSet<_>>()
        );
    }

    /// Pages split across cursors must not drop or repeat matches, even when
    /// some bounded batches contain no matches.
    #[test]
    fn split_pages_cover_the_sparse_family_exactly_once() {
        let db = ShardedDb::new(64).unwrap();
        seed_sim_families(&db);

        let pages = scan_all_pages(&db, Some(b"sim:hot:*"), None, 3);
        assert!(pages.iter().all(|page| page.keys.len() <= 3));
        let covered = pages
            .iter()
            .flat_map(page_key_names)
            .collect::<HashSet<_>>();
        assert_eq!(
            covered,
            (0..8)
                .map(|index| format!("sim:hot:{index}"))
                .collect::<HashSet<_>>()
        );
    }

    /// Glob metacharacters (`*`, `?`, `.`, `+`, `[`) match literally, and `?`
    /// still stands for exactly one character.
    #[test]
    fn glob_special_characters_match_literally() {
        let db = ShardedDb::new(4).unwrap();
        for key in ["sim:str:.*", "sim:str:ab", "sim:str:a+b", "sim:str:ax"] {
            db.set_value_with_ttl(
                Bytes::from(key),
                DataValue::String(Bytes::from_static(b"v")),
                None,
            )
            .unwrap();
        }

        let dot_star = collect_key_page(&db, 0, Some(b"sim:str:.*"), None, 10);
        assert_eq!(
            page_key_names(&dot_star),
            ["sim:str:.*".to_owned()].into_iter().collect()
        );

        let single = collect_key_page(&db, 0, Some(b"sim:str:?"), None, 10);
        // `?` stands for exactly one character; none of the seeded keys
        // (".*", "ab", "a+b", "ax") has exactly one character after "sim:str:".
        assert!(single.keys.is_empty());

        let question_tail = collect_key_page(&db, 0, Some(b"sim:str:a?"), None, 10);
        // `a?` matches any key with exactly one character after "a":
        // both "ab" and "ax" qualify.
        assert_eq!(
            page_key_names(&question_tail),
            ["sim:str:ab".to_owned(), "sim:str:ax".to_owned()]
                .into_iter()
                .collect()
        );

        let bracket = collect_key_page(&db, 0, Some(b"sim:str:["), None, 10);
        assert!(bracket.keys.is_empty());
        assert_eq!(bracket.next_cursor, 0);
    }

    /// The type filter remains active for every cursor batch.
    #[test]
    fn type_filter_applies_to_sparse_pages() {
        let db = ShardedDb::new(64).unwrap();
        seed_sim_families(&db);
        db.set_value_with_ttl(
            Bytes::from_static(b"sim:hot:7"),
            DataValue::List(vec![Bytes::from_static(b"v")].into()),
            None,
        )
        .unwrap();

        let strings = scan_all_pages(&db, Some(b"sim:hot:*"), Some("string"), 50);
        let string_keys = strings
            .iter()
            .flat_map(|page| page.keys.iter())
            .collect::<Vec<_>>();
        assert_eq!(string_keys.len(), 7);
        assert!(string_keys.iter().all(|key| key.value_type == "string"));

        let lists = scan_all_pages(&db, Some(b"sim:hot:*"), Some("list"), 50);
        let list_keys = lists
            .iter()
            .flat_map(|page| page.keys.iter())
            .collect::<Vec<_>>();
        assert_eq!(list_keys.len(), 1);
        assert_eq!(list_keys[0].value_type, "list");
    }
}
