use std::{
    io,
    net::SocketAddr,
    sync::Arc,
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

use axum::{
    body::Body,
    extract::{OriginalUri, Path, Query, State},
    http::{header, HeaderValue, StatusCode},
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
    protocol::Frame,
    storage::{DataValue, KeyScanPage, KeySnapshot, ShardedDb},
    CommandExecutor,
};

#[derive(RustEmbed)]
#[folder = "web/dist/"]
struct WebAssets;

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
        .route("/api/metrics", get(get_metrics))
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
    aof_enabled: bool,
    aof_status: &'static str,
    shards: Vec<ShardMetricsResponse>,
}

#[derive(Serialize)]
struct ShardMetricsResponse {
    index: usize,
    keys: u64,
    memory_bytes: u64,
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
        aof_enabled: state.aof_enabled,
        aof_status: if state.aof_enabled {
            "enabled"
        } else {
            "disabled"
        },
        shards,
    })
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

/// Collects one admin key-listing page: up to `limit` keys matching `pattern`
/// (and `type_filter`), starting at `cursor`.
///
/// `ShardedDb::scan_keys` bounds how many shard entries a single call examines
/// (`limit * 4`, at least 64) to keep one request cheap, so a single call can
/// return fewer matches than requested — or none at all — while matching keys
/// still sit deeper in the keyspace. Handing that internal batch straight to
/// the API made sparse patterns (e.g. `sim:hot:*` with 8 matching keys among
/// tens of thousands of others) surface as empty pages whose cursors advanced
/// by examined-entry offsets. The admin contract is page-oriented instead:
/// keep scanning until the page holds `limit` matches or the keyspace is
/// exhausted. The returned cursor still points past the last returned key, so
/// following pages walks the keyspace in order and ends with cursor `0`.
fn collect_key_page(
    database: &ShardedDb,
    mut cursor: u64,
    pattern: Option<&[u8]>,
    type_filter: Option<&str>,
    limit: usize,
) -> KeyScanPage {
    let mut keys = Vec::with_capacity(limit);
    loop {
        let page = database.scan_keys(cursor, pattern, type_filter, limit);
        keys.extend(page.keys);
        // `scan_keys` advances the cursor past every entry it examined, so a
        // cursor that fails to move means the scan is over. The comparison
        // also keeps the loop finite should that invariant ever break.
        let exhausted = page.next_cursor == 0 || page.next_cursor <= cursor;
        if keys.len() >= limit || exhausted {
            return KeyScanPage {
                keys,
                next_cursor: if exhausted { 0 } else { page.next_cursor },
            };
        }
        cursor = page.next_cursor;
    }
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
        !["string", "hash", "list", "set"]
            .iter()
            .any(|supported| value.eq_ignore_ascii_case(supported))
    }) {
        return Err(ApiError::bad_request(
            "type must be string, hash, list, or set",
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
        let commands = admin_edit_commands(key.clone(), value, edit.ttl_ms.filter(|ttl| *ttl > 0));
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
        _ => Err(ApiError::bad_request(
            "type must be string, hash, list, or set",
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

fn admin_edit_commands(key: String, value: DataValue, ttl_ms: Option<i64>) -> Vec<Frame> {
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
    }

    if let Some(ttl_ms) = ttl_ms {
        let expires_at = unix_time_ms().saturating_add(ttl_ms as u64);
        commands.push(command_frame(vec![
            Bytes::from_static(b"PEXPIREAT"),
            key,
            Bytes::from(expires_at.to_string()),
        ]));
    }
    commands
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
        collect_key_page, format_frame, parse_data_value, tokenize_command, validate_admin_addr,
    };
    use crate::protocol::Frame;
    use crate::storage::{DataValue, KeyScanPage, ShardedDb};
    use bytes::Bytes;
    use serde_json::json;
    use std::collections::HashSet;
    use std::net::SocketAddr;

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

    /// Direct regression for the reported bug: `GET /api/keys?pattern=sim:hot:*`
    /// returned `{"keys":[],"next_cursor":"64"}` even though the 8 hot keys
    /// existed. A page must hold every match when the family is smaller than
    /// the limit, and the scan must then be complete (cursor `0`).
    #[test]
    fn sparse_wildcard_page_returns_every_sparse_match() {
        let db = ShardedDb::new(64).unwrap();
        seed_sim_families(&db);

        let page = collect_key_page(&db, 0, Some(b"sim:hot:*"), None, 50);
        assert_eq!(page.keys.len(), 8);
        assert_eq!(page.next_cursor, 0);
        assert_eq!(
            page_key_names(&page),
            (0..8)
                .map(|index| format!("sim:hot:{index}"))
                .collect::<HashSet<_>>()
        );
    }

    /// Exact pattern on the same sparse family: the single match used to be
    /// skipped by the first scan batch and the page came back empty.
    #[test]
    fn sparse_exact_pattern_page_returns_its_match() {
        let db = ShardedDb::new(64).unwrap();
        seed_sim_families(&db);

        let page = collect_key_page(&db, 0, Some(b"sim:hot:3"), None, 50);
        assert_eq!(page.keys.len(), 1);
        assert_eq!(page.next_cursor, 0);
        assert_eq!(
            page_key_names(&page),
            ["sim:hot:3".to_owned()].into_iter().collect()
        );
    }

    /// A pattern with no match at all ends the scan: empty page, terminal
    /// cursor (previously an empty page carried a mid-keyspace cursor).
    #[test]
    fn unmatched_pattern_page_is_empty_and_terminal() {
        let db = ShardedDb::new(64).unwrap();
        seed_sim_families(&db);

        let page = collect_key_page(&db, 0, Some(b"sim:gone:*"), None, 50);
        assert!(page.keys.is_empty());
        assert_eq!(page.next_cursor, 0);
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
            assert_eq!(page.keys.len(), 1);
            collected.extend(page_key_names(&page));
            if page.next_cursor == 0 {
                break;
            }
            cursor = page.next_cursor;
        }
        assert_eq!(
            collected,
            (0..10)
                .map(|index| format!("dense:{index}"))
                .collect::<HashSet<_>>()
        );
    }

    /// Pages split across cursors must not drop or repeat matches: the first
    /// page fills to the limit, the continuation collects the remainder, and
    /// together they still cover the whole sparse family exactly once.
    #[test]
    fn split_pages_cover_the_sparse_family_exactly_once() {
        let db = ShardedDb::new(64).unwrap();
        seed_sim_families(&db);

        let first = collect_key_page(&db, 0, Some(b"sim:hot:*"), None, 3);
        assert_eq!(first.keys.len(), 3);
        assert_ne!(first.next_cursor, 0);

        let rest = collect_key_page(&db, first.next_cursor, Some(b"sim:hot:*"), None, 50);
        assert_eq!(rest.keys.len(), 5);
        assert_eq!(rest.next_cursor, 0);

        let mut covered = page_key_names(&first);
        covered.extend(page_key_names(&rest));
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
        assert_eq!(
            page_key_names(&question_tail),
            ["sim:str:ax".to_owned()].into_iter().collect()
        );

        let bracket = collect_key_page(&db, 0, Some(b"sim:str:["), None, 10);
        assert!(bracket.keys.is_empty());
        assert_eq!(bracket.next_cursor, 0);
    }

    /// The type filter keeps applying across the whole page, including when the
    /// page had to walk past the first scan batch to fill up.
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

        let strings = collect_key_page(&db, 0, Some(b"sim:hot:*"), Some("string"), 50);
        assert_eq!(strings.keys.len(), 7);
        assert!(strings.keys.iter().all(|key| key.value_type == "string"));
        assert_eq!(strings.next_cursor, 0);

        let lists = collect_key_page(&db, 0, Some(b"sim:hot:*"), Some("list"), 50);
        assert_eq!(lists.keys.len(), 1);
        assert_eq!(lists.keys[0].value_type, "list");
        assert_eq!(lists.next_cursor, 0);
    }
}
