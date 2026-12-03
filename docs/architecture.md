# rudis architecture and phase-one contracts

## Project scope

rudis is a single-node Redis-compatible server focused on high throughput and low latency. The first implementation delivers RESP2 commands, pipelining, sharded String storage, and TTL. Keep protocol and value representations extensible for RESP3.

## Runtime and storage

- Tokio multi-thread runtime handles TCP connections and background expiry cleanup.
- Storage defaults to 64 shards. The configured shard count must be a power of two.
- Each shard owns a `parking_lot::RwLock<HashMap<Bytes, Entry>>`; `ahash` routes keys.
- Values and keys stay as `bytes::Bytes` on the command/storage path. Never hold a shard lock across `.await`.
- Reads lazily remove expired keys. A background task samples shards every 100 ms to clean expired entries.

## Shared request/response contract

`protocol::Frame` is the shared RESP value type:

```rust
pub enum Frame {
    SimpleString(Bytes),
    Error(Bytes),
    Integer(i64),
    BulkString(Option<Bytes>),
    Array(Option<Vec<Frame>>),
}
```

`protocol::Parser::parse(&mut BytesMut) -> Result<Option<Frame>, ProtocolError>` consumes one complete frame and leaves following pipeline frames buffered. Incomplete input returns `Ok(None)` without changing the buffer. The parser prioritizes RESP2 and keeps its representation extensible.

`CommandExecutor::execute(request: Frame) -> CommandExecution` returns either an immediate response or a future. The in-memory path returns an immediate response without allocating a future. AOF `always` awaits durable fsync before returning its response. Storage locks are never held across an await. The dispatcher returns command errors as `Frame::Error`. The server continues after command errors. Malformed framing and I/O failures terminate the connection.

## Module boundaries

- `src/protocol/` owns RESP frame parsing and encoding.
- `src/server/` owns TCP connections, pipeline execution, buffered writes, and graceful shutdown.
- `src/storage/` owns sharding and key expiry.
- `src/cmd/` owns command parsing and dispatch.
- `tests/` and `benches/` own integration checks and performance baselines.
- `src/main.rs`, `src/lib.rs`, `Cargo.toml`, and `docs/` are maintained by the Orchestrator.

## Phase-one command set

Implement `PING`, `ECHO`, `GET`, `SET` with `EX`, `PX`, `NX`, and `XX`, `DEL`, `EXISTS`, `EXPIRE`, `TTL`, `INCR`, `DECR`, `MGET`, and `MSET`. Command names are case-insensitive. Missing keys use RESP null bulk strings. `TTL` returns `-2` for missing keys and `-1` for keys without expiry.

## Server interface

The server exposes `server::run(addr: SocketAddr, executor: Arc<dyn CommandExecutor>, shutdown: watch::Receiver<bool>) -> io::Result<()>`. A `true` shutdown value stops accepting connections and drains active handlers, including interrupting writes blocked on slow clients.

The engine exposes `ShardedDb::new(shard_count: usize) -> Result<Self, DbError>`, `ShardedDb::with_maxmemory(shard_count: usize, max_memory_bytes: Option<usize>)`, a default of 64 shards, and `run_expiry_cleanup(self: Arc<Self>, shutdown: watch::Receiver<bool>)`. `cmd::Dispatcher::new(Arc<ShardedDb>)` implements `CommandExecutor`.

## Phase-four storage API

`DataValue` supports String, Hash (`HashMap<Bytes, Bytes>`), List (`VecDeque<Bytes>`), and Set (`HashSet<Bytes>`). Hash and set iteration order is unspecified. Every operation on a key holding a different value kind returns `StorageError::WrongType`.

The public storage methods are `hset(key, fields) -> Result<usize, StorageError>`, `hget(key, field) -> Result<Option<Bytes>, StorageError>`, `hdel(key, fields) -> Result<usize, StorageError>`, `hgetall(key) -> Result<Vec<(Bytes, Bytes)>, StorageError>`, `lpush/rpush(key, values) -> Result<usize, StorageError>`, `lpop/rpop(key) -> Result<Option<Bytes>, StorageError>`, `lrange(key, start, stop) -> Result<Vec<Bytes>, StorageError>`, `sadd/srem(key, members) -> Result<usize, StorageError>`, `smembers(key) -> Result<Vec<Bytes>, StorageError>`, and `sismember(key, member) -> Result<bool, StorageError>`. List range indexes are signed, negative indexes count from the tail, and `stop` is inclusive. `MGET` returns null for missing keys and values that are not strings, matching Redis behavior. `GET` and integer operations on a non-string return `WRONGTYPE`.

When `max_memory_bytes` is configured, each shard keeps an estimated usage count and evicts from that shard using approximate LRU sampling of five keys before exceeding its proportional budget. An atomic access sequence lets reads update recency while holding a read lock. `expire_at_unix_ms(&Bytes)` returns a live entry's absolute expiration for journaling, while `set_expire_at_unix_ms(&Bytes, u64)` restores that deadline during replay.

## Phase-five persistence API

`persistence::AofWriter::start(path, policy, queue_capacity)` returns an `AofWriterHandle` and a task handle. `AofWriterHandle::append(&Frame).await` queues RESP frames. `AppendFsync::Always` resolves only after the batch is written and `sync_data` completes. `EverySecond` queues promptly and syncs on a one-second timer. `No` writes without syncing. On startup, `persistence::replay(path, apply)` parses and applies complete RESP frames before the server accepts connections. The dispatcher serializes AOF-enabled write commands through the journal admission point so replay order matches mutation order. Successful `SET` and `EXPIRE` records are canonicalized to absolute `PXAT` and `PEXPIREAT` timestamps so downtime does not extend TTL. The writer flushes queued data when the channel closes.

## Background AOF rewrite

The development line adds `BGREWRITEAOF` as an asynchronous writer operation. The writer opens one rewrite window and rejects overlapping requests. A background task copies live entries one shard at a time, taking and releasing each shard read lock before encoding or writing RESP commands to `<aof-path>.rewrite.tmp`. Expired entries are omitted and surviving absolute expiration deadlines are emitted as `PEXPIREAT`.

Writes continue to append to the current AOF. On the first write to a key during the rewrite window, the dispatcher captures that key's pre-mutation state once and queues a `DEL` plus the state commands in the rewrite delta. Successful mutation records follow in write order. This baseline handles non-idempotent commands, stream IDs, and key type replacement while avoiding duplicate snapshots for hot keys. After the base snapshot completes, the rewrite task takes the same asynchronous write-order barrier used by mutations, asks the writer to append the complete delta, syncs the temporary file, and atomically renames it over the active AOF. The writer then adopts the replacement handle.

Shard locks are not held across `.await` or disk I/O. The final write-order barrier may briefly queue incoming mutations while the delta is synced and renamed. `/api/overview` exposes whether AOF is enabled, current file size, rewrite state, and the last rewrite duration. RDB snapshots, replication, and crash-consistent multi-file manifests remain outside this design. Cloud CI verification is required before treating this development-line feature as released.

## Quality gates

Run `cargo test --all-targets` and `cargo clippy --all-targets -- -D warnings`. After TCP integration, record SET/GET results with `redis-benchmark -t set,get -n 1000000 -P 1 -q` and `-P 16 -q` when the tool is available. Run the Criterion command-dispatch baseline with `cargo bench --bench command_dispatch`.
