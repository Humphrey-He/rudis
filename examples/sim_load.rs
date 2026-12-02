//! `sim_load` — configurable load generator / dashboard traffic simulator for rudis.
//!
//! Speaks RESP2 over TCP to a running rudis server (default `127.0.0.1:6379`),
//! seeds a deterministic key space, then drives alternating LOW/HIGH concurrency
//! waves so the admin panel QPS / keyspace / hit-rate curves show clear peaks and
//! valleys. It also produces slowlog-triggering reads and intentional RESP error
//! samples (WRONGTYPE / arity / unknown command) without dropping connections.
//!
//! Zero new dependencies: only `clap` (derive), `tokio`, `bytes`, and the public
//! `rudis::protocol::{Frame, Parser}` API. Deterministic per-client xorshift64*
//! PRNG (no `rand`). Hot path stays on `Bytes` / `BytesMut`; each client task keeps
//! local counters that are aggregated after the run (no global locks).
//!
//! # Memory budget (defaults, server `maxmemory 512M` / 64 shards => 8 MiB/shard)
//! Single-key accounting (Engine-Agent): list element `len+32`, set member
//! `len+48`, hash field `f+v+80`, entry overhead ~64. A single key whose accounted
//! size exceeds the per-shard budget is evicted immediately after insert (silent
//! empty reads, no slowlog). Therefore:
//!     * `big:list` / `big:set` elements MUST stay <= 8 bytes. At `--big-size 120000`:
//!       list `120k*(8+32) = 4.8 MB`, set `120k*(8+48) = 6.7 MB` — both < 8 MiB.
//!       Raising `--big-size` past ~200k (list) / ~140k (set), or using larger
//!       elements, risks self-eviction. The slow-read phase checks liveness first.
//!     * `--slowlog-keys 200000` tiny strings (~8 B value) spread across shards:
//!       ~16-20 MB total. This is the reliable >10 ms slowlog trigger via `MGET`.
//!     * `--cold-keys 20000` (~32 B values) + hot/hash/list/set/ttl samples: a few MB.
//!     * Default total server-side data is ~30 MB, far below 512 MB.
//!     Scaling `--cold-keys` / `--slowlog-keys` grows memory roughly linearly
//!     (~100 B/key across shards); scaling `--big-size` grows a SINGLE key and hits the
//!     per-shard ceiling first. Client-side pools cost ~40 B/key; the reused 200k-key
//!     `MGET` request is ~3.4 MB encoded; `--cleanup` enumeration is ~10 MB transient.
//!
//! NOTE: rudis does not implement `LLEN`/`SCARD`; liveness uses `EXISTS` instead.

use std::{
    error::Error,
    io,
    net::{IpAddr, SocketAddr},
    sync::Arc,
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

use bytes::{Bytes, BytesMut};
use clap::Parser as _;
use rudis::protocol::{Frame, Parser as RespParser};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpStream,
    time::sleep,
};

// ---------------------------------------------------------------------------
// Constants & deterministic key space
// ---------------------------------------------------------------------------

const HASH_KEYS: usize = 64;
const LIST_KEYS: usize = 64;
const SET_KEYS: usize = 64;
const TTL_KEYS: usize = 2000;
const HASH_FIELDS: usize = 8;
const SAMPLE_LIST_ELEMS: usize = 32;
const SAMPLE_SET_MEMBERS: usize = 32;

/// Max commands per pipeline flush (keeps clear of the AOF queue capacity 8192).
const BATCH: usize = 512;
/// Max elements carried by a single RPUSH/SADD command.
const BIG_CHUNK: usize = 512;
/// Pre-generated pool of never-written miss keys (keeps the hot path alloc-free).
const MISS_POOL: usize = 1024;
const SLOW_SAMPLES: usize = 30;
const ERROR_SAMPLES: usize = 20;
const BASE_SEED: u64 = 0x51AD_5EED_2024_0001;

/// ~32 byte string value for str/hot/ttl keys.
const STR_VALUE: &[u8] = b"sim-load-string-value-0123456789";
/// ~8 byte value for the tiny slowlog keys.
const SLOW_VALUE: &[u8] = b"slowval8";

type ConnError = Box<dyn Error + Send + Sync>;

#[derive(Clone, Debug)]
struct KeyConfig {
    prefix: String,
    cold_keys: usize,
    hot_keys: usize,
    big_size: usize,
    slowlog_keys: usize,
    ttl_ms: u64,
}

fn indexed_key(prefix: &str, kind: &str, index: usize) -> Bytes {
    Bytes::from(format!("{prefix}{kind}:{index}"))
}

fn big_list_key(cfg: &KeyConfig) -> Bytes {
    Bytes::from(format!("{}big:list", cfg.prefix))
}

fn big_set_key(cfg: &KeyConfig) -> Bytes {
    Bytes::from(format!("{}big:set", cfg.prefix))
}

/// Key-count formula shared by seeding and cleanup enumeration.
fn expected_seed_key_count(cfg: &KeyConfig) -> usize {
    cfg.cold_keys
        + cfg.hot_keys
        + HASH_KEYS
        + LIST_KEYS
        + SET_KEYS
        + TTL_KEYS
        + 2 // big:list + big:set
        + cfg.slowlog_keys
}

/// Every key the simulator may create, in seed order. `miss:*` keys are never
/// written and therefore never enumerated. Used by `--cleanup` and unit tests.
fn enumerate_keys(cfg: &KeyConfig) -> Vec<Bytes> {
    let mut keys = Vec::with_capacity(expected_seed_key_count(cfg));
    for i in 0..cfg.cold_keys {
        keys.push(indexed_key(&cfg.prefix, "str", i));
    }
    for i in 0..cfg.hot_keys {
        keys.push(indexed_key(&cfg.prefix, "hot", i));
    }
    for i in 0..HASH_KEYS {
        keys.push(indexed_key(&cfg.prefix, "hash", i));
    }
    for i in 0..LIST_KEYS {
        keys.push(indexed_key(&cfg.prefix, "list", i));
    }
    for i in 0..SET_KEYS {
        keys.push(indexed_key(&cfg.prefix, "set", i));
    }
    for i in 0..TTL_KEYS {
        keys.push(indexed_key(&cfg.prefix, "ttl", i));
    }
    keys.push(big_list_key(cfg));
    keys.push(big_set_key(cfg));
    for i in 0..cfg.slowlog_keys {
        keys.push(indexed_key(&cfg.prefix, "slow", i));
    }
    keys
}

/// Unique, <= 8 byte big-collection elements (8 hex digits covers u32 indices).
fn big_elements(count: usize) -> Vec<Bytes> {
    (0..count)
        .map(|i| Bytes::from(format!("{i:08x}")))
        .collect()
}

// ---------------------------------------------------------------------------
// Deterministic PRNG (xorshift64*, per-client independent seed; no `rand`)
// ---------------------------------------------------------------------------

#[derive(Clone, Debug)]
struct Rng(u64);

impl Rng {
    fn new(seed: u64) -> Self {
        // xorshift requires a non-zero state.
        Self(if seed == 0 {
            0x9E37_79B9_7F4A_7C15
        } else {
            seed
        })
    }

    fn next_u64(&mut self) -> u64 {
        let mut x = self.0;
        x ^= x >> 12;
        x ^= x << 25;
        x ^= x >> 27;
        self.0 = x;
        x.wrapping_mul(0x2545_F491_4F6C_DD1D)
    }

    /// Uniform-ish value in `0..bound` (modulo bias is irrelevant for load gen).
    fn below(&mut self, bound: u64) -> u64 {
        self.next_u64() % bound
    }

    fn index(&mut self, len: usize) -> usize {
        (self.next_u64() % len as u64) as usize
    }
}

// ---------------------------------------------------------------------------
// RESP request framing (Array of BulkString) — zero-copy Bytes throughout
// ---------------------------------------------------------------------------

fn request(args: &[Bytes]) -> Frame {
    Frame::Array(Some(
        args.iter()
            .map(|arg| Frame::BulkString(Some(arg.clone())))
            .collect(),
    ))
}

fn encode_request(args: &[Bytes], dst: &mut BytesMut) {
    request(args).encode(dst);
}

/// One `MGET slow:0 .. slow:count-1` request (the reliable slowlog trigger).
fn mget_request(prefix: &str, count: usize) -> Frame {
    let mut args = Vec::with_capacity(count + 1);
    args.push(Bytes::from_static(b"MGET"));
    for i in 0..count {
        args.push(indexed_key(prefix, "slow", i));
    }
    request(&args)
}

// ---------------------------------------------------------------------------
// Pre-built key/value pools (shared read-only across client tasks, no locks)
// ---------------------------------------------------------------------------

struct KeyPools {
    cold: Vec<Bytes>,
    hot: Vec<Bytes>,
    ttl: Vec<Bytes>,
    miss: Vec<Bytes>,
    str_value: Bytes,
    slow_value: Bytes,
    px_arg: Bytes,
    ttl_ms_arg: Bytes,
    big_list: Bytes,
    big_set: Bytes,
}

impl KeyPools {
    fn build(cfg: &KeyConfig) -> Self {
        let cold = (0..cfg.cold_keys)
            .map(|i| indexed_key(&cfg.prefix, "str", i))
            .collect();
        let hot = (0..cfg.hot_keys)
            .map(|i| indexed_key(&cfg.prefix, "hot", i))
            .collect();
        let ttl = (0..TTL_KEYS)
            .map(|i| indexed_key(&cfg.prefix, "ttl", i))
            .collect();
        let mut rng = Rng::new(BASE_SEED);
        let miss = (0..MISS_POOL)
            .map(|_| Bytes::from(format!("{}miss:{:016x}", cfg.prefix, rng.next_u64())))
            .collect();
        Self {
            cold,
            hot,
            ttl,
            miss,
            str_value: Bytes::from_static(STR_VALUE),
            slow_value: Bytes::from_static(SLOW_VALUE),
            px_arg: Bytes::from_static(b"PX"),
            ttl_ms_arg: Bytes::from(cfg.ttl_ms.to_string()),
            big_list: big_list_key(cfg),
            big_set: big_set_key(cfg),
        }
    }
}

struct Shared {
    addr: SocketAddr,
    cfg: KeyConfig,
    pools: KeyPools,
    pipeline: usize,
}

// ---------------------------------------------------------------------------
// Connection: pipeline write + incremental RESP parse (handles partial frames)
// ---------------------------------------------------------------------------

struct Conn {
    stream: TcpStream,
    buf: BytesMut,
}

impl Conn {
    async fn connect(addr: SocketAddr) -> Result<Self, ConnError> {
        let stream = TcpStream::connect(addr).await?;
        stream.set_nodelay(true)?;
        Ok(Self {
            stream,
            buf: BytesMut::with_capacity(64 * 1024),
        })
    }

    /// Write one encoded batch, then parse exactly `responses` frames, reading
    /// more bytes whenever the parser reports an incomplete frame.
    async fn round_trip(
        &mut self,
        request: &[u8],
        responses: usize,
    ) -> Result<Vec<Frame>, ConnError> {
        self.stream.write_all(request).await?;
        let mut frames = Vec::with_capacity(responses.min(1024));
        while frames.len() < responses {
            while frames.len() < responses {
                match RespParser::parse(&mut self.buf)? {
                    Some(frame) => frames.push(frame),
                    None => break,
                }
            }
            if frames.len() < responses {
                self.buf.reserve(64 * 1024);
                if self.stream.read_buf(&mut self.buf).await? == 0 {
                    return Err(Box::new(io::Error::new(
                        io::ErrorKind::UnexpectedEof,
                        "connection closed mid-response",
                    )));
                }
            }
        }
        Ok(frames)
    }
}

/// IO/protocol failure => reconnect once and retry the batch; a second failure
/// propagates and makes the process exit 1. Expected RESP errors are NOT failures.
async fn send_with_retry(
    conn: &mut Conn,
    addr: SocketAddr,
    request: &[u8],
    responses: usize,
) -> Result<Vec<Frame>, ConnError> {
    match conn.round_trip(request, responses).await {
        Ok(frames) => Ok(frames),
        Err(first) => {
            eprintln!("[conn] {first}; reconnecting once");
            *conn = Conn::connect(addr).await?;
            conn.round_trip(request, responses).await
        }
    }
}

// ---------------------------------------------------------------------------
// Seed phase
// ---------------------------------------------------------------------------

struct Batcher {
    buf: BytesMut,
    pending: usize,
}

impl Default for Batcher {
    fn default() -> Self {
        Self {
            buf: BytesMut::with_capacity(BATCH * 64),
            pending: 0,
        }
    }
}

impl Batcher {
    fn push(&mut self, args: &[Bytes]) {
        encode_request(args, &mut self.buf);
        self.pending += 1;
    }

    fn is_full(&self) -> bool {
        self.pending >= BATCH
    }
}

async fn flush_batch(
    conn: &mut Conn,
    addr: SocketAddr,
    batcher: &mut Batcher,
    ops: &mut u64,
) -> Result<(), ConnError> {
    if batcher.pending == 0 {
        return Ok(());
    }
    let frames = send_with_retry(conn, addr, &batcher.buf, batcher.pending).await?;
    for frame in &frames {
        if let Frame::Error(msg) = frame {
            return Err(format!(
                "unexpected error during seed: {}",
                String::from_utf8_lossy(msg)
            )
            .into());
        }
    }
    *ops += batcher.pending as u64;
    batcher.pending = 0;
    batcher.buf.clear();
    Ok(())
}

async fn push_cmd(
    conn: &mut Conn,
    addr: SocketAddr,
    batcher: &mut Batcher,
    ops: &mut u64,
    args: &[Bytes],
) -> Result<(), ConnError> {
    batcher.push(args);
    if batcher.is_full() {
        flush_batch(conn, addr, batcher, ops).await?;
    }
    Ok(())
}

struct SeedStats {
    ops: u64,
}

async fn seed(shared: &Shared) -> Result<SeedStats, ConnError> {
    let start = Instant::now();
    let cfg = &shared.cfg;
    let pools = &shared.pools;
    let addr = shared.addr;
    let mut conn = Conn::connect(addr).await?;
    let mut batcher = Batcher::default();
    let mut ops = 0u64;

    // str:{i} — overwrite-stable cold strings (~32 B).
    for key in &pools.cold {
        push_cmd(
            &mut conn,
            addr,
            &mut batcher,
            &mut ops,
            &[
                Bytes::from_static(b"SET"),
                key.clone(),
                pools.str_value.clone(),
            ],
        )
        .await?;
    }
    // hot:{i} — hot strings.
    for key in &pools.hot {
        push_cmd(
            &mut conn,
            addr,
            &mut batcher,
            &mut ops,
            &[
                Bytes::from_static(b"SET"),
                key.clone(),
                pools.str_value.clone(),
            ],
        )
        .await?;
    }
    // hash:{i} — 8 fields each.
    for i in 0..HASH_KEYS {
        let mut args = Vec::with_capacity(2 + HASH_FIELDS * 2);
        args.push(Bytes::from_static(b"HSET"));
        args.push(indexed_key(&cfg.prefix, "hash", i));
        for j in 0..HASH_FIELDS {
            args.push(Bytes::from(format!("f{j}")));
            args.push(Bytes::from(format!("hash-value-{j:05}")));
        }
        push_cmd(&mut conn, addr, &mut batcher, &mut ops, &args).await?;
    }
    // list:{i} — 32 elements each.
    let list_elems: Vec<Bytes> = (0..SAMPLE_LIST_ELEMS)
        .map(|j| Bytes::from(format!("list-elem-{j:06}")))
        .collect();
    for i in 0..LIST_KEYS {
        let mut args = Vec::with_capacity(2 + SAMPLE_LIST_ELEMS);
        args.push(Bytes::from_static(b"RPUSH"));
        args.push(indexed_key(&cfg.prefix, "list", i));
        args.extend(list_elems.iter().cloned());
        push_cmd(&mut conn, addr, &mut batcher, &mut ops, &args).await?;
    }
    // set:{i} — 32 members each.
    let set_members: Vec<Bytes> = (0..SAMPLE_SET_MEMBERS)
        .map(|j| Bytes::from(format!("set-member-{j:05}")))
        .collect();
    for i in 0..SET_KEYS {
        let mut args = Vec::with_capacity(2 + SAMPLE_SET_MEMBERS);
        args.push(Bytes::from_static(b"SADD"));
        args.push(indexed_key(&cfg.prefix, "set", i));
        args.extend(set_members.iter().cloned());
        push_cmd(&mut conn, addr, &mut batcher, &mut ops, &args).await?;
    }
    // ttl:{i} — short-lived keys, continuously rewritten during traffic.
    for key in &pools.ttl {
        push_cmd(
            &mut conn,
            addr,
            &mut batcher,
            &mut ops,
            &[
                Bytes::from_static(b"SET"),
                key.clone(),
                pools.str_value.clone(),
                pools.px_arg.clone(),
                pools.ttl_ms_arg.clone(),
            ],
        )
        .await?;
    }
    // big:list / big:set — chunked RPUSH/SADD, elements <= 8 B (see budget note).
    let elements = big_elements(cfg.big_size);
    for chunk in elements.chunks(BIG_CHUNK) {
        let mut args = Vec::with_capacity(chunk.len() + 2);
        args.push(Bytes::from_static(b"RPUSH"));
        args.push(pools.big_list.clone());
        args.extend(chunk.iter().cloned());
        push_cmd(&mut conn, addr, &mut batcher, &mut ops, &args).await?;
    }
    for chunk in elements.chunks(BIG_CHUNK) {
        let mut args = Vec::with_capacity(chunk.len() + 2);
        args.push(Bytes::from_static(b"SADD"));
        args.push(pools.big_set.clone());
        args.extend(chunk.iter().cloned());
        push_cmd(&mut conn, addr, &mut batcher, &mut ops, &args).await?;
    }
    // slow:{i} — tiny strings; the MGET slowlog trigger key set.
    for i in 0..cfg.slowlog_keys {
        push_cmd(
            &mut conn,
            addr,
            &mut batcher,
            &mut ops,
            &[
                Bytes::from_static(b"SET"),
                indexed_key(&cfg.prefix, "slow", i),
                pools.slow_value.clone(),
            ],
        )
        .await?;
    }
    flush_batch(&mut conn, addr, &mut batcher, &mut ops).await?;

    let secs = start.elapsed().as_secs_f64();
    let total = SeedCounts::from_config(cfg).total();
    let cold = cfg.cold_keys;
    let hot = cfg.hot_keys;
    let big = cfg.big_size;
    let slow = cfg.slowlog_keys;
    println!(
        "[seed] keys={total} ops={ops} secs={secs:.3} str={cold} hot={hot} hash={HASH_KEYS} \
         list={LIST_KEYS} set={SET_KEYS} ttl={TTL_KEYS} big_list_elems={big} big_set_members={big} slow={slow}"
    );
    Ok(SeedStats { ops })
}

// ---------------------------------------------------------------------------
// Wave traffic clients
// ---------------------------------------------------------------------------

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Level {
    Low,
    High,
}

impl Level {
    fn label(self) -> &'static str {
        match self {
            Self::Low => "LOW",
            Self::High => "HIGH",
        }
    }
}

struct WaveStat {
    level: Level,
    clients: usize,
    ops: u64,
    errors: u64,
    secs: f64,
}

/// One client = one TCP connection + one task-local PRNG + local counters.
/// Mix per command: 30% SET cold, 20% SET ttl PX, 50% GET (of GETs: 20% miss,
/// otherwise 80% hot / 20% cold). Overwrites keep the cold key count stable;
/// TTL churn produces the keyspace sawtooth.
async fn wave_client(
    shared: Arc<Shared>,
    seed: u64,
    deadline: Instant,
) -> Result<(u64, u64), ConnError> {
    let mut conn = Conn::connect(shared.addr).await?;
    let mut rng = Rng::new(seed);
    let pools = &shared.pools;
    let pipeline = shared.pipeline;
    let mut batch = BytesMut::with_capacity(pipeline * 96);
    let mut ops = 0u64;
    let mut errors = 0u64;

    while Instant::now() < deadline {
        batch.clear();
        for _ in 0..pipeline {
            let roll = rng.below(100);
            if roll < 30 {
                let key = &pools.cold[rng.index(pools.cold.len())];
                encode_request(
                    &[
                        Bytes::from_static(b"SET"),
                        key.clone(),
                        pools.str_value.clone(),
                    ],
                    &mut batch,
                );
            } else if roll < 50 {
                let key = &pools.ttl[rng.index(pools.ttl.len())];
                encode_request(
                    &[
                        Bytes::from_static(b"SET"),
                        key.clone(),
                        pools.str_value.clone(),
                        pools.px_arg.clone(),
                        pools.ttl_ms_arg.clone(),
                    ],
                    &mut batch,
                );
            } else {
                let key = if rng.below(100) < 20 {
                    &pools.miss[rng.index(pools.miss.len())]
                } else if rng.below(100) < 80 {
                    &pools.hot[rng.index(pools.hot.len())]
                } else {
                    &pools.cold[rng.index(pools.cold.len())]
                };
                encode_request(&[Bytes::from_static(b"GET"), key.clone()], &mut batch);
            }
        }
        let frames = send_with_retry(&mut conn, shared.addr, &batch, pipeline).await?;
        ops += pipeline as u64;
        errors += frames
            .iter()
            .filter(|frame| matches!(frame, Frame::Error(_)))
            .count() as u64;
    }
    Ok((ops, errors))
}

// ---------------------------------------------------------------------------
// Slow-read samples (dedicated connection, interleaved in the final window)
// ---------------------------------------------------------------------------

struct SlowRead {
    command: &'static str,
    ms: f64,
}

/// Time one large read end-to-end on the client, verify it is an array, record
/// and drop it immediately (no payload retention).
async fn timed_read(
    conn: &mut Conn,
    addr: SocketAddr,
    encoded: &Bytes,
    command: &'static str,
    reads: &mut Vec<SlowRead>,
    ops: &mut u64,
) -> Result<(), ConnError> {
    let start = Instant::now();
    let frames = send_with_retry(conn, addr, encoded, 1).await?;
    let ms = start.elapsed().as_secs_f64() * 1000.0;
    *ops += 1;
    match &frames[0] {
        Frame::Array(Some(_)) => {}
        Frame::Error(msg) => {
            return Err(
                format!("{command} returned error: {}", String::from_utf8_lossy(msg)).into(),
            );
        }
        other => return Err(format!("unexpected {command} response: {other:?}").into()),
    }
    reads.push(SlowRead { command, ms });
    println!("[slow] {command} ms={ms:.3}");
    Ok(())
}

/// rudis has no LLEN/SCARD; EXISTS (Integer 1/0) confirms the key survived.
async fn key_alive(
    conn: &mut Conn,
    addr: SocketAddr,
    exists_encoded: &Bytes,
    ops: &mut u64,
) -> Result<bool, ConnError> {
    let frames = send_with_retry(conn, addr, exists_encoded, 1).await?;
    *ops += 1;
    Ok(matches!(&frames[0], Frame::Integer(1)))
}

fn encode_one(args: &[Bytes]) -> Bytes {
    let mut buf = BytesMut::new();
    encode_request(args, &mut buf);
    buf.freeze()
}

async fn slow_samples(shared: Arc<Shared>) -> Result<(Vec<SlowRead>, u64, u64), ConnError> {
    let addr = shared.addr;
    let cfg = &shared.cfg;
    let pools = &shared.pools;
    let mut conn = Conn::connect(addr).await?;

    // Build the 200k-key MGET request once; reuse the encoded bytes for all samples.
    let mut mget_buf = BytesMut::new();
    mget_request(&cfg.prefix, cfg.slowlog_keys).encode(&mut mget_buf);
    let mget_bytes = mget_buf.freeze();

    let exists_list = encode_one(&[Bytes::from_static(b"EXISTS"), pools.big_list.clone()]);
    let exists_set = encode_one(&[Bytes::from_static(b"EXISTS"), pools.big_set.clone()]);
    let lrange_bytes = encode_one(&[
        Bytes::from_static(b"LRANGE"),
        pools.big_list.clone(),
        Bytes::from_static(b"0"),
        Bytes::from_static(b"-1"),
    ]);
    let smembers_bytes = encode_one(&[Bytes::from_static(b"SMEMBERS"), pools.big_set.clone()]);

    let mut reads = Vec::new();
    let mut ops = 0u64;
    for i in 0..SLOW_SAMPLES {
        // Primary, reliable >10 ms slowlog trigger.
        timed_read(&mut conn, addr, &mget_bytes, "MGET", &mut reads, &mut ops).await?;
        // Auxiliary big reads (may be under 10 ms; skip if self-evicted).
        if key_alive(&mut conn, addr, &exists_list, &mut ops).await? {
            timed_read(
                &mut conn,
                addr,
                &lrange_bytes,
                "LRANGE",
                &mut reads,
                &mut ops,
            )
            .await?;
        } else {
            println!("[slow {i}] big:list absent (self-evicted?); LRANGE skipped");
        }
        if key_alive(&mut conn, addr, &exists_set, &mut ops).await? {
            timed_read(
                &mut conn,
                addr,
                &smembers_bytes,
                "SMEMBERS",
                &mut reads,
                &mut ops,
            )
            .await?;
        } else {
            println!("[slow {i}] big:set absent (self-evicted?); SMEMBERS skipped");
        }
    }
    Ok((reads, ops, 0))
}

// ---------------------------------------------------------------------------
// Error samples (dedicated connection; each must yield a RESP Error and keep
// the connection alive, verified with PING after every sample)
// ---------------------------------------------------------------------------

#[derive(Default)]
struct ErrorCounts {
    wrongtype: u64,
    arity: u64,
    unknown: u64,
}

async fn error_samples(
    shared: Arc<Shared>,
    interval: Duration,
) -> Result<(ErrorCounts, u64, u64), ConnError> {
    let addr = shared.addr;
    let cfg = &shared.cfg;
    let pools = &shared.pools;
    let mut conn = Conn::connect(addr).await?;
    let ping_bytes = encode_one(&[Bytes::from_static(b"PING")]);
    let hash_key = indexed_key(&cfg.prefix, "hash", 0);
    let set_key = indexed_key(&cfg.prefix, "set", 0);
    let str_key = pools.cold[0].clone();

    let mut counts = ErrorCounts::default();
    let mut ops = 0u64;
    let mut errors = 0u64;

    for i in 0..ERROR_SAMPLES {
        let (category, args): (&'static str, Vec<Bytes>) = match i % 5 {
            0 => (
                "wrongtype",
                vec![Bytes::from_static(b"GET"), hash_key.clone()],
            ),
            1 => (
                "wrongtype",
                vec![
                    Bytes::from_static(b"HGET"),
                    str_key.clone(),
                    Bytes::from_static(b"f0"),
                ],
            ),
            2 => (
                "wrongtype",
                vec![
                    Bytes::from_static(b"LPUSH"),
                    set_key.clone(),
                    Bytes::from_static(b"member"),
                ],
            ),
            3 => ("arity", vec![Bytes::from_static(b"SET"), str_key.clone()]),
            _ => (
                "unknown",
                vec![
                    Bytes::from_static(b"NOTACOMMAND"),
                    Bytes::from_static(b"arg"),
                ],
            ),
        };
        let encoded = encode_one(&args);
        let frames = send_with_retry(&mut conn, addr, &encoded, 1).await?;
        ops += 1;
        match &frames[0] {
            Frame::Error(msg) => {
                errors += 1;
                println!(
                    "[error-sample {i}] {category}: {}",
                    String::from_utf8_lossy(msg)
                );
            }
            other => {
                return Err(format!("expected RESP error for {category}, got {other:?}").into());
            }
        }
        // Liveness probe: the connection must survive command errors.
        let pong = send_with_retry(&mut conn, addr, &ping_bytes, 1).await?;
        ops += 1;
        if !matches!(&pong[0], Frame::SimpleString(_)) {
            return Err("PING after error sample did not return a simple string".into());
        }
        match category {
            "wrongtype" => counts.wrongtype += 1,
            "arity" => counts.arity += 1,
            _ => counts.unknown += 1,
        }
        if i + 1 < ERROR_SAMPLES {
            sleep(interval).await;
        }
    }
    Ok((counts, ops, errors))
}

// ---------------------------------------------------------------------------
// Cleanup
// ---------------------------------------------------------------------------

async fn cleanup(addr: SocketAddr, cfg: &KeyConfig) -> Result<(), ConnError> {
    let keys = enumerate_keys(cfg);
    let attempted = keys.len();
    let mut conn = Conn::connect(addr).await?;
    let mut deleted = 0u64;
    // Multi-key DEL, <= 512 keys per command (one response per batch).
    for chunk in keys.chunks(BATCH) {
        let mut args = Vec::with_capacity(chunk.len() + 1);
        args.push(Bytes::from_static(b"DEL"));
        args.extend(chunk.iter().cloned());
        let encoded = encode_one(&args);
        let frames = send_with_retry(&mut conn, addr, &encoded, 1).await?;
        match &frames[0] {
            Frame::Integer(n) => deleted += (*n).max(0) as u64,
            Frame::Error(msg) => {
                return Err(format!("DEL error: {}", String::from_utf8_lossy(msg)).into());
            }
            other => return Err(format!("unexpected DEL response: {other:?}").into()),
        }
    }
    println!("{{\"attempted\":{attempted},\"deleted\":{deleted}}}");
    Ok(())
}

// ---------------------------------------------------------------------------
// Summary
// ---------------------------------------------------------------------------

struct SeedCounts {
    str_keys: usize,
    hot_keys: usize,
    hash_keys: usize,
    list_keys: usize,
    set_keys: usize,
    ttl_keys: usize,
    big_list: usize,
    big_set: usize,
    slow_keys: usize,
}

impl SeedCounts {
    fn from_config(cfg: &KeyConfig) -> Self {
        Self {
            str_keys: cfg.cold_keys,
            hot_keys: cfg.hot_keys,
            hash_keys: HASH_KEYS,
            list_keys: LIST_KEYS,
            set_keys: SET_KEYS,
            ttl_keys: TTL_KEYS,
            big_list: 1,
            big_set: 1,
            slow_keys: cfg.slowlog_keys,
        }
    }

    fn total(&self) -> usize {
        self.str_keys
            + self.hot_keys
            + self.hash_keys
            + self.list_keys
            + self.set_keys
            + self.ttl_keys
            + self.big_list
            + self.big_set
            + self.slow_keys
    }
}

struct Summary {
    seed_counts: SeedCounts,
    waves: Vec<WaveStat>,
    slow_reads: Vec<SlowRead>,
    error_samples: ErrorCounts,
    total_ops: u64,
    total_errors: u64,
    duration_secs: f64,
}

impl Summary {
    /// Final JSON line on stdout. `total_ops` counts every command sent (seed +
    /// waves + slow samples + error samples incl. PING/EXISTS probes);
    /// `total_errors` counts every RESP Error frame received (including the
    /// intentional error samples). Expected RESP errors do not affect exit code.
    fn print(&self) {
        let sc = &self.seed_counts;
        let waves: Vec<String> = self
            .waves
            .iter()
            .map(|w| {
                format!(
                    "{{\"level\":\"{}\",\"clients\":{},\"ops\":{},\"errors\":{},\"secs\":{:.3}}}",
                    w.level.label(),
                    w.clients,
                    w.ops,
                    w.errors,
                    w.secs
                )
            })
            .collect();
        let slow: Vec<String> = self
            .slow_reads
            .iter()
            .map(|r| format!("{{\"command\":\"{}\",\"ms\":{:.3}}}", r.command, r.ms))
            .collect();
        let ec = &self.error_samples;
        println!(
            "{{\"seed_counts\":{{\"str\":{},\"hot\":{},\"hash\":{},\"list\":{},\"set\":{},\"ttl\":{},\"big_list\":{},\"big_set\":{},\"slow\":{}}},\
             \"waves\":[{}],\"slow_reads\":[{}],\"error_samples\":{{\"wrongtype\":{},\"arity\":{},\"unknown\":{}}},\
             \"total_ops\":{},\"total_errors\":{},\"duration_secs\":{:.3}}}",
            sc.str_keys,
            sc.hot_keys,
            sc.hash_keys,
            sc.list_keys,
            sc.set_keys,
            sc.ttl_keys,
            sc.big_list,
            sc.big_set,
            sc.slow_keys,
            waves.join(","),
            slow.join(","),
            ec.wrongtype,
            ec.arity,
            ec.unknown,
            self.total_ops,
            self.total_errors,
            self.duration_secs
        );
    }
}

fn unix_ms() -> u128 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis()
}

// ---------------------------------------------------------------------------
// CLI
// ---------------------------------------------------------------------------

#[derive(Debug, clap::Parser)]
#[command(
    name = "sim_load",
    version,
    about = "Configurable load generator / dashboard traffic simulator for rudis (RESP2)"
)]
struct Args {
    #[arg(long, default_value = "127.0.0.1")]
    host: IpAddr,

    #[arg(long, default_value_t = 6379)]
    port: u16,

    /// Total run duration in seconds (seed + waves + samples).
    #[arg(long, default_value_t = 90, value_parser = clap::value_parser!(u64).range(1..))]
    duration_secs: u64,

    #[arg(long, default_value = "sim:")]
    prefix: String,

    /// Clients during HIGH waves.
    #[arg(long, default_value_t = 16, value_parser = clap::value_parser!(u64).range(1..))]
    concurrency: u64,

    /// Clients during LOW waves.
    #[arg(long, default_value_t = 2, value_parser = clap::value_parser!(u64).range(1..))]
    low_concurrency: u64,

    /// Seconds per LOW/HIGH wave before alternating.
    #[arg(long, default_value_t = 10, value_parser = clap::value_parser!(u64).range(1..))]
    wave_secs: u64,

    /// Commands pipelined per flush per client.
    #[arg(long, default_value_t = 16, value_parser = clap::value_parser!(u64).range(1..))]
    pipeline: u64,

    #[arg(long, default_value_t = 20000, value_parser = clap::value_parser!(u64).range(1..))]
    cold_keys: u64,

    #[arg(long, default_value_t = 8, value_parser = clap::value_parser!(u64).range(1..))]
    hot_keys: u64,

    #[arg(long, default_value_t = 5000, value_parser = clap::value_parser!(u64).range(1..))]
    ttl_ms: u64,

    /// Elements per big:list / members per big:set. Elements are <= 8 B; see the
    /// module memory note before raising this (single-key per-shard eviction).
    #[arg(long, default_value_t = 120000, value_parser = clap::value_parser!(u64).range(1..))]
    big_size: u64,

    /// Tiny keys for the MGET slowlog trigger. Capped below the RESP parser array
    /// limit (1_000_000) so the request frame stays parseable.
    #[arg(long, default_value_t = 200000, value_parser = clap::value_parser!(u64).range(1..=999_999))]
    slowlog_keys: u64,

    /// Seed the key space then exit.
    #[arg(long)]
    seed_only: bool,

    /// Delete every simulated key then exit.
    #[arg(long)]
    cleanup: bool,
}

// ---------------------------------------------------------------------------
// Orchestration
// ---------------------------------------------------------------------------

#[tokio::main]
async fn main() -> Result<(), ConnError> {
    let args = Args::parse();
    let addr = SocketAddr::new(args.host, args.port);
    let cfg = KeyConfig {
        prefix: args.prefix,
        cold_keys: args.cold_keys as usize,
        hot_keys: args.hot_keys as usize,
        big_size: args.big_size as usize,
        slowlog_keys: args.slowlog_keys as usize,
        ttl_ms: args.ttl_ms,
    };

    if args.cleanup {
        cleanup(addr, &cfg).await?;
        return Ok(());
    }

    let shared = Arc::new(Shared {
        addr,
        cfg: cfg.clone(),
        pools: KeyPools::build(&cfg),
        pipeline: args.pipeline as usize,
    });

    let start = Instant::now();
    let seed_stats = seed(&shared).await?;
    let seed_counts = SeedCounts::from_config(&cfg);

    if args.seed_only {
        Summary {
            seed_counts,
            waves: Vec::new(),
            slow_reads: Vec::new(),
            error_samples: ErrorCounts::default(),
            total_ops: seed_stats.ops,
            total_errors: 0,
            duration_secs: start.elapsed().as_secs_f64(),
        }
        .print();
        return Ok(());
    }

    let deadline = start + Duration::from_secs(args.duration_secs);
    let slow_window = Duration::from_secs((args.duration_secs / 2).clamp(1, 20));
    let mut waves = Vec::new();
    let mut total_ops = seed_stats.ops;
    let mut total_errors = 0u64;
    let mut slow_handle = None;
    let mut wave_idx = 0u64;

    // Error samples spread evenly across the wave phase on a dedicated connection.
    let wave_budget = deadline.saturating_duration_since(Instant::now());
    let interval = wave_budget / ERROR_SAMPLES as u32;
    let error_handle = tokio::spawn(error_samples(Arc::clone(&shared), interval));

    while Instant::now() < deadline {
        let wave_start = Instant::now();
        let level = if wave_idx.is_multiple_of(2) {
            Level::Low
        } else {
            Level::High
        };
        let clients = match level {
            Level::Low => args.low_concurrency as usize,
            Level::High => args.concurrency as usize,
        };
        let wave_end = (wave_start + Duration::from_secs(args.wave_secs)).min(deadline);
        println!(
            "[wave {wave_idx}] {} start clients={clients} unix_ms={} elapsed_s={:.3}",
            level.label(),
            unix_ms(),
            wave_start.duration_since(start).as_secs_f64()
        );

        // Launch the slow-read sampler once we enter the final window.
        if slow_handle.is_none() && deadline.saturating_duration_since(wave_start) <= slow_window {
            slow_handle = Some(tokio::spawn(slow_samples(Arc::clone(&shared))));
        }

        let mut handles = Vec::with_capacity(clients);
        for c in 0..clients {
            let client_seed =
                BASE_SEED.wrapping_add(wave_idx.wrapping_mul(1000).wrapping_add(c as u64));
            handles.push(tokio::spawn(wave_client(
                Arc::clone(&shared),
                client_seed,
                wave_end,
            )));
        }
        let mut ops = 0u64;
        let mut errors = 0u64;
        for handle in handles {
            let (o, e) = handle.await??;
            ops += o;
            errors += e;
        }
        let secs = wave_start.elapsed().as_secs_f64();
        println!(
            "[wave {wave_idx}] {} end ops={ops} errors={errors} secs={secs:.3} unix_ms={}",
            level.label(),
            unix_ms()
        );
        waves.push(WaveStat {
            level,
            clients,
            ops,
            errors,
            secs,
        });
        total_ops += ops;
        total_errors += errors;
        wave_idx += 1;
    }

    // Guarantee the sampler runs even if seeding consumed the whole budget.
    if slow_handle.is_none() {
        slow_handle = Some(tokio::spawn(slow_samples(Arc::clone(&shared))));
    }
    let (slow_reads, slow_ops, slow_errors) = match slow_handle {
        Some(handle) => handle.await??,
        None => (Vec::new(), 0, 0),
    };
    let (error_counts, err_ops, err_errors) = error_handle.await??;
    total_ops += slow_ops + err_ops;
    total_errors += slow_errors + err_errors;

    Summary {
        seed_counts,
        waves,
        slow_reads,
        error_samples: error_counts,
        total_ops,
        total_errors,
        duration_secs: start.elapsed().as_secs_f64(),
    }
    .print();
    Ok(())
}

// ---------------------------------------------------------------------------
// Unit tests (no network / server required; run via `cargo test --all-targets`)
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashSet;

    fn small_cfg() -> KeyConfig {
        KeyConfig {
            prefix: "sim:".to_owned(),
            cold_keys: 5,
            hot_keys: 2,
            big_size: 4,
            slowlog_keys: 3,
            ttl_ms: 5000,
        }
    }

    #[test]
    fn enumeration_matches_seed_formula() {
        let cfg = small_cfg();
        let keys = enumerate_keys(&cfg);
        assert_eq!(keys.len(), expected_seed_key_count(&cfg));
        assert_eq!(keys.len(), SeedCounts::from_config(&cfg).total());
        assert_eq!(
            expected_seed_key_count(&cfg),
            5 + 2 + HASH_KEYS + LIST_KEYS + SET_KEYS + TTL_KEYS + 2 + 3
        );
        // Default configuration formula (cold 20k + hot 8 + 192 + ttl 2k + 2 big + slow 200k).
        let default_cfg = KeyConfig {
            prefix: "sim:".to_owned(),
            cold_keys: 20000,
            hot_keys: 8,
            big_size: 120000,
            slowlog_keys: 200000,
            ttl_ms: 5000,
        };
        assert_eq!(expected_seed_key_count(&default_cfg), 222202);
    }

    #[test]
    fn enumeration_contains_all_families_and_boundaries() {
        let cfg = small_cfg();
        let keys = enumerate_keys(&cfg);
        let set: HashSet<Bytes> = keys.iter().cloned().collect();
        assert_eq!(set.len(), keys.len(), "duplicate keys enumerated");
        for expected in [
            Bytes::from("sim:str:0"),
            Bytes::from("sim:str:4"),
            Bytes::from("sim:hot:0"),
            Bytes::from("sim:hot:1"),
            Bytes::from("sim:hash:0"),
            Bytes::from("sim:hash:63"),
            Bytes::from("sim:list:0"),
            Bytes::from("sim:list:63"),
            Bytes::from("sim:set:0"),
            Bytes::from("sim:set:63"),
            Bytes::from("sim:ttl:0"),
            Bytes::from("sim:ttl:1999"),
            Bytes::from("sim:big:list"),
            Bytes::from("sim:big:set"),
            Bytes::from("sim:slow:0"),
            Bytes::from("sim:slow:2"),
        ] {
            assert!(set.contains(&expected), "missing key {expected:?}");
        }
        // miss keys are never written, hence never enumerated for cleanup.
        assert!(!keys.iter().any(|k| k.starts_with(b"sim:miss:")));
    }

    #[test]
    fn prng_is_deterministic_and_bounded() {
        let mut a = Rng::new(42);
        let mut b = Rng::new(42);
        for _ in 0..1000 {
            assert_eq!(a.next_u64(), b.next_u64());
        }
        let mut c = Rng::new(43);
        let mut d = Rng::new(42);
        let mut differs = false;
        for _ in 0..64 {
            if c.next_u64() != d.next_u64() {
                differs = true;
                break;
            }
        }
        assert!(differs, "different seeds must diverge");
        let mut e = Rng::new(7);
        for _ in 0..1000 {
            assert!(e.below(10) < 10);
            assert!(e.index(8) < 8);
        }
        let mut zero = Rng::new(0);
        assert_ne!(zero.next_u64(), 0, "zero seed must be normalized");
    }

    #[test]
    fn command_frames_are_resp2_bulk_arrays() {
        let key = Bytes::from("sim:str:0");
        let val = Bytes::from_static(STR_VALUE);
        let frame = request(&[Bytes::from_static(b"SET"), key.clone(), val.clone()]);
        let Frame::Array(Some(args)) = &frame else {
            panic!("expected array frame");
        };
        assert_eq!(args.len(), 3);
        assert_eq!(args[0], Frame::BulkString(Some(Bytes::from_static(b"SET"))));
        assert_eq!(args[1], Frame::BulkString(Some(key)));
        assert_eq!(args[2], Frame::BulkString(Some(val)));

        let mut buf = BytesMut::new();
        frame.encode(&mut buf);
        let parsed = RespParser::parse(&mut buf)
            .expect("parse ok")
            .expect("complete frame");
        assert_eq!(parsed, frame);
        assert!(buf.is_empty());

        // Arity-error trigger: SET with a single argument.
        let bad = request(&[Bytes::from_static(b"SET"), Bytes::from("sim:str:0")]);
        let Frame::Array(Some(bad_args)) = bad else {
            panic!("expected array frame");
        };
        assert_eq!(bad_args.len(), 2);
    }

    #[test]
    fn mget_frame_targets_slow_keyspace() {
        let frame = mget_request("sim:", 3);
        let Frame::Array(Some(args)) = &frame else {
            panic!("expected array frame");
        };
        assert_eq!(args.len(), 4);
        assert_eq!(
            args[0],
            Frame::BulkString(Some(Bytes::from_static(b"MGET")))
        );
        for (i, arg) in args.iter().skip(1).enumerate() {
            assert_eq!(
                arg,
                &Frame::BulkString(Some(Bytes::from(format!("sim:slow:{i}"))))
            );
        }
        let mut buf = BytesMut::new();
        frame.encode(&mut buf);
        let parsed = RespParser::parse(&mut buf)
            .expect("parse ok")
            .expect("complete frame");
        assert_eq!(parsed, frame);
    }

    #[test]
    fn big_elements_are_unique_and_fit_budget() {
        let elems = big_elements(1000);
        assert_eq!(elems.len(), 1000);
        let mut seen = HashSet::new();
        for elem in &elems {
            assert!(elem.len() <= 8, "element too large: {elem:?}");
            assert!(seen.insert(elem.clone()), "duplicate big element");
        }
    }
}
