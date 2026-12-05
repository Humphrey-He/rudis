use crate::metrics::NamespaceMetrics;
use ahash::RandomState;
use bytes::Bytes;
use parking_lot::{Mutex, RwLock, RwLockReadGuard, RwLockWriteGuard};
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet, VecDeque};
use std::mem::size_of;
use std::ops::Bound;
use std::str::FromStr;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Weak};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};
use thiserror::Error;
use tokio::sync::{watch, Notify};

const DEFAULT_SHARD_COUNT: usize = 64;
const CLEANUP_INTERVAL: Duration = Duration::from_millis(100);
const MAX_SAMPLED_SHARDS: usize = 8;
const MAX_EXPIRED_PER_SHARD_CLEANUP: usize = 64;
const EVICTION_SAMPLE_SIZE: usize = 5;
const ENTRY_OVERHEAD_BYTES: usize = 64;
const MAX_SCAN_RESULTS: usize = 200;
const MAX_SCAN_BATCH: usize = 512;
const STREAM_APPROXIMATE_TRIM_BLOCK: usize = 100;

#[derive(Debug, Error, PartialEq, Eq)]
pub enum DbError {
    #[error("shard count must be a non-zero power of two, got {0}")]
    InvalidShardCount(usize),
}

#[derive(Debug, Error, PartialEq, Eq)]
pub enum ExpirationError {
    #[error("expiration duration exceeds the supported range")]
    OutOfRange,
}

#[derive(Debug, Error, PartialEq, Eq)]
pub enum StorageError {
    #[error("WRONGTYPE Operation against a key holding the wrong kind of value")]
    WrongType,
    #[error("value is not a valid integer")]
    NotInteger,
    #[error("integer operation would overflow")]
    Overflow,
    #[error("ERR Invalid stream ID specified as stream command argument")]
    InvalidStreamId,
    #[error("ERR The ID specified in XADD is equal or smaller than the target stream top item")]
    NonIncreasingStreamId,
    #[error("ERR value is not a valid float")]
    InvalidFloat,
}

#[derive(Debug, Error, PartialEq, Eq)]
pub enum SetIfEqualError {
    #[error(transparent)]
    Storage(#[from] StorageError),
    #[error(transparent)]
    Expiration(#[from] ExpirationError),
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct SetIfEqualOutcome {
    pub updated: bool,
    pub expires_at_unix_ms: Option<u64>,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct ZAddOptions {
    pub nx: bool,
    pub xx: bool,
    pub gt: bool,
    pub lt: bool,
    pub ch: bool,
}

#[derive(Clone, Copy, Debug)]
struct OrderedScore(f64);

impl PartialEq for OrderedScore {
    fn eq(&self, other: &Self) -> bool {
        self.0.to_bits() == other.0.to_bits()
    }
}

impl Eq for OrderedScore {}

impl PartialOrd for OrderedScore {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for OrderedScore {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        self.0.total_cmp(&other.0)
    }
}

#[derive(Clone, Debug)]
struct ZSetMember {
    score: OrderedScore,
    member: Bytes,
}

impl PartialEq for ZSetMember {
    fn eq(&self, other: &Self) -> bool {
        self.score == other.score && self.member == other.member
    }
}

impl Eq for ZSetMember {}

impl PartialOrd for ZSetMember {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for ZSetMember {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        self.score
            .cmp(&other.score)
            .then_with(|| self.member.cmp(&other.member))
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ZSetData {
    scores: HashMap<Bytes, OrderedScore>,
    by_score: BTreeSet<ZSetMember>,
}

impl ZSetData {
    pub fn iter_by_score(&self) -> impl Iterator<Item = (&Bytes, f64)> + '_ {
        self.by_score
            .iter()
            .map(|entry| (&entry.member, entry.score.0))
    }
}

pub type IncrementError = StorageError;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SetCondition {
    Always,
    IfAbsent,
    IfPresent,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct StreamId {
    pub ms: u64,
    pub seq: u64,
}

impl StreamId {
    pub fn parse(value: &[u8]) -> Result<Self, StorageError> {
        let separator = value
            .iter()
            .position(|byte| *byte == b'-')
            .ok_or(StorageError::InvalidStreamId)?;
        if separator == 0 || separator + 1 == value.len() {
            return Err(StorageError::InvalidStreamId);
        }
        let ms = parse_stream_id_component(&value[..separator])?;
        let seq = parse_stream_id_component(&value[separator + 1..])?;
        Ok(Self { ms, seq })
    }
}

impl std::fmt::Display for StreamId {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(formatter, "{}-{}", self.ms, self.seq)
    }
}

impl FromStr for StreamId {
    type Err = StorageError;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        Self::parse(value.as_bytes())
    }
}

fn parse_stream_id_component(value: &[u8]) -> Result<u64, StorageError> {
    if value.is_empty() || !value.iter().all(u8::is_ascii_digit) {
        return Err(StorageError::InvalidStreamId);
    }
    std::str::from_utf8(value)
        .map_err(|_| StorageError::InvalidStreamId)?
        .parse::<u64>()
        .map_err(|_| StorageError::InvalidStreamId)
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum StreamAddId {
    Auto,
    Explicit(StreamId),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum StreamTrim {
    Exact(usize),
    Approximate(usize),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum StreamBound {
    Min,
    Max,
    Inclusive(StreamId),
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StreamEntry {
    pub id: StreamId,
    pub fields: Vec<(Bytes, Bytes)>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StreamData {
    pub last_id: StreamId,
    pub entries: BTreeMap<StreamId, Vec<(Bytes, Bytes)>>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum DataValue {
    String(Bytes),
    Hash(HashMap<Bytes, Bytes>),
    List(VecDeque<Bytes>),
    Set(HashSet<Bytes>),
    ZSet(ZSetData),
    Stream(StreamData),
}

impl DataValue {
    pub fn type_name(&self) -> &'static str {
        match self {
            Self::String(_) => "string",
            Self::Hash(_) => "hash",
            Self::List(_) => "list",
            Self::Set(_) => "set",
            Self::ZSet(_) => "zset",
            Self::Stream(_) => "stream",
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct KeySnapshot {
    pub value: DataValue,
    pub ttl_ms: i64,
    pub size_bytes: usize,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AofSnapshotEntry {
    pub key: Bytes,
    pub value: DataValue,
    pub expires_at_unix_ms: Option<u64>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct KeySummary {
    pub key: Bytes,
    pub value_type: &'static str,
    pub ttl_ms: i64,
    pub size_bytes: usize,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct KeyScanPage {
    pub keys: Vec<KeySummary>,
    pub next_cursor: u64,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct ShardSnapshot {
    pub keys: usize,
    pub memory_bytes: usize,
}

impl DataValue {
    fn estimated_bytes(&self) -> usize {
        match self {
            Self::String(value) => value.len(),
            Self::Hash(fields) => {
                fields
                    .iter()
                    .fold(ENTRY_OVERHEAD_BYTES, |total, (field, value)| {
                        total
                            .saturating_add(field.len())
                            .saturating_add(value.len())
                            .saturating_add(size_of::<Bytes>() * 2)
                            .saturating_add(16)
                    })
            }
            Self::List(values) => values.iter().fold(ENTRY_OVERHEAD_BYTES, |total, value| {
                total
                    .saturating_add(value.len())
                    .saturating_add(size_of::<Bytes>())
            }),
            Self::Set(members) => members.iter().fold(ENTRY_OVERHEAD_BYTES, |total, member| {
                total
                    .saturating_add(member.len())
                    .saturating_add(size_of::<Bytes>())
                    .saturating_add(16)
            }),
            Self::ZSet(zset) => zset
                .by_score
                .iter()
                .fold(ENTRY_OVERHEAD_BYTES, |total, entry| {
                    total
                        .saturating_add(entry.member.len())
                        .saturating_add(size_of::<Bytes>())
                        .saturating_add(size_of::<f64>())
                        .saturating_add(32)
                }),
            Self::Stream(stream) => stream.entries.iter().fold(
                ENTRY_OVERHEAD_BYTES.saturating_add(size_of::<StreamId>()),
                |total, (_id, fields)| {
                    let entry_size = total
                        .saturating_add(size_of::<StreamId>())
                        .saturating_add(size_of::<Vec<(Bytes, Bytes)>>())
                        .saturating_add(16);
                    fields.iter().fold(entry_size, |total, (field, value)| {
                        total
                            .saturating_add(field.len())
                            .saturating_add(value.len())
                            .saturating_add(size_of::<(Bytes, Bytes)>())
                    })
                },
            ),
        }
    }
}

#[derive(Debug)]
pub struct Entry {
    pub value: DataValue,
    pub expires_at: Option<Instant>,
    pub expires_at_unix_ms: Option<u64>,
    estimated_bytes: usize,
    last_access: AtomicU64,
}

impl Entry {
    fn new(
        key: &Bytes,
        value: DataValue,
        expires_at: Option<Instant>,
        expires_at_unix_ms: Option<u64>,
        last_access: u64,
    ) -> Self {
        let estimated_bytes = ENTRY_OVERHEAD_BYTES
            .saturating_add(key.len())
            .saturating_add(value.estimated_bytes());
        Self {
            value,
            expires_at,
            expires_at_unix_ms,
            estimated_bytes,
            last_access: AtomicU64::new(last_access),
        }
    }

    fn recalculate_bytes(&mut self, key: &Bytes) {
        self.estimated_bytes = ENTRY_OVERHEAD_BYTES
            .saturating_add(key.len())
            .saturating_add(self.value.estimated_bytes());
    }
}

struct RetiredEntry {
    _key: Bytes,
    _entry: Entry,
}

type EntryMap = HashMap<Bytes, Entry, RandomState>;
type ExpirationIndex = BTreeSet<(Instant, Bytes)>;

struct Shard {
    entries: EntryMap,
    expiration_index: ExpirationIndex,
    memory_usage: usize,
    memory_limit: Option<usize>,
    evicted_keys: u64,
    namespace_metrics: Arc<NamespaceMetrics>,
    aof_eviction_tracking: Arc<AtomicBool>,
    aof_eviction_events: Arc<Mutex<Vec<Bytes>>>,
}

type StreamWaiterMap = HashMap<Bytes, Vec<Weak<Notify>>, RandomState>;

pub struct StreamSubscription<'a> {
    database: &'a ShardedDb,
    keys: Vec<Bytes>,
    notify: Arc<Notify>,
}

impl StreamSubscription<'_> {
    pub async fn wait(&self) {
        self.notify.notified().await;
    }
}

impl Drop for StreamSubscription<'_> {
    fn drop(&mut self) {
        for key in &self.keys {
            let shard_index = self.database.shard_index(key.as_ref());
            let mut waiters = self.database.stream_waiters[shard_index].lock();
            let mut remove_key = false;
            if let Some(key_waiters) = waiters.get_mut(key) {
                key_waiters.retain(|waiter| {
                    waiter
                        .upgrade()
                        .is_some_and(|registered| !Arc::ptr_eq(&registered, &self.notify))
                });
                remove_key = key_waiters.is_empty();
            }
            if remove_key {
                waiters.remove(key);
            }
        }
    }
}

impl Shard {
    #[cfg(test)]
    fn new(hash_builder: RandomState, memory_limit: Option<usize>) -> Self {
        Self::with_aof_eviction_tracking(
            hash_builder,
            memory_limit,
            Arc::new(NamespaceMetrics::new()),
            Arc::new(AtomicBool::new(false)),
            Arc::new(Mutex::new(Vec::new())),
        )
    }

    fn with_aof_eviction_tracking(
        hash_builder: RandomState,
        memory_limit: Option<usize>,
        namespace_metrics: Arc<NamespaceMetrics>,
        aof_eviction_tracking: Arc<AtomicBool>,
        aof_eviction_events: Arc<Mutex<Vec<Bytes>>>,
    ) -> Self {
        Self {
            entries: HashMap::with_hasher(hash_builder),
            expiration_index: BTreeSet::new(),
            memory_usage: 0,
            memory_limit,
            evicted_keys: 0,
            namespace_metrics,
            aof_eviction_tracking,
            aof_eviction_events,
        }
    }

    fn record_aof_eviction(&self, key: &Bytes) {
        if self.aof_eviction_tracking.load(Ordering::Acquire) {
            self.aof_eviction_events.lock().push(key.clone());
        }
    }

    fn record_entry_size_change(
        &mut self,
        key: &Bytes,
        previous_bytes: usize,
        current_bytes: usize,
        retired_entries: &mut Vec<RetiredEntry>,
    ) {
        if previous_bytes == current_bytes {
            return;
        }

        self.memory_usage = self
            .memory_usage
            .saturating_sub(previous_bytes)
            .saturating_add(current_bytes);
        self.enforce_limit(retired_entries, Some(key));
        let live_bytes = self.entries.get(key).map(|entry| entry.estimated_bytes);
        self.namespace_metrics.record_entry_delta(
            key.as_ref(),
            if live_bytes.is_some() { 0 } else { -1 },
            signed_size_delta(live_bytes.unwrap_or_default(), previous_bytes),
        );
    }

    fn take_if_expired(&mut self, key: &Bytes, now: Instant) -> Option<RetiredEntry> {
        let expired = self
            .entries
            .get(key)
            .and_then(|entry| entry.expires_at)
            .is_some_and(|expires_at| expires_at <= now);
        if expired {
            self.remove_entry(key)
        } else {
            None
        }
    }

    fn remove_entry(&mut self, key: &Bytes) -> Option<RetiredEntry> {
        let removed = self.take_entry(key)?;
        self.namespace_metrics.record_entry_delta(
            removed._key.as_ref(),
            -1,
            negative_bytes(removed._entry.estimated_bytes),
        );
        Some(removed)
    }

    fn take_entry(&mut self, key: &Bytes) -> Option<RetiredEntry> {
        let (key, entry) = self.entries.remove_entry(key)?;
        if let Some(expires_at) = entry.expires_at {
            self.expiration_index.remove(&(expires_at, key.clone()));
        }
        self.memory_usage = self.memory_usage.saturating_sub(entry.estimated_bytes);
        Some(RetiredEntry {
            _key: key,
            _entry: entry,
        })
    }

    fn insert_entry(&mut self, key: Bytes, entry: Entry, retired_entries: &mut Vec<RetiredEntry>) {
        let previous_bytes = if let Some(retired_entry) = self.take_entry(&key) {
            let previous_bytes = retired_entry._entry.estimated_bytes;
            retired_entries.push(retired_entry);
            Some(previous_bytes)
        } else {
            None
        };
        let entry_bytes = entry.estimated_bytes;
        let metric_key = key.clone();
        self.make_room(entry_bytes, retired_entries);
        self.memory_usage = self.memory_usage.saturating_add(entry_bytes);
        if let Some(expires_at) = entry.expires_at {
            self.expiration_index.insert((expires_at, key.clone()));
        }
        self.entries.insert(key, entry);
        self.enforce_limit(retired_entries, Some(&metric_key));
        let current_bytes = self
            .entries
            .get(&metric_key)
            .map(|entry| entry.estimated_bytes);
        let previous_exists = previous_bytes.is_some();
        let previous_bytes = previous_bytes.unwrap_or_default();
        let current_bytes_value = current_bytes.unwrap_or_default();
        let key_delta = match (previous_exists, current_bytes.is_some()) {
            (false, true) => 1,
            (true, false) => -1,
            _ => 0,
        };
        let memory_delta = signed_size_delta(current_bytes_value, previous_bytes);
        if key_delta != 0 || memory_delta != 0 {
            self.namespace_metrics
                .record_entry_delta(metric_key.as_ref(), key_delta, memory_delta);
        }
    }

    fn update_expiration(
        &mut self,
        key: &Bytes,
        expires_at: Instant,
        expires_at_unix_ms: u64,
    ) -> bool {
        let Some(stored_key) = self
            .entries
            .get_key_value(key)
            .map(|(stored_key, _)| stored_key.clone())
        else {
            return false;
        };
        let previous_expiration = {
            let Some(entry) = self.entries.get_mut(key) else {
                return false;
            };
            let previous_expiration = entry.expires_at;
            entry.expires_at = Some(expires_at);
            entry.expires_at_unix_ms = Some(expires_at_unix_ms);
            previous_expiration
        };

        if let Some(previous_expiration) = previous_expiration {
            self.expiration_index
                .remove(&(previous_expiration, stored_key.clone()));
        }
        self.expiration_index.insert((expires_at, stored_key));
        true
    }

    fn make_room(&mut self, additional_bytes: usize, retired_entries: &mut Vec<RetiredEntry>) {
        let Some(memory_limit) = self.memory_limit else {
            return;
        };

        while self.memory_usage.saturating_add(additional_bytes) > memory_limit {
            if !self.evict_lru_sample(retired_entries, None) {
                break;
            }
        }
    }

    fn enforce_limit(
        &mut self,
        retired_entries: &mut Vec<RetiredEntry>,
        untracked_key: Option<&Bytes>,
    ) {
        let Some(memory_limit) = self.memory_limit else {
            return;
        };
        while self.memory_usage > memory_limit {
            if !self.evict_lru_sample(retired_entries, untracked_key) {
                break;
            }
        }
    }

    fn evict_lru_sample(
        &mut self,
        retired_entries: &mut Vec<RetiredEntry>,
        untracked_key: Option<&Bytes>,
    ) -> bool {
        let oldest_key = self
            .entries
            .iter()
            .take(EVICTION_SAMPLE_SIZE)
            .min_by_key(|(_, entry)| entry.last_access.load(Ordering::Relaxed))
            .map(|(key, _)| key.clone());

        if let Some(evicted) = oldest_key.and_then(|key| {
            if untracked_key.is_some_and(|untracked_key| *untracked_key == key) {
                self.take_entry(&key)
            } else {
                self.remove_entry(&key)
            }
        }) {
            self.evicted_keys = self.evicted_keys.saturating_add(1);
            self.record_aof_eviction(&evicted._key);
            retired_entries.push(evicted);
            true
        } else {
            false
        }
    }

    fn set_memory_limit(&mut self, memory_limit: Option<usize>) -> Vec<RetiredEntry> {
        self.memory_limit = memory_limit;
        let Some(memory_limit) = memory_limit else {
            return Vec::new();
        };

        let mut evicted_entries = Vec::new();
        while self.memory_usage > memory_limit {
            let oldest_key = self
                .entries
                .iter()
                .take(EVICTION_SAMPLE_SIZE)
                .min_by_key(|(_, entry)| entry.last_access.load(Ordering::Relaxed))
                .map(|(key, _)| key.clone());
            let Some(entry) = oldest_key.and_then(|key| self.remove_entry(&key)) else {
                break;
            };
            self.evicted_keys = self.evicted_keys.saturating_add(1);
            self.record_aof_eviction(&entry._key);
            evicted_entries.push(entry);
        }
        evicted_entries
    }

    fn clean_expired(&mut self, now: Instant) -> Vec<RetiredEntry> {
        let mut removed = Vec::new();
        let mut processed = 0usize;

        while processed < MAX_EXPIRED_PER_SHARD_CLEANUP {
            let Some((expires_at, _)) = self.expiration_index.first() else {
                break;
            };
            if *expires_at > now {
                break;
            }

            let (expires_at, key) = self
                .expiration_index
                .pop_first()
                .expect("the first expiration index entry remains present");
            processed += 1;
            let is_current_expiration = self
                .entries
                .get(&key)
                .is_some_and(|entry| entry.expires_at == Some(expires_at));
            if is_current_expiration {
                if let Some(entry) = self.remove_entry(&key) {
                    removed.push(entry);
                }
            }
        }

        removed
    }
}

struct ExpiringWriteGuard<'a> {
    // Field order releases the shard lock before dropping a retired entry.
    shard: RwLockWriteGuard<'a, Shard>,
    _retired_entry: Option<RetiredEntry>,
    now: Instant,
}

impl std::ops::Deref for ExpiringWriteGuard<'_> {
    type Target = Shard;

    fn deref(&self) -> &Self::Target {
        &self.shard
    }
}

impl std::ops::DerefMut for ExpiringWriteGuard<'_> {
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.shard
    }
}

pub struct ShardedDb {
    shards: Vec<RwLock<Shard>>,
    stream_waiters: Vec<Mutex<StreamWaiterMap>>,
    hash_builder: RandomState,
    namespace_metrics: Arc<NamespaceMetrics>,
    cleanup_sequence: AtomicU64,
    access_sequence: AtomicU64,
    max_memory_bytes: AtomicUsize,
    max_memory_enabled: AtomicBool,
    aof_eviction_tracking: Arc<AtomicBool>,
    aof_eviction_events: Arc<Mutex<Vec<Bytes>>>,
}

impl ShardedDb {
    pub fn new(shard_count: usize) -> Result<Self, DbError> {
        Self::with_maxmemory(shard_count, None)
    }

    pub fn with_maxmemory(
        shard_count: usize,
        max_memory_bytes: Option<usize>,
    ) -> Result<Self, DbError> {
        Self::with_maxmemory_and_namespace_metrics(
            shard_count,
            max_memory_bytes,
            Arc::new(NamespaceMetrics::new()),
        )
    }

    pub fn with_maxmemory_and_namespace_metrics(
        shard_count: usize,
        max_memory_bytes: Option<usize>,
        namespace_metrics: Arc<NamespaceMetrics>,
    ) -> Result<Self, DbError> {
        if shard_count == 0 || !shard_count.is_power_of_two() {
            return Err(DbError::InvalidShardCount(shard_count));
        }

        let hash_builder = RandomState::new();
        let aof_eviction_tracking = Arc::new(AtomicBool::new(false));
        let aof_eviction_events = Arc::new(Mutex::new(Vec::new()));
        let shards = (0..shard_count)
            .map(|index| {
                let memory_limit = max_memory_bytes
                    .map(|limit| limit / shard_count + usize::from(index < limit % shard_count));
                RwLock::new(Shard::with_aof_eviction_tracking(
                    hash_builder.clone(),
                    memory_limit,
                    Arc::clone(&namespace_metrics),
                    Arc::clone(&aof_eviction_tracking),
                    Arc::clone(&aof_eviction_events),
                ))
            })
            .collect();
        let stream_waiters = (0..shard_count)
            .map(|_| Mutex::new(HashMap::with_hasher(hash_builder.clone())))
            .collect();

        Ok(Self {
            shards,
            stream_waiters,
            hash_builder,
            namespace_metrics,
            cleanup_sequence: AtomicU64::new(0),
            access_sequence: AtomicU64::new(0),
            max_memory_bytes: AtomicUsize::new(max_memory_bytes.unwrap_or_default()),
            max_memory_enabled: AtomicBool::new(max_memory_bytes.is_some_and(|limit| limit > 0)),
            aof_eviction_tracking,
            aof_eviction_events,
        })
    }

    pub fn namespace_metrics(&self) -> &Arc<NamespaceMetrics> {
        &self.namespace_metrics
    }

    /// Enables recording of keys evicted by later writes so AOF can persist them.
    /// Call after replay and before serving AOF-backed commands.
    pub fn enable_aof_eviction_tracking(&self) {
        let mut events = self.aof_eviction_events.lock();
        events.clear();
        self.aof_eviction_tracking.store(true, Ordering::Release);
    }

    /// Drains keys evicted since AOF tracking was enabled.
    pub fn take_aof_evicted_keys(&self) -> Vec<Bytes> {
        std::mem::take(&mut *self.aof_eviction_events.lock())
    }

    pub fn maxmemory(&self) -> Option<usize> {
        self.max_memory_enabled
            .load(Ordering::Acquire)
            .then(|| self.max_memory_bytes.load(Ordering::Relaxed))
    }

    pub fn set_maxmemory(&self, max_memory_bytes: Option<usize>) {
        let max_memory_bytes = max_memory_bytes.filter(|limit| *limit > 0);
        let shard_count = self.shards.len();
        let mut retired_entries = Vec::new();

        for (index, shard) in self.shards.iter().enumerate() {
            let memory_limit = max_memory_bytes
                .map(|limit| limit / shard_count + usize::from(index < limit % shard_count));
            let evicted_entries = {
                let mut shard = shard.write();
                shard.set_memory_limit(memory_limit)
            };
            retired_entries.extend(evicted_entries);
        }

        if let Some(limit) = max_memory_bytes {
            self.max_memory_bytes.store(limit, Ordering::Relaxed);
            self.max_memory_enabled.store(true, Ordering::Release);
        } else {
            self.max_memory_enabled.store(false, Ordering::Release);
        }

        drop(retired_entries);
    }

    pub fn evicted_keys(&self) -> u64 {
        self.shards
            .iter()
            .map(|shard| shard.read().evicted_keys)
            .fold(0_u64, u64::saturating_add)
    }

    pub fn memory_usage(&self) -> usize {
        self.shards
            .iter()
            .map(|shard| shard.read().memory_usage)
            .fold(0usize, usize::saturating_add)
    }

    pub fn shard_count(&self) -> usize {
        self.shards.len()
    }

    /// Copies one shard's live entries for AOF rewriting. Callers serialize and
    /// write the returned values after this method releases the shard lock.
    pub fn aof_snapshot_shard(&self, shard_index: usize) -> Option<Vec<AofSnapshotEntry>> {
        let shard = self.shards.get(shard_index)?;
        let guard = shard.read();
        let now = Instant::now();
        Some(
            guard
                .entries
                .iter()
                .filter(|(_, entry)| entry.expires_at.is_none_or(|deadline| deadline > now))
                .map(|(key, entry)| AofSnapshotEntry {
                    key: key.clone(),
                    value: entry.value.clone(),
                    expires_at_unix_ms: entry.expires_at_unix_ms,
                })
                .collect(),
        )
    }

    pub fn aof_snapshot_key(&self, key: &Bytes) -> Option<AofSnapshotEntry> {
        let shard = &self.shards[self.shard_index(key.as_ref())];
        let guard = shard.read();
        let now = Instant::now();
        guard.entries.get(key).and_then(|entry| {
            entry
                .expires_at
                .is_none_or(|deadline| deadline > now)
                .then(|| AofSnapshotEntry {
                    key: key.clone(),
                    value: entry.value.clone(),
                    expires_at_unix_ms: entry.expires_at_unix_ms,
                })
        })
    }

    pub fn shard_snapshots(&self) -> Vec<ShardSnapshot> {
        self.shards
            .iter()
            .map(|shard| {
                let shard = shard.read();
                ShardSnapshot {
                    keys: shard.entries.len(),
                    memory_bytes: shard.memory_usage,
                }
            })
            .collect()
    }

    /// Collects live matching keys while holding only one shard's read lock.
    /// This is intentionally a full-keyspace operation; callers should prefer SCAN.
    pub fn keys(&self, pattern: &[u8]) -> Vec<Bytes> {
        let mut keys = Vec::new();
        for shard in &self.shards {
            let shard = shard.read();
            let now = Instant::now();
            keys.extend(
                shard
                    .entries
                    .iter()
                    .filter(|(key, entry)| {
                        entry.expires_at.is_none_or(|deadline| deadline > now)
                            && glob_matches(pattern, key.as_ref())
                    })
                    .map(|(key, _)| key.clone()),
            );
        }
        keys
    }

    /// Scans keys from one shard at a time. The cursor packs the shard index
    /// into its high 32 bits and the offset within that shard into its low 32 bits.
    pub fn scan_keys(
        &self,
        cursor: u64,
        pattern: Option<&[u8]>,
        type_filter: Option<&str>,
        limit: usize,
    ) -> KeyScanPage {
        let mut shard_index = usize::try_from(cursor >> 32).unwrap_or(usize::MAX);
        let mut offset = usize::try_from(cursor as u32).unwrap_or(usize::MAX);
        let limit = limit.clamp(1, MAX_SCAN_RESULTS);
        let scan_budget = limit.saturating_mul(4).clamp(64, MAX_SCAN_BATCH);
        let mut keys = Vec::with_capacity(limit);
        let mut scanned = 0usize;

        while shard_index < self.shards.len() {
            let shard = self.shards[shard_index].read();
            let now = Instant::now();
            let shard_len = shard.entries.len();
            if offset >= shard_len {
                shard_index += 1;
                offset = 0;
                continue;
            }
            let mut visited = 0usize;
            let batch_size = (shard_len - offset).min(scan_budget - scanned);

            for (key, entry) in shard.entries.iter().skip(offset).take(batch_size) {
                visited = visited.saturating_add(1);
                scanned = scanned.saturating_add(1);
                if entry.expires_at.is_some_and(|expires_at| expires_at <= now) {
                    continue;
                }
                if pattern.is_some_and(|pattern| !glob_matches(pattern, key.as_ref())) {
                    continue;
                }
                if type_filter.is_some_and(|type_filter| {
                    !entry.value.type_name().eq_ignore_ascii_case(type_filter)
                }) {
                    continue;
                }

                keys.push(KeySummary {
                    key: key.clone(),
                    value_type: entry.value.type_name(),
                    ttl_ms: remaining_ttl_millis(entry.expires_at),
                    size_bytes: entry.estimated_bytes,
                });

                if keys.len() == limit {
                    let next_offset = offset.saturating_add(visited);
                    let next_cursor =
                        scan_cursor_after(shard_index, next_offset, shard_len, self.shards.len());
                    return KeyScanPage { keys, next_cursor };
                }
            }

            if scanned >= scan_budget {
                let next_offset = offset.saturating_add(visited);
                let next_cursor =
                    scan_cursor_after(shard_index, next_offset, shard_len, self.shards.len());
                return KeyScanPage { keys, next_cursor };
            }

            shard_index += 1;
            offset = 0;
        }

        KeyScanPage {
            keys,
            next_cursor: 0,
        }
    }

    pub fn key_snapshot(&self, key: &Bytes) -> Option<KeySnapshot> {
        let shard = &self.shards[self.shard_index(key.as_ref())];
        {
            let guard = shard.read();
            let entry = guard.entries.get(key)?;
            let now = Instant::now();
            if entry.expires_at.is_none_or(|expires_at| expires_at > now) {
                return Some(KeySnapshot {
                    value: entry.value.clone(),
                    ttl_ms: remaining_ttl_millis(entry.expires_at),
                    size_bytes: entry.estimated_bytes,
                });
            }
        }

        drop(self.write_shard_expiring(key));
        None
    }

    pub fn set_value_with_ttl(
        &self,
        key: Bytes,
        value: DataValue,
        ttl: Option<Duration>,
    ) -> Result<(), ExpirationError> {
        let mut retired_entries = Vec::new();
        let shard_index = self.shard_index(key.as_ref());
        let mut shard = self.shards[shard_index].write();
        let now = Instant::now();
        let expires_at = ttl
            .map(|ttl| now.checked_add(ttl).ok_or(ExpirationError::OutOfRange))
            .transpose()?;
        let expires_at_unix_ms = ttl
            .map(|ttl| {
                unix_time_ms()
                    .checked_add(duration_millis(ttl)?)
                    .ok_or(ExpirationError::OutOfRange)
            })
            .transpose()?;
        let entry = Entry::new(
            &key,
            value,
            expires_at,
            expires_at_unix_ms,
            self.next_access(),
        );
        shard.insert_entry(key, entry, &mut retired_entries);
        drop(shard);
        drop(retired_entries);
        Ok(())
    }

    pub fn delete_key(&self, key: &Bytes) -> bool {
        self.delete_many(std::slice::from_ref(key)) > 0
    }

    pub fn set_with_condition(
        &self,
        key: Bytes,
        value: Bytes,
        expiration: Option<Duration>,
        condition: SetCondition,
    ) -> Result<bool, ExpirationError> {
        let mut retired_entries = Vec::new();
        let mut shard = self.write_shard_expiring(&key);
        let now = shard.now;

        let expires_at = match expiration {
            Some(duration) => Some(
                now.checked_add(duration)
                    .ok_or(ExpirationError::OutOfRange)?,
            ),
            None => None,
        };
        let expires_at_unix_ms = match expiration {
            Some(duration) => Some(
                unix_time_ms()
                    .checked_add(duration_millis(duration)?)
                    .ok_or(ExpirationError::OutOfRange)?,
            ),
            None => None,
        };

        let exists = shard.entries.contains_key(&key);
        if (condition == SetCondition::IfAbsent && exists)
            || (condition == SetCondition::IfPresent && !exists)
        {
            return Ok(false);
        }

        let entry = Entry::new(
            &key,
            DataValue::String(value),
            expires_at,
            expires_at_unix_ms,
            self.next_access(),
        );
        shard.insert_entry(key, entry, &mut retired_entries);
        drop(shard);
        drop(retired_entries);
        Ok(true)
    }

    pub fn set_with_condition_at_unix_ms(
        &self,
        key: Bytes,
        value: Bytes,
        timestamp_ms: u64,
        condition: SetCondition,
    ) -> Result<bool, ExpirationError> {
        let mut retired_entries = Vec::new();
        let mut shard = self.write_shard_expiring(&key);
        let now = shard.now;

        let exists = shard.entries.contains_key(&key);
        if (condition == SetCondition::IfAbsent && exists)
            || (condition == SetCondition::IfPresent && !exists)
        {
            return Ok(false);
        }

        let now_unix_ms = unix_time_ms();
        if timestamp_ms <= now_unix_ms {
            let removed_entry = shard.remove_entry(&key);
            drop(shard);
            drop(removed_entry);
            return Ok(true);
        }
        let duration = Duration::from_millis(timestamp_ms - now_unix_ms);
        let expires_at = now
            .checked_add(duration)
            .ok_or(ExpirationError::OutOfRange)?;
        let entry = Entry::new(
            &key,
            DataValue::String(value),
            Some(expires_at),
            Some(timestamp_ms),
            self.next_access(),
        );
        shard.insert_entry(key, entry, &mut retired_entries);
        drop(shard);
        drop(retired_entries);
        Ok(true)
    }

    pub fn delete_if_equal(
        &self,
        key: &Bytes,
        expected_value: &Bytes,
    ) -> Result<bool, StorageError> {
        let mut shard = self.write_shard_expiring(key);
        let Some(entry) = shard.entries.get(key) else {
            return Ok(false);
        };
        match &entry.value {
            DataValue::String(value) if value == expected_value => {}
            DataValue::String(_) => return Ok(false),
            _ => return Err(StorageError::WrongType),
        }

        let removed = shard.remove_entry(key);
        drop(shard);
        drop(removed);
        Ok(true)
    }

    pub fn set_if_equal(
        &self,
        key: Bytes,
        value: Bytes,
        expected_value: &Bytes,
        expiration: Option<Duration>,
    ) -> Result<SetIfEqualOutcome, SetIfEqualError> {
        let mut retired_entries = Vec::new();
        let mut shard = self.write_shard_expiring(&key);
        let Some(entry) = shard.entries.get(&key) else {
            return Ok(SetIfEqualOutcome::default());
        };
        match &entry.value {
            DataValue::String(current) if current == expected_value => {}
            DataValue::String(_) => return Ok(SetIfEqualOutcome::default()),
            _ => return Err(StorageError::WrongType.into()),
        }

        let expires_at = expiration
            .map(|duration| {
                shard
                    .now
                    .checked_add(duration)
                    .ok_or(ExpirationError::OutOfRange)
            })
            .transpose()?;
        let expires_at_unix_ms = expiration
            .map(|duration| {
                unix_time_ms()
                    .checked_add(duration_millis(duration)?)
                    .ok_or(ExpirationError::OutOfRange)
            })
            .transpose()?;
        let entry = Entry::new(
            &key,
            DataValue::String(value),
            expires_at,
            expires_at_unix_ms,
            self.next_access(),
        );
        let expires_at_unix_ms = entry.expires_at_unix_ms;
        shard.insert_entry(key, entry, &mut retired_entries);
        drop(shard);
        drop(retired_entries);
        Ok(SetIfEqualOutcome {
            updated: true,
            expires_at_unix_ms,
        })
    }

    pub fn get(&self, key: &Bytes) -> Result<Option<Bytes>, StorageError> {
        let shard = &self.shards[self.shard_index(key.as_ref())];

        {
            let guard = shard.read();
            let now = Instant::now();
            let Some(entry) = guard.entries.get(key) else {
                return Ok(None);
            };
            if entry.expires_at.is_none_or(|expires_at| expires_at > now) {
                entry
                    .last_access
                    .store(self.next_access(), Ordering::Relaxed);
                return match &entry.value {
                    DataValue::String(value) => Ok(Some(value.clone())),
                    _ => Err(StorageError::WrongType),
                };
            }
        }

        drop(self.write_shard_expiring(key));
        Ok(None)
    }

    pub fn delete_many(&self, keys: &[Bytes]) -> usize {
        if keys.is_empty() {
            return 0;
        }

        let shard_indexes = self.shard_indexes(keys);
        let mut lock_order = shard_indexes.clone();
        lock_order.sort_unstable();
        lock_order.dedup();
        let mut first_retired_entry = None;
        let mut retired_entries = Vec::new();
        let mut guards = self.write_shards(&lock_order);
        let now = Instant::now();
        let mut deleted = 0;

        for (key, shard_index) in keys.iter().zip(shard_indexes) {
            let guard_index = lock_order
                .binary_search(&shard_index)
                .expect("every selected shard is locked");
            let shard = &mut guards[guard_index];
            if let Some(entry) = shard.take_if_expired(key, now) {
                if let Some(previous) = first_retired_entry.replace(entry) {
                    retired_entries.push(previous);
                }
                continue;
            }
            if let Some(entry) = shard.remove_entry(key) {
                deleted += 1;
                if let Some(previous) = first_retired_entry.replace(entry) {
                    retired_entries.push(previous);
                }
            }
        }

        // Destruct potentially large collections after releasing every shard lock.
        drop(guards);
        drop(retired_entries);
        drop(first_retired_entry);
        deleted
    }

    pub fn exists_many(&self, keys: &[Bytes]) -> usize {
        if keys.is_empty() {
            return 0;
        }

        let shard_indexes = self.shard_indexes(keys);
        let mut lock_order = shard_indexes.clone();
        lock_order.sort_unstable();
        lock_order.dedup();
        let mut retired_entries = Vec::new();
        let mut guards = self.write_shards(&lock_order);
        let now = Instant::now();
        let mut found = 0;

        for (key, shard_index) in keys.iter().zip(shard_indexes) {
            let guard_index = lock_order
                .binary_search(&shard_index)
                .expect("every selected shard is locked");
            let shard = &mut guards[guard_index];
            if let Some(entry) = shard.take_if_expired(key, now) {
                retired_entries.push(entry);
            }
            if let Some(entry) = shard.entries.get(key) {
                entry
                    .last_access
                    .store(self.next_access(), Ordering::Relaxed);
                found += 1;
            }
        }
        drop(guards);
        drop(retired_entries);
        found
    }

    pub fn mget(&self, keys: &[Bytes]) -> Vec<Option<Bytes>> {
        if keys.is_empty() {
            return Vec::new();
        }

        let shard_indexes = self.shard_indexes(keys);
        let mut lock_order = shard_indexes.clone();
        lock_order.sort_unstable();
        lock_order.dedup();
        let read_guards = self.read_shards(&lock_order);
        let now = Instant::now();
        let found_expired = keys.iter().zip(&shard_indexes).any(|(key, shard_index)| {
            let guard_index = lock_order
                .binary_search(shard_index)
                .expect("every selected shard is locked");
            read_guards[guard_index]
                .entries
                .get(key)
                .and_then(|entry| entry.expires_at)
                .is_some_and(|expires_at| expires_at <= now)
        });

        if !found_expired {
            let mut values = Vec::with_capacity(keys.len());
            for (key, shard_index) in keys.iter().zip(&shard_indexes) {
                let guard_index = lock_order
                    .binary_search(shard_index)
                    .expect("every selected shard is locked");
                let Some(entry) = read_guards[guard_index].entries.get(key) else {
                    values.push(None);
                    continue;
                };
                entry
                    .last_access
                    .store(self.next_access(), Ordering::Relaxed);
                match &entry.value {
                    DataValue::String(value) => values.push(Some(value.clone())),
                    _ => values.push(None),
                }
            }
            return values;
        }
        drop(read_guards);

        let mut retired_entries = Vec::new();
        let mut write_guards = self.write_shards(&lock_order);
        let now = Instant::now();
        let mut values = Vec::with_capacity(keys.len());
        for (key, shard_index) in keys.iter().zip(shard_indexes) {
            let guard_index = lock_order
                .binary_search(&shard_index)
                .expect("every selected shard is locked");
            let shard = &mut write_guards[guard_index];
            if let Some(entry) = shard.take_if_expired(key, now) {
                retired_entries.push(entry);
            }
            let Some(entry) = shard.entries.get(key) else {
                values.push(None);
                continue;
            };
            entry
                .last_access
                .store(self.next_access(), Ordering::Relaxed);
            match &entry.value {
                DataValue::String(value) => values.push(Some(value.clone())),
                _ => values.push(None),
            }
        }
        drop(write_guards);
        drop(retired_entries);
        values
    }

    pub fn mset(&self, pairs: Vec<(Bytes, Bytes)>) {
        if pairs.is_empty() {
            return;
        }

        let shard_indexes = pairs
            .iter()
            .map(|(key, _)| self.shard_index(key.as_ref()))
            .collect::<Vec<_>>();
        let mut lock_order = shard_indexes.clone();
        lock_order.sort_unstable();
        lock_order.dedup();
        let mut retired_entries = Vec::new();
        let mut guards = self.write_shards(&lock_order);

        for ((key, value), shard_index) in pairs.into_iter().zip(shard_indexes) {
            let guard_index = lock_order
                .binary_search(&shard_index)
                .expect("every selected shard is locked");
            let entry = Entry::new(
                &key,
                DataValue::String(value),
                None,
                None,
                self.next_access(),
            );
            guards[guard_index].insert_entry(key, entry, &mut retired_entries);
        }
        drop(guards);
        drop(retired_entries);
    }

    pub fn hset(&self, key: Bytes, fields: Vec<(Bytes, Bytes)>) -> Result<usize, StorageError> {
        let mut retired_values = Vec::new();
        let mut retired_entries = Vec::new();
        let mut shard = self.write_shard_expiring(&key);

        let previous_bytes = shard.entries.get(&key).map(|entry| entry.estimated_bytes);
        let added = if let Some(previous_bytes) = previous_bytes {
            if !matches!(
                shard.entries.get(&key).map(|entry| &entry.value),
                Some(DataValue::Hash(_))
            ) {
                return Err(StorageError::WrongType);
            }
            if fields.is_empty() {
                return Ok(0);
            }
            let entry = shard
                .entries
                .get_mut(&key)
                .expect("the existing hash entry remains present");
            entry
                .last_access
                .store(self.next_access(), Ordering::Relaxed);
            let DataValue::Hash(hash) = &mut entry.value else {
                return Err(StorageError::WrongType);
            };
            let mut added = 0;
            for (field, value) in fields {
                if let Some(current_value) = hash.get_mut(&field) {
                    retired_values.push(std::mem::replace(current_value, value));
                } else {
                    hash.insert(field, value);
                    added += 1;
                }
            }
            entry
                .last_access
                .store(self.next_access(), Ordering::Relaxed);
            entry.recalculate_bytes(&key);
            let current_bytes = entry.estimated_bytes;
            shard.record_entry_size_change(
                &key,
                previous_bytes,
                current_bytes,
                &mut retired_entries,
            );
            added
        } else {
            if fields.is_empty() {
                return Ok(0);
            }
            let mut hash = HashMap::new();
            let mut added = 0;
            for (field, value) in fields {
                if let Some(current_value) = hash.get_mut(&field) {
                    retired_values.push(std::mem::replace(current_value, value));
                } else {
                    hash.insert(field, value);
                    added += 1;
                }
            }
            let entry = Entry::new(&key, DataValue::Hash(hash), None, None, self.next_access());
            shard.insert_entry(key, entry, &mut retired_entries);
            added
        };
        drop(shard);
        drop(retired_entries);
        drop(retired_values);
        Ok(added)
    }

    pub fn hget(&self, key: &Bytes, field: &Bytes) -> Result<Option<Bytes>, StorageError> {
        self.read_live(key, |value| match value {
            DataValue::Hash(hash) => Ok(hash.get(field).cloned()),
            _ => Err(StorageError::WrongType),
        })
        .map(Option::flatten)
    }

    pub fn hdel(&self, key: &Bytes, fields: &[Bytes]) -> Result<usize, StorageError> {
        let mut retired_fields = Vec::new();
        let mut retired_entries = Vec::new();
        let mut shard = self.write_shard_expiring(key);

        let Some(existing) = shard.entries.get(key) else {
            return Ok(0);
        };
        existing
            .last_access
            .store(self.next_access(), Ordering::Relaxed);
        if !matches!(&existing.value, DataValue::Hash(_)) {
            return Err(StorageError::WrongType);
        }
        if fields.is_empty() {
            return Ok(0);
        }

        let previous_bytes = existing.estimated_bytes;
        let (removed, is_empty, current_bytes) = {
            let entry = shard
                .entries
                .get_mut(key)
                .expect("the checked hash entry remains present");
            let DataValue::Hash(hash) = &mut entry.value else {
                unreachable!("the entry type was checked before mutation")
            };
            let mut removed = 0;
            for field in fields {
                if let Some((removed_field, _)) = hash.remove_entry(field) {
                    retired_fields.push(removed_field);
                    removed += 1;
                }
            }
            let is_empty = hash.is_empty();
            if !is_empty {
                entry
                    .last_access
                    .store(self.next_access(), Ordering::Relaxed);
                entry.recalculate_bytes(key);
            }
            (removed, is_empty, entry.estimated_bytes)
        };
        if is_empty {
            let removed_entry = shard
                .remove_entry(key)
                .expect("the emptied hash entry remains present");
            drop(removed_entry);
        } else {
            shard.record_entry_size_change(
                key,
                previous_bytes,
                current_bytes,
                &mut retired_entries,
            );
        }
        drop(shard);
        drop(retired_entries);
        drop(retired_fields);
        Ok(removed)
    }

    pub fn hgetall(&self, key: &Bytes) -> Result<Vec<(Bytes, Bytes)>, StorageError> {
        self.read_live(key, |value| match value {
            DataValue::Hash(hash) => Ok(hash
                .iter()
                .map(|(field, value)| (field.clone(), value.clone()))
                .collect()),
            _ => Err(StorageError::WrongType),
        })
        .map(Option::unwrap_or_default)
    }

    pub fn lpush(&self, key: Bytes, values: Vec<Bytes>) -> Result<usize, StorageError> {
        self.push_list(key, values, true)
    }

    pub fn rpush(&self, key: Bytes, values: Vec<Bytes>) -> Result<usize, StorageError> {
        self.push_list(key, values, false)
    }

    fn push_list(
        &self,
        key: Bytes,
        values: Vec<Bytes>,
        push_front: bool,
    ) -> Result<usize, StorageError> {
        let mut retired_entries = Vec::new();
        let mut shard = self.write_shard_expiring(&key);

        if let Some(entry) = shard.entries.get(&key) {
            entry
                .last_access
                .store(self.next_access(), Ordering::Relaxed);
            if !matches!(&entry.value, DataValue::List(_)) {
                return Err(StorageError::WrongType);
            }
        }
        if values.is_empty() {
            return Ok(shard
                .entries
                .get(&key)
                .and_then(|entry| match &entry.value {
                    DataValue::List(list) => Some(list.len()),
                    _ => None,
                })
                .unwrap_or(0));
        }

        let length = if let Some(previous_bytes) =
            shard.entries.get(&key).map(|entry| entry.estimated_bytes)
        {
            let entry = shard
                .entries
                .get_mut(&key)
                .expect("the checked list entry remains present");
            let DataValue::List(list) = &mut entry.value else {
                unreachable!("the entry type was checked before mutation")
            };
            for value in values {
                if push_front {
                    list.push_front(value);
                } else {
                    list.push_back(value);
                }
            }
            let length = list.len();
            entry
                .last_access
                .store(self.next_access(), Ordering::Relaxed);
            entry.recalculate_bytes(&key);
            let current_bytes = entry.estimated_bytes;
            shard.record_entry_size_change(
                &key,
                previous_bytes,
                current_bytes,
                &mut retired_entries,
            );
            length
        } else {
            let mut list = VecDeque::new();
            for value in values {
                if push_front {
                    list.push_front(value);
                } else {
                    list.push_back(value);
                }
            }
            let length = list.len();
            let entry = Entry::new(&key, DataValue::List(list), None, None, self.next_access());
            shard.insert_entry(key, entry, &mut retired_entries);
            length
        };
        drop(shard);
        drop(retired_entries);
        Ok(length)
    }

    pub fn lpop(&self, key: &Bytes) -> Result<Option<Bytes>, StorageError> {
        self.pop_list(key, true)
    }

    pub fn rpop(&self, key: &Bytes) -> Result<Option<Bytes>, StorageError> {
        self.pop_list(key, false)
    }

    fn pop_list(&self, key: &Bytes, pop_front: bool) -> Result<Option<Bytes>, StorageError> {
        let mut retired_entries = Vec::new();
        let mut shard = self.write_shard_expiring(key);

        let Some(existing) = shard.entries.get(key) else {
            return Ok(None);
        };
        existing
            .last_access
            .store(self.next_access(), Ordering::Relaxed);
        if !matches!(&existing.value, DataValue::List(_)) {
            return Err(StorageError::WrongType);
        }

        let previous_bytes = existing.estimated_bytes;
        let (popped, is_empty, current_bytes) = {
            let entry = shard
                .entries
                .get_mut(key)
                .expect("the checked list entry remains present");
            let DataValue::List(list) = &mut entry.value else {
                unreachable!("the entry type was checked before mutation")
            };
            let popped = if pop_front {
                list.pop_front()
            } else {
                list.pop_back()
            };
            let is_empty = list.is_empty();
            if !is_empty {
                entry
                    .last_access
                    .store(self.next_access(), Ordering::Relaxed);
                entry.recalculate_bytes(key);
            }
            (popped, is_empty, entry.estimated_bytes)
        };
        if is_empty {
            let removed_entry = shard
                .remove_entry(key)
                .expect("the emptied list entry remains present");
            drop(removed_entry);
        } else {
            shard.record_entry_size_change(
                key,
                previous_bytes,
                current_bytes,
                &mut retired_entries,
            );
        }
        drop(shard);
        drop(retired_entries);
        Ok(popped)
    }

    pub fn lrange(&self, key: &Bytes, start: i64, stop: i64) -> Result<Vec<Bytes>, StorageError> {
        self.read_live(key, |value| match value {
            DataValue::List(list) => {
                let Some((start, stop)) = normalize_range(list.len(), start, stop) else {
                    return Ok(Vec::new());
                };
                Ok(list
                    .iter()
                    .skip(start)
                    .take(stop - start + 1)
                    .cloned()
                    .collect())
            }
            _ => Err(StorageError::WrongType),
        })
        .map(Option::unwrap_or_default)
    }

    pub fn sadd(&self, key: Bytes, members: Vec<Bytes>) -> Result<usize, StorageError> {
        let mut retired_members = Vec::new();
        let mut retired_entries = Vec::new();
        let mut shard = self.write_shard_expiring(&key);

        if let Some(entry) = shard.entries.get(&key) {
            entry
                .last_access
                .store(self.next_access(), Ordering::Relaxed);
            if !matches!(&entry.value, DataValue::Set(_)) {
                return Err(StorageError::WrongType);
            }
        }
        if members.is_empty() {
            return Ok(0);
        }

        let added = if let Some(previous_bytes) =
            shard.entries.get(&key).map(|entry| entry.estimated_bytes)
        {
            let entry = shard
                .entries
                .get_mut(&key)
                .expect("the checked set entry remains present");
            let DataValue::Set(set) = &mut entry.value else {
                unreachable!("the entry type was checked before mutation")
            };
            let mut added = 0;
            for member in members {
                if let Some(previous_member) = set.replace(member) {
                    retired_members.push(previous_member);
                } else {
                    added += 1;
                }
            }
            entry
                .last_access
                .store(self.next_access(), Ordering::Relaxed);
            entry.recalculate_bytes(&key);
            let current_bytes = entry.estimated_bytes;
            shard.record_entry_size_change(
                &key,
                previous_bytes,
                current_bytes,
                &mut retired_entries,
            );
            added
        } else {
            let mut set = HashSet::new();
            let mut added = 0;
            for member in members {
                if let Some(previous_member) = set.replace(member) {
                    retired_members.push(previous_member);
                } else {
                    added += 1;
                }
            }
            let entry = Entry::new(&key, DataValue::Set(set), None, None, self.next_access());
            shard.insert_entry(key, entry, &mut retired_entries);
            added
        };
        drop(shard);
        drop(retired_entries);
        drop(retired_members);
        Ok(added)
    }

    pub fn srem(&self, key: &Bytes, members: &[Bytes]) -> Result<usize, StorageError> {
        let mut retired_members = Vec::new();
        let mut retired_entries = Vec::new();
        let mut shard = self.write_shard_expiring(key);

        let Some(existing) = shard.entries.get(key) else {
            return Ok(0);
        };
        existing
            .last_access
            .store(self.next_access(), Ordering::Relaxed);
        if !matches!(&existing.value, DataValue::Set(_)) {
            return Err(StorageError::WrongType);
        }
        if members.is_empty() {
            return Ok(0);
        }

        let previous_bytes = existing.estimated_bytes;
        let (removed, is_empty, current_bytes) = {
            let entry = shard
                .entries
                .get_mut(key)
                .expect("the checked set entry remains present");
            let DataValue::Set(set) = &mut entry.value else {
                unreachable!("the entry type was checked before mutation")
            };
            let mut removed = 0;
            for member in members {
                if let Some(removed_member) = set.take(member) {
                    retired_members.push(removed_member);
                    removed += 1;
                }
            }
            let is_empty = set.is_empty();
            if !is_empty {
                entry
                    .last_access
                    .store(self.next_access(), Ordering::Relaxed);
                entry.recalculate_bytes(key);
            }
            (removed, is_empty, entry.estimated_bytes)
        };
        if is_empty {
            let removed_entry = shard
                .remove_entry(key)
                .expect("the emptied set entry remains present");
            drop(removed_entry);
        } else {
            shard.record_entry_size_change(
                key,
                previous_bytes,
                current_bytes,
                &mut retired_entries,
            );
        }
        drop(shard);
        drop(retired_entries);
        drop(retired_members);
        Ok(removed)
    }

    pub fn smembers(&self, key: &Bytes) -> Result<Vec<Bytes>, StorageError> {
        self.read_live(key, |value| match value {
            DataValue::Set(set) => Ok(set.iter().cloned().collect()),
            _ => Err(StorageError::WrongType),
        })
        .map(Option::unwrap_or_default)
    }

    pub fn sismember(&self, key: &Bytes, member: &Bytes) -> Result<bool, StorageError> {
        self.read_live(key, |value| match value {
            DataValue::Set(set) => Ok(set.contains(member)),
            _ => Err(StorageError::WrongType),
        })
        .map(|value| value.unwrap_or(false))
    }

    pub fn zadd(
        &self,
        key: Bytes,
        members: Vec<(f64, Bytes)>,
        options: ZAddOptions,
    ) -> Result<usize, StorageError> {
        let normalized = members
            .into_iter()
            .map(|(score, member)| Ok((normalize_zset_score(score)?, member)))
            .collect::<Result<Vec<_>, StorageError>>()?;
        let mut retired_members = Vec::new();
        let mut retired_keys = Vec::new();
        let mut retired_entries = Vec::new();
        let mut shard = self.write_shard_expiring(&key);

        if let Some(entry) = shard.entries.get(&key) {
            entry
                .last_access
                .store(self.next_access(), Ordering::Relaxed);
            if !matches!(&entry.value, DataValue::ZSet(_)) {
                return Err(StorageError::WrongType);
            }
        } else if options.xx {
            return Ok(0);
        }

        let mut entry = match shard.remove_entry(&key) {
            Some(RetiredEntry {
                _key: removed_key,
                _entry: entry,
            }) => {
                retired_keys.push(removed_key);
                entry
            }
            None => Entry::new(
                &key,
                DataValue::ZSet(ZSetData::default()),
                None,
                None,
                self.next_access(),
            ),
        };
        let DataValue::ZSet(zset) = &mut entry.value else {
            unreachable!("the entry type was checked before removal")
        };
        let mut added = 0;
        let mut updated = 0;
        for (score, member) in normalized {
            if let Some(current_score) = zset.scores.get_mut(&member) {
                if options.nx {
                    continue;
                }
                let old_score = *current_score;
                let improves = (options.gt && score > old_score)
                    || (options.lt && score < old_score)
                    || (!options.gt && !options.lt);
                if improves && score != old_score {
                    let old = zset
                        .by_score
                        .take(&ZSetMember {
                            score: old_score,
                            member: member.clone(),
                        })
                        .expect("the score index mirrors the member index");
                    retired_members.push(old.member);
                    *current_score = score;
                    zset.by_score.insert(ZSetMember {
                        score,
                        member: member.clone(),
                    });
                    updated += 1;
                }
            } else if !options.xx {
                zset.scores.insert(member.clone(), score);
                zset.by_score.insert(ZSetMember {
                    score,
                    member: member.clone(),
                });
                added += 1;
            }
        }

        let result = if options.ch { added + updated } else { added };
        if zset.scores.is_empty() {
            let removed_entry = RetiredEntry {
                _key: key.clone(),
                _entry: entry,
            };
            retired_entries.push(removed_entry);
        } else {
            entry
                .last_access
                .store(self.next_access(), Ordering::Relaxed);
            entry.recalculate_bytes(&key);
            shard.insert_entry(key, entry, &mut retired_entries);
        }
        drop(shard);
        drop(retired_entries);
        drop(retired_keys);
        drop(retired_members);
        Ok(result)
    }

    pub fn zrem(&self, key: &Bytes, members: &[Bytes]) -> Result<usize, StorageError> {
        let mut retired_members = Vec::new();
        let mut retired_keys = Vec::new();
        let mut retired_entries = Vec::new();
        let mut shard = self.write_shard_expiring(key);
        let Some(existing) = shard.entries.get(key) else {
            return Ok(0);
        };
        existing
            .last_access
            .store(self.next_access(), Ordering::Relaxed);
        if !matches!(&existing.value, DataValue::ZSet(_)) {
            return Err(StorageError::WrongType);
        }

        let RetiredEntry {
            _key: removed_key,
            _entry: mut entry,
        } = shard
            .remove_entry(key)
            .expect("the checked sorted-set entry remains present");
        let DataValue::ZSet(zset) = &mut entry.value else {
            unreachable!("the entry type was checked before removal")
        };
        let mut removed = 0;
        for member in members {
            if let Some(score) = zset.scores.remove(member) {
                if let Some(index_entry) = zset.by_score.take(&ZSetMember {
                    score,
                    member: member.clone(),
                }) {
                    retired_members.push(index_entry.member);
                }
                removed += 1;
            }
        }
        if !zset.scores.is_empty() {
            entry
                .last_access
                .store(self.next_access(), Ordering::Relaxed);
            entry.recalculate_bytes(key);
            retired_keys.push(removed_key);
            shard.insert_entry(key.clone(), entry, &mut retired_entries);
        } else {
            retired_entries.push(RetiredEntry {
                _key: removed_key,
                _entry: entry,
            });
        }
        drop(shard);
        drop(retired_entries);
        drop(retired_keys);
        drop(retired_members);
        Ok(removed)
    }

    pub fn zscore(&self, key: &Bytes, member: &Bytes) -> Result<Option<f64>, StorageError> {
        self.read_live(key, |value| match value {
            DataValue::ZSet(zset) => Ok(zset.scores.get(member).map(|score| score.0)),
            _ => Err(StorageError::WrongType),
        })
        .map(Option::flatten)
    }

    pub fn zrank(&self, key: &Bytes, member: &Bytes) -> Result<Option<usize>, StorageError> {
        self.read_live(key, |value| match value {
            DataValue::ZSet(zset) => Ok(zset
                .by_score
                .iter()
                .position(|entry| entry.member == *member)),
            _ => Err(StorageError::WrongType),
        })
        .map(Option::flatten)
    }

    pub fn zrange(
        &self,
        key: &Bytes,
        start: i64,
        stop: i64,
    ) -> Result<Vec<(Bytes, f64)>, StorageError> {
        self.read_live(key, |value| match value {
            DataValue::ZSet(zset) => {
                let Some((start, stop)) = normalize_range(zset.by_score.len(), start, stop) else {
                    return Ok(Vec::new());
                };
                Ok(zset
                    .iter_by_score()
                    .skip(start)
                    .take(stop - start + 1)
                    .map(|(member, score)| (member.clone(), score))
                    .collect())
            }
            _ => Err(StorageError::WrongType),
        })
        .map(Option::unwrap_or_default)
    }

    pub fn zrange_by_score(
        &self,
        key: &Bytes,
        minimum: Option<f64>,
        maximum: Option<f64>,
        limit: Option<(usize, usize)>,
    ) -> Result<Vec<(Bytes, f64)>, StorageError> {
        if minimum
            .zip(maximum)
            .is_some_and(|(minimum, maximum)| minimum > maximum)
        {
            return self
                .read_live(key, |value| match value {
                    DataValue::ZSet(_) => Ok(Vec::new()),
                    _ => Err(StorageError::WrongType),
                })
                .map(Option::unwrap_or_default);
        }
        self.read_live(key, |value| match value {
            DataValue::ZSet(zset) => {
                let lower = minimum
                    .map(normalize_zset_score)
                    .transpose()?
                    .map(|score| {
                        Bound::Included(ZSetMember {
                            score,
                            member: Bytes::new(),
                        })
                    })
                    .unwrap_or(Bound::Unbounded);
                let offset = limit.map_or(0, |(offset, _)| offset);
                let count = limit.map(|(_, count)| count).unwrap_or(usize::MAX);
                if count == 0 {
                    return Ok(Vec::new());
                }
                let upper = maximum.map(normalize_zset_score).transpose()?;
                Ok(zset
                    .by_score
                    .range((lower, Bound::Unbounded))
                    .filter(|entry| upper.is_none_or(|upper| entry.score <= upper))
                    .skip(offset)
                    .take(count)
                    .map(|entry| (entry.member.clone(), entry.score.0))
                    .collect())
            }
            _ => Err(StorageError::WrongType),
        })
        .map(Option::unwrap_or_default)
    }

    pub fn zrem_range_by_score(
        &self,
        key: &Bytes,
        minimum: Option<f64>,
        maximum: Option<f64>,
    ) -> Result<usize, StorageError> {
        let minimum = minimum.map(normalize_zset_score).transpose()?;
        let maximum = maximum.map(normalize_zset_score).transpose()?;
        if minimum
            .zip(maximum)
            .is_some_and(|(minimum, maximum)| minimum > maximum)
        {
            return self
                .read_live(key, |value| match value {
                    DataValue::ZSet(_) => Ok(0),
                    _ => Err(StorageError::WrongType),
                })
                .map(|value| value.unwrap_or(0));
        }
        let mut retired_members = Vec::new();
        let mut retired_keys = Vec::new();
        let mut retired_entries = Vec::new();
        let mut shard = self.write_shard_expiring(key);
        let Some(existing) = shard.entries.get(key) else {
            return Ok(0);
        };
        existing
            .last_access
            .store(self.next_access(), Ordering::Relaxed);
        if !matches!(&existing.value, DataValue::ZSet(_)) {
            return Err(StorageError::WrongType);
        }

        let RetiredEntry {
            _key: removed_key,
            _entry: mut entry,
        } = shard
            .remove_entry(key)
            .expect("the checked sorted-set entry remains present");
        let DataValue::ZSet(zset) = &mut entry.value else {
            unreachable!("the entry type was checked before removal")
        };
        let members = zset
            .iter_by_score()
            .filter(|(_, score)| minimum.is_none_or(|minimum| *score >= minimum.0))
            .take_while(|(_, score)| maximum.is_none_or(|maximum| *score <= maximum.0))
            .map(|(member, _)| member.clone())
            .collect::<Vec<_>>();
        let removed = members.len();
        for member in members {
            if let Some(score) = zset.scores.remove(&member) {
                if let Some(index_entry) = zset.by_score.take(&ZSetMember { score, member }) {
                    retired_members.push(index_entry.member);
                }
            }
        }
        if !zset.scores.is_empty() {
            entry
                .last_access
                .store(self.next_access(), Ordering::Relaxed);
            entry.recalculate_bytes(key);
            retired_keys.push(removed_key);
            shard.insert_entry(key.clone(), entry, &mut retired_entries);
        } else {
            retired_entries.push(RetiredEntry {
                _key: removed_key,
                _entry: entry,
            });
        }
        drop(shard);
        drop(retired_entries);
        drop(retired_keys);
        drop(retired_members);
        Ok(removed)
    }

    pub fn zcard(&self, key: &Bytes) -> Result<usize, StorageError> {
        self.read_live(key, |value| match value {
            DataValue::ZSet(zset) => Ok(zset.scores.len()),
            _ => Err(StorageError::WrongType),
        })
        .map(Option::unwrap_or_default)
    }

    pub fn stream_add(
        &self,
        key: &Bytes,
        requested_id: StreamAddId,
        fields: Vec<(Bytes, Bytes)>,
        trim: Option<StreamTrim>,
    ) -> Result<StreamId, StorageError> {
        let mut retired_entries = Vec::new();
        let mut retired_fields = Vec::new();
        let mut shard = self.write_shard_expiring(key);

        let previous_entry_bytes = shard.entries.get(key).map(|entry| entry.estimated_bytes);
        let previous_id = match shard.entries.get(key) {
            Some(entry) => {
                entry
                    .last_access
                    .store(self.next_access(), Ordering::Relaxed);
                match &entry.value {
                    DataValue::Stream(stream) => Some(stream.last_id),
                    _ => return Err(StorageError::WrongType),
                }
            }
            None => None,
        };
        let zero_id = StreamId { ms: 0, seq: 0 };
        let previous_id_or_zero = previous_id.unwrap_or(zero_id);
        let id = match requested_id {
            StreamAddId::Explicit(id) => {
                if id <= previous_id_or_zero {
                    return Err(StorageError::NonIncreasingStreamId);
                }
                id
            }
            StreamAddId::Auto => {
                let now_ms = unix_time_ms();
                if now_ms > previous_id_or_zero.ms {
                    StreamId { ms: now_ms, seq: 0 }
                } else if let Some(seq) = previous_id_or_zero.seq.checked_add(1) {
                    StreamId {
                        ms: previous_id_or_zero.ms,
                        seq,
                    }
                } else if let Some(ms) = previous_id_or_zero.ms.checked_add(1) {
                    StreamId { ms, seq: 0 }
                } else {
                    return Err(StorageError::Overflow);
                }
            }
        };

        if let Some(previous_bytes) = previous_entry_bytes {
            let entry = shard
                .entries
                .get_mut(key)
                .expect("the checked stream entry remains present");
            let DataValue::Stream(stream) = &mut entry.value else {
                unreachable!("the entry type was checked before mutation")
            };
            stream.last_id = id;
            stream.entries.insert(id, fields);
            trim_stream_entries(stream, trim, &mut retired_fields);
            entry
                .last_access
                .store(self.next_access(), Ordering::Relaxed);
            entry.recalculate_bytes(key);
            let current_bytes = entry.estimated_bytes;
            shard.record_entry_size_change(
                key,
                previous_bytes,
                current_bytes,
                &mut retired_entries,
            );
        } else {
            let mut stream = StreamData {
                last_id: id,
                entries: BTreeMap::new(),
            };
            stream.entries.insert(id, fields);
            trim_stream_entries(&mut stream, trim, &mut retired_fields);
            let entry = Entry::new(
                key,
                DataValue::Stream(stream),
                None,
                None,
                self.next_access(),
            );
            shard.insert_entry(key.clone(), entry, &mut retired_entries);
        }
        drop(shard);
        drop(retired_entries);
        drop(retired_fields);
        self.notify_stream_waiters(key);
        Ok(id)
    }

    pub fn stream_len(&self, key: &Bytes) -> Result<usize, StorageError> {
        self.read_live(key, |value| match value {
            DataValue::Stream(stream) => Ok(stream.entries.len()),
            _ => Err(StorageError::WrongType),
        })
        .map(Option::unwrap_or_default)
    }

    pub fn stream_last_id(&self, key: &Bytes) -> Result<Option<StreamId>, StorageError> {
        self.read_live(key, |value| match value {
            DataValue::Stream(stream) => Ok(Some(stream.last_id)),
            _ => Err(StorageError::WrongType),
        })
        .map(Option::unwrap_or_default)
    }

    pub fn stream_read_after(
        &self,
        key: &Bytes,
        id: StreamId,
        count: Option<usize>,
    ) -> Result<Vec<StreamEntry>, StorageError> {
        self.read_live(key, |value| match value {
            DataValue::Stream(stream) => Ok(stream
                .entries
                .range((Bound::Excluded(id), Bound::Unbounded))
                .take(count.unwrap_or(usize::MAX))
                .map(|(id, fields)| StreamEntry {
                    id: *id,
                    fields: fields.clone(),
                })
                .collect()),
            _ => Err(StorageError::WrongType),
        })
        .map(Option::unwrap_or_default)
    }

    pub fn stream_range(
        &self,
        key: &Bytes,
        start: StreamBound,
        end: StreamBound,
        count: Option<usize>,
    ) -> Result<Vec<StreamEntry>, StorageError> {
        let lower = match start {
            StreamBound::Min => Bound::Included(StreamId { ms: 0, seq: 0 }),
            StreamBound::Inclusive(id) => Bound::Included(id),
            StreamBound::Max => Bound::Included(StreamId {
                ms: u64::MAX,
                seq: u64::MAX,
            }),
        };
        let upper = match end {
            StreamBound::Max => Bound::Included(StreamId {
                ms: u64::MAX,
                seq: u64::MAX,
            }),
            StreamBound::Inclusive(id) => Bound::Included(id),
            StreamBound::Min => Bound::Included(StreamId { ms: 0, seq: 0 }),
        };

        self.read_live(key, |value| match value {
            DataValue::Stream(stream) => {
                if count == Some(0) || stream_range_is_empty(start, end) {
                    return Ok(Vec::new());
                }
                Ok(stream
                    .entries
                    .range((lower, upper))
                    .take(count.unwrap_or(usize::MAX))
                    .map(|(id, fields)| StreamEntry {
                        id: *id,
                        fields: fields.clone(),
                    })
                    .collect())
            }
            _ => Err(StorageError::WrongType),
        })
        .map(Option::unwrap_or_default)
    }

    pub fn subscribe_streams(&self, keys: &[Bytes]) -> StreamSubscription<'_> {
        let notify = Arc::new(Notify::new());
        let mut seen = HashSet::with_hasher(self.hash_builder.clone());
        let mut registered_keys = Vec::with_capacity(keys.len());

        for key in keys {
            if !seen.insert(key.clone()) {
                continue;
            }
            let shard_index = self.shard_index(key.as_ref());
            self.stream_waiters[shard_index]
                .lock()
                .entry(key.clone())
                .or_default()
                .push(Arc::downgrade(&notify));
            registered_keys.push(key.clone());
        }

        StreamSubscription {
            database: self,
            keys: registered_keys,
            notify,
        }
    }

    fn notify_stream_waiters(&self, key: &Bytes) {
        let shard_index = self.shard_index(key.as_ref());
        let notifications = {
            let mut waiters = self.stream_waiters[shard_index].lock();
            let mut notifications = Vec::new();
            let mut remove_key = false;
            if let Some(key_waiters) = waiters.get_mut(key) {
                key_waiters.retain(|waiter| {
                    if let Some(notify) = waiter.upgrade() {
                        notifications.push(notify);
                        true
                    } else {
                        false
                    }
                });
                remove_key = key_waiters.is_empty();
            }
            if remove_key {
                waiters.remove(key);
            }
            notifications
        };

        for notify in notifications {
            notify.notify_one();
        }
    }

    fn read_live<T>(
        &self,
        key: &Bytes,
        read: impl FnOnce(&DataValue) -> Result<T, StorageError>,
    ) -> Result<Option<T>, StorageError> {
        let shard = &self.shards[self.shard_index(key.as_ref())];
        {
            let guard = shard.read();
            let now = Instant::now();
            if let Some(entry) = guard.entries.get(key) {
                if entry.expires_at.is_none_or(|expires_at| expires_at > now) {
                    entry
                        .last_access
                        .store(self.next_access(), Ordering::Relaxed);
                    return read(&entry.value).map(Some);
                }
            } else {
                return Ok(None);
            }
        }

        drop(self.write_shard_expiring(key));
        Ok(None)
    }

    pub fn expire_after(&self, key: &Bytes, duration: Duration) -> Result<bool, ExpirationError> {
        if duration.is_zero() {
            return Ok(self.delete_many(std::slice::from_ref(key)) > 0);
        }
        let mut shard = self.write_shard_expiring(key);
        let now = shard.now;
        if !shard.entries.contains_key(key) {
            return Ok(false);
        }
        let expires_at = now
            .checked_add(duration)
            .ok_or(ExpirationError::OutOfRange)?;
        let expires_at_unix_ms = unix_time_ms()
            .checked_add(duration_millis(duration)?)
            .ok_or(ExpirationError::OutOfRange)?;
        Ok(shard.update_expiration(key, expires_at, expires_at_unix_ms))
    }

    pub fn expire_at_unix_ms(&self, key: &Bytes) -> Option<u64> {
        let shard = self.write_shard_expiring(key);
        shard
            .entries
            .get(key)
            .and_then(|entry| entry.expires_at_unix_ms)
    }

    pub fn persist(&self, key: &Bytes) -> bool {
        let mut shard = self.write_shard_expiring(key);
        let Some(entry) = shard.entries.get_mut(key) else {
            return false;
        };
        let Some(expires_at) = entry.expires_at.take() else {
            return false;
        };
        entry.expires_at_unix_ms = None;
        shard.expiration_index.remove(&(expires_at, key.clone()));
        true
    }

    pub fn set_expire_at_unix_ms(
        &self,
        key: &Bytes,
        timestamp_ms: u64,
    ) -> Result<bool, ExpirationError> {
        let mut shard = self.write_shard_expiring(key);
        let now = shard.now;
        let now_unix_ms = unix_time_ms();

        if timestamp_ms <= now_unix_ms {
            let removed_entry = shard.remove_entry(key);
            let removed = removed_entry.is_some();
            drop(shard);
            drop(removed_entry);
            return Ok(removed);
        }
        if !shard.entries.contains_key(key) {
            return Ok(false);
        }
        let duration = Duration::from_millis(timestamp_ms - now_unix_ms);
        let expires_at = now
            .checked_add(duration)
            .ok_or(ExpirationError::OutOfRange)?;
        Ok(shard.update_expiration(key, expires_at, timestamp_ms))
    }

    pub fn ttl(&self, key: &Bytes) -> i64 {
        self.remaining_ttl(key, true)
    }

    pub fn pttl(&self, key: &Bytes) -> i64 {
        self.remaining_ttl(key, false)
    }

    fn remaining_ttl(&self, key: &Bytes, seconds: bool) -> i64 {
        let shard = self.write_shard_expiring(key);
        let now = shard.now;
        let Some(entry) = shard.entries.get(key) else {
            return -2;
        };
        let Some(expires_at) = entry.expires_at else {
            return -1;
        };
        let milliseconds = expires_at.saturating_duration_since(now).as_millis();
        let remaining = if seconds {
            milliseconds.saturating_add(500) / 1_000
        } else {
            milliseconds
        };
        i64::try_from(remaining).unwrap_or(i64::MAX)
    }

    pub fn increment(&self, key: &Bytes, delta: i64) -> Result<i64, IncrementError> {
        let mut retired_entries = Vec::new();
        let mut shard = self.write_shard_expiring(key);

        let (current, expires_at, expires_at_unix_ms) = match shard.entries.get(key) {
            Some(entry) => {
                let value = match &entry.value {
                    DataValue::String(value) => parse_integer(value)?,
                    _ => return Err(StorageError::WrongType),
                };
                (value, entry.expires_at, entry.expires_at_unix_ms)
            }
            None => (0, None, None),
        };
        let next = current.checked_add(delta).ok_or(IncrementError::Overflow)?;

        let entry = Entry::new(
            key,
            DataValue::String(Bytes::from(next.to_string())),
            expires_at,
            expires_at_unix_ms,
            self.next_access(),
        );
        shard.insert_entry(key.clone(), entry, &mut retired_entries);
        drop(shard);
        drop(retired_entries);
        Ok(next)
    }

    pub async fn run_expiry_cleanup(self: Arc<Self>, mut shutdown: watch::Receiver<bool>) {
        let mut interval = tokio::time::interval(CLEANUP_INTERVAL);
        loop {
            tokio::select! {
                _ = interval.tick() => self.clean_expired_sample(),
                changed = shutdown.changed() => {
                    if changed.is_err() || *shutdown.borrow() {
                        break;
                    }
                }
            }
        }
    }

    fn clean_expired_sample(&self) {
        let shard_count = self.shards.len();
        let sample_count = (shard_count / 8).clamp(1, MAX_SAMPLED_SHARDS);
        let sequence = self.cleanup_sequence.fetch_add(1, Ordering::Relaxed);
        let start = sequence as usize & (shard_count - 1);
        let now = Instant::now();

        for offset in 0..sample_count {
            let shard_index = (start + offset) & (shard_count - 1);
            let removed = {
                let mut shard = self.shards[shard_index].write();
                shard.clean_expired(now)
            };
            drop(removed);
        }
    }

    fn write_shard_expiring(&self, key: &Bytes) -> ExpiringWriteGuard<'_> {
        let mut shard = self.shards[self.shard_index(key.as_ref())].write();
        let now = Instant::now();
        let retired_entry = shard.take_if_expired(key, now);
        ExpiringWriteGuard {
            shard,
            _retired_entry: retired_entry,
            now,
        }
    }

    fn shard_index(&self, key: &[u8]) -> usize {
        self.hash_builder.hash_one(key) as usize & (self.shards.len() - 1)
    }

    fn next_access(&self) -> u64 {
        self.access_sequence.fetch_add(1, Ordering::Relaxed)
    }

    fn shard_indexes(&self, keys: &[Bytes]) -> Vec<usize> {
        keys.iter()
            .map(|key| self.shard_index(key.as_ref()))
            .collect()
    }

    fn write_shards<'a>(&'a self, indexes: &[usize]) -> Vec<RwLockWriteGuard<'a, Shard>> {
        indexes
            .iter()
            .map(|index| self.shards[*index].write())
            .collect()
    }

    fn read_shards<'a>(&'a self, indexes: &[usize]) -> Vec<RwLockReadGuard<'a, Shard>> {
        indexes
            .iter()
            .map(|index| self.shards[*index].read())
            .collect()
    }
}

impl Default for ShardedDb {
    fn default() -> Self {
        Self::new(DEFAULT_SHARD_COUNT).expect("default shard count is valid")
    }
}

fn remaining_ttl_millis(expires_at: Option<Instant>) -> i64 {
    let Some(expires_at) = expires_at else {
        return -1;
    };
    i64::try_from(
        expires_at
            .saturating_duration_since(Instant::now())
            .as_millis(),
    )
    .unwrap_or(i64::MAX)
}

fn signed_size_delta(current_bytes: usize, previous_bytes: usize) -> i64 {
    if current_bytes >= previous_bytes {
        i64::try_from(current_bytes - previous_bytes).unwrap_or(i64::MAX)
    } else {
        -i64::try_from(previous_bytes - current_bytes).unwrap_or(i64::MAX)
    }
}

fn negative_bytes(bytes: usize) -> i64 {
    signed_size_delta(0, bytes)
}

fn scan_cursor_after(
    shard_index: usize,
    next_offset: usize,
    shard_length: usize,
    shard_count: usize,
) -> u64 {
    if next_offset >= shard_length {
        if shard_index + 1 == shard_count {
            0
        } else {
            ((shard_index + 1) as u64) << 32
        }
    } else {
        ((shard_index as u64) << 32) | next_offset as u64
    }
}

fn glob_matches(pattern: &[u8], value: &[u8]) -> bool {
    let mut pattern_index = 0;
    let mut value_index = 0;
    let mut star = None;
    while value_index < value.len() {
        if pattern.get(pattern_index) == Some(&b'*') {
            while pattern.get(pattern_index) == Some(&b'*') {
                pattern_index += 1;
            }
            if pattern_index == pattern.len() {
                return true;
            }
            star = Some((pattern_index, value_index));
            continue;
        }
        if let Some(next) = glob_match_byte(pattern, pattern_index, value[value_index]) {
            pattern_index = next;
            value_index += 1;
        } else if let Some((restart, consumed)) = star {
            let consumed = consumed + 1;
            star = Some((restart, consumed));
            pattern_index = restart;
            value_index = consumed;
        } else {
            return false;
        }
    }
    while pattern.get(pattern_index) == Some(&b'*') {
        pattern_index += 1;
    }
    pattern_index == pattern.len()
}

fn glob_match_byte(pattern: &[u8], index: usize, value: u8) -> Option<usize> {
    let token = *pattern.get(index)?;
    if token == b'?' {
        return Some(index + 1);
    }
    if token == b'\\' {
        return match pattern.get(index + 1) {
            Some(literal) => (*literal == value).then_some(index + 2),
            None => (value == b'\\').then_some(index + 1),
        };
    }
    if token != b'[' {
        return (token == value).then_some(index + 1);
    }

    let mut position = index + 1;
    let negate = pattern.get(position) == Some(&b'^');
    position += usize::from(negate);
    let mut matched = false;
    while let Some(&start) = pattern.get(position) {
        if start == b']' {
            position += 1;
            break;
        }
        if start == b'\\' && position + 1 < pattern.len() {
            matched |= pattern[position + 1] == value;
            position += 2;
        } else if pattern.get(position + 1) == Some(&b'-') && position + 2 < pattern.len() {
            let end = pattern[position + 2];
            matched |= start.min(end) <= value && value <= start.max(end);
            position += 3;
        } else {
            matched |= start == value;
            position += 1;
        }
    }
    (matched != negate).then_some(position)
}

pub(crate) fn parse_integer(value: &[u8]) -> Result<i64, IncrementError> {
    let digits = value.strip_prefix(b"-").unwrap_or(value);
    if digits.is_empty()
        || (digits == b"0" && value != b"0")
        || (digits.len() > 1 && digits[0] == b'0')
        || !digits.iter().all(u8::is_ascii_digit)
    {
        return Err(IncrementError::NotInteger);
    }
    std::str::from_utf8(value)
        .map_err(|_| IncrementError::NotInteger)?
        .parse::<i64>()
        .map_err(|_| IncrementError::NotInteger)
}

fn normalize_zset_score(score: f64) -> Result<OrderedScore, StorageError> {
    if score.is_nan() {
        return Err(StorageError::InvalidFloat);
    }
    Ok(OrderedScore(if score == 0.0 { 0.0 } else { score }))
}

fn duration_millis(duration: Duration) -> Result<u64, ExpirationError> {
    u64::try_from(duration.as_millis()).map_err(|_| ExpirationError::OutOfRange)
}

fn unix_time_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis()
        .min(u64::MAX as u128) as u64
}

fn normalize_range(length: usize, start: i64, stop: i64) -> Option<(usize, usize)> {
    if length == 0 {
        return None;
    }
    let length = i128::try_from(length).unwrap_or(i128::MAX);
    let mut start = i128::from(start);
    let mut stop = i128::from(stop);
    if start < 0 {
        start += length;
    }
    if stop < 0 {
        stop += length;
    }
    if start >= length || stop < 0 {
        return None;
    }
    start = start.max(0);
    let start = usize::try_from(start).ok()?;
    let stop = usize::try_from(stop.min(length - 1)).ok()?;
    (start <= stop).then_some((start, stop))
}

fn trim_stream_entries(
    stream: &mut StreamData,
    trim: Option<StreamTrim>,
    retired_fields: &mut Vec<Vec<(Bytes, Bytes)>>,
) {
    let Some(trim) = trim else {
        return;
    };
    let (max_length, approximate) = match trim {
        StreamTrim::Exact(max_length) => (max_length, false),
        StreamTrim::Approximate(max_length) => (max_length, true),
    };

    if approximate {
        let threshold = max_length.saturating_add(STREAM_APPROXIMATE_TRIM_BLOCK);
        while stream.entries.len() > threshold {
            for _ in 0..STREAM_APPROXIMATE_TRIM_BLOCK {
                if stream.entries.len() <= max_length {
                    break;
                }
                if let Some((_, fields)) = stream.entries.pop_first() {
                    retired_fields.push(fields);
                }
            }
        }
    } else {
        while stream.entries.len() > max_length {
            if let Some((_, fields)) = stream.entries.pop_first() {
                retired_fields.push(fields);
            }
        }
    }
}

fn stream_range_is_empty(start: StreamBound, end: StreamBound) -> bool {
    let start_id = match start {
        StreamBound::Min => StreamId { ms: 0, seq: 0 },
        StreamBound::Max => StreamId {
            ms: u64::MAX,
            seq: u64::MAX,
        },
        StreamBound::Inclusive(id) => id,
    };
    let end_id = match end {
        StreamBound::Min => StreamId { ms: 0, seq: 0 },
        StreamBound::Max => StreamId {
            ms: u64::MAX,
            seq: u64::MAX,
        },
        StreamBound::Inclusive(id) => id,
    };
    start_id > end_id
}

#[cfg(test)]
mod tests {
    use super::{
        unix_time_ms, DataValue, DbError, Entry, IncrementError, SetCondition, Shard, ShardedDb,
        StorageError, StreamAddId, StreamBound, StreamId, StreamTrim, ZAddOptions,
        MAX_EXPIRED_PER_SHARD_CLEANUP,
    };
    use bytes::Bytes;
    use std::collections::HashSet;
    use std::sync::Arc;
    use std::thread;
    use std::time::{Duration, Instant};

    #[test]
    fn validates_shard_count_and_defaults_to_sixty_four() {
        assert!(matches!(
            ShardedDb::new(0),
            Err(DbError::InvalidShardCount(0))
        ));
        assert!(matches!(
            ShardedDb::new(3),
            Err(DbError::InvalidShardCount(3))
        ));
        assert_eq!(ShardedDb::default().shard_count(), 64);
    }

    #[test]
    fn scan_keys_pages_results_filters_patterns_and_reports_type_and_ttl() {
        let db = ShardedDb::new(8).unwrap();
        db.set_with_condition(
            Bytes::from_static(b"user:one"),
            Bytes::from_static(b"value"),
            Some(Duration::from_secs(20)),
            SetCondition::Always,
        )
        .unwrap();
        db.set_value_with_ttl(
            Bytes::from_static(b"user:two"),
            super::DataValue::List(vec![Bytes::from_static(b"item")].into()),
            None,
        )
        .unwrap();
        db.set_with_condition(
            Bytes::from_static(b"other"),
            Bytes::from_static(b"ignored"),
            None,
            SetCondition::Always,
        )
        .unwrap();

        let first = db.scan_keys(0, Some(b"user:*"), None, 1);
        assert_eq!(first.keys.len(), 1);
        assert_ne!(first.next_cursor, 0);
        let mut matched_keys = first.keys;
        let mut cursor = first.next_cursor;
        for _ in 0..=db.shard_count() {
            if cursor == 0 {
                break;
            }
            let page = db.scan_keys(cursor, Some(b"user:*"), None, 1);
            matched_keys.extend(page.keys);
            cursor = page.next_cursor;
        }
        assert_eq!(cursor, 0, "scan cursor should reach the end");
        assert_eq!(matched_keys.len(), 2);

        let list = db.scan_keys(0, Some(b"user:*"), Some("list"), 10);
        assert_eq!(list.keys.len(), 1);
        assert_eq!(list.keys[0].value_type, "list");
        assert_eq!(list.keys[0].ttl_ms, -1);

        let snapshot = db.key_snapshot(&Bytes::from_static(b"user:one")).unwrap();
        assert_eq!(snapshot.value.type_name(), "string");
        assert!(snapshot.ttl_ms > 0);
    }

    #[test]
    fn conditional_set_and_expiration_work() {
        let db = ShardedDb::new(4).unwrap();
        let key = Bytes::from_static(b"key");
        let first = db
            .set_with_condition(
                key.clone(),
                Bytes::from_static(b"one"),
                Some(Duration::from_millis(30)),
                SetCondition::IfAbsent,
            )
            .unwrap();
        assert!(first);
        assert!(!db
            .set_with_condition(
                key.clone(),
                Bytes::from_static(b"two"),
                None,
                SetCondition::IfAbsent,
            )
            .unwrap());
        assert_eq!(db.get(&key).unwrap(), Some(Bytes::from_static(b"one")));
        thread::sleep(Duration::from_millis(35));
        assert_eq!(db.get(&key).unwrap(), None);
        assert_eq!(db.ttl(&key), -2);
    }

    #[test]
    fn conditional_set_rechecks_expiration_after_waiting_for_the_shard_lock() {
        let db = Arc::new(ShardedDb::new(4).unwrap());
        let key = Bytes::from_static(b"lock-wait-set");
        db.set_with_condition(
            key.clone(),
            Bytes::from_static(b"old"),
            Some(Duration::from_millis(80)),
            SetCondition::Always,
        )
        .unwrap();

        let shard_index = db.shard_index(key.as_ref());
        let shard_guard = db.shards[shard_index].write();
        let (started_tx, started_rx) = std::sync::mpsc::channel();
        let worker_db = Arc::clone(&db);
        let worker_key = key.clone();
        let worker = thread::spawn(move || {
            started_tx.send(()).unwrap();
            worker_db.set_with_condition(
                worker_key,
                Bytes::from_static(b"new"),
                Some(Duration::from_millis(200)),
                SetCondition::IfAbsent,
            )
        });

        started_rx.recv().unwrap();
        thread::sleep(Duration::from_millis(10));
        thread::sleep(Duration::from_millis(90));
        drop(shard_guard);

        assert!(worker.join().unwrap().unwrap());
        thread::sleep(Duration::from_millis(100));
        assert_eq!(db.get(&key).unwrap(), Some(Bytes::from_static(b"new")));
    }

    #[test]
    fn get_checks_expiration_after_waiting_for_a_shard_read_lock() {
        let db = Arc::new(ShardedDb::new(4).unwrap());
        let key = Bytes::from_static(b"lock-wait-get");
        db.set_with_condition(
            key.clone(),
            Bytes::from_static(b"value"),
            Some(Duration::from_millis(80)),
            SetCondition::Always,
        )
        .unwrap();

        let shard_index = db.shard_index(key.as_ref());
        let shard_guard = db.shards[shard_index].write();
        let (started_tx, started_rx) = std::sync::mpsc::channel();
        let worker_db = Arc::clone(&db);
        let worker_key = key.clone();
        let worker = thread::spawn(move || {
            started_tx.send(()).unwrap();
            worker_db.get(&worker_key)
        });

        started_rx.recv().unwrap();
        thread::sleep(Duration::from_millis(10));
        thread::sleep(Duration::from_millis(90));
        drop(shard_guard);

        assert_eq!(worker.join().unwrap().unwrap(), None);
        assert_eq!(db.get(&key).unwrap(), None);
    }

    #[test]
    fn expire_after_starts_its_ttl_after_waiting_for_the_shard_lock() {
        let db = Arc::new(ShardedDb::new(4).unwrap());
        let key = Bytes::from_static(b"lock-wait-expire");
        db.set_with_condition(
            key.clone(),
            Bytes::from_static(b"value"),
            None,
            SetCondition::Always,
        )
        .unwrap();

        let shard_index = db.shard_index(key.as_ref());
        let shard_guard = db.shards[shard_index].write();
        let (started_tx, started_rx) = std::sync::mpsc::channel();
        let worker_db = Arc::clone(&db);
        let worker_key = key.clone();
        let worker = thread::spawn(move || {
            started_tx.send(()).unwrap();
            worker_db.expire_after(&worker_key, Duration::from_millis(300))
        });

        started_rx.recv().unwrap();
        thread::sleep(Duration::from_millis(10));
        thread::sleep(Duration::from_millis(100));
        drop(shard_guard);

        assert!(worker.join().unwrap().unwrap());
        let shard = &db.shards[shard_index];
        let guard = shard.read();
        let remaining = guard.entries[&key]
            .expires_at
            .unwrap()
            .saturating_duration_since(Instant::now());
        assert!(remaining >= Duration::from_millis(250));
    }

    #[test]
    fn absolute_expiration_is_queryable_and_due_deadlines_delete() {
        let db = ShardedDb::new(4).unwrap();
        let key = Bytes::from_static(b"absolute-expiration");
        db.set_with_condition(
            key.clone(),
            Bytes::from_static(b"value"),
            None,
            SetCondition::Always,
        )
        .unwrap();

        let deadline = unix_time_ms() + 2_000;
        assert_eq!(db.expire_at_unix_ms(&key), None);
        assert!(db.set_expire_at_unix_ms(&key, deadline).unwrap());
        assert_eq!(db.expire_at_unix_ms(&key), Some(deadline));
        assert!(db.ttl(&key) > 0);
        assert!(db.set_expire_at_unix_ms(&key, 0).unwrap());
        assert_eq!(db.get(&key).unwrap(), None);

        let set_key = Bytes::from_static(b"absolute-set");
        assert!(db
            .set_with_condition_at_unix_ms(
                set_key.clone(),
                Bytes::from_static(b"set-value"),
                deadline,
                SetCondition::Always,
            )
            .unwrap());
        assert_eq!(db.expire_at_unix_ms(&set_key), Some(deadline));
        assert_eq!(
            db.get(&set_key).unwrap(),
            Some(Bytes::from_static(b"set-value"))
        );
        assert!(!db
            .set_with_condition_at_unix_ms(
                set_key.clone(),
                Bytes::from_static(b"ignored"),
                deadline,
                SetCondition::IfAbsent,
            )
            .unwrap());
        assert!(db
            .set_with_condition_at_unix_ms(
                set_key.clone(),
                Bytes::from_static(b"expired"),
                0,
                SetCondition::Always,
            )
            .unwrap());
        assert_eq!(db.get(&set_key).unwrap(), None);
        assert!(!db
            .set_expire_at_unix_ms(&Bytes::from_static(b"missing"), deadline)
            .unwrap());
    }

    #[test]
    fn hash_operations_count_changes_and_remove_empty_hashes() {
        let db = ShardedDb::new(4).unwrap();
        let key = Bytes::from_static(b"hash");
        let field_a = Bytes::from_static(b"a");
        let field_b = Bytes::from_static(b"b");
        assert_eq!(
            db.hset(
                key.clone(),
                vec![
                    (field_a.clone(), Bytes::from_static(b"one")),
                    (field_b.clone(), Bytes::from_static(b"two")),
                    (field_a.clone(), Bytes::from_static(b"updated")),
                ],
            ),
            Ok(2)
        );
        assert_eq!(
            db.hget(&key, &field_a),
            Ok(Some(Bytes::from_static(b"updated")))
        );
        assert_eq!(db.hgetall(&key).unwrap().len(), 2);
        assert_eq!(db.hdel(&key, &[field_a.clone(), field_a.clone()]), Ok(1));
        assert_eq!(db.hdel(&key, std::slice::from_ref(&field_b)), Ok(1));
        assert!(db.hgetall(&key).unwrap().is_empty());
        assert_eq!(db.memory_usage(), 0);
    }

    #[test]
    fn list_push_order_pop_and_inclusive_ranges_match_redis() {
        let db = ShardedDb::new(4).unwrap();
        let key = Bytes::from_static(b"list");
        assert_eq!(
            db.lpush(
                key.clone(),
                vec![
                    Bytes::from_static(b"a"),
                    Bytes::from_static(b"b"),
                    Bytes::from_static(b"c"),
                ],
            ),
            Ok(3)
        );
        assert_eq!(
            db.lrange(&key, 0, -1).unwrap(),
            vec![
                Bytes::from_static(b"c"),
                Bytes::from_static(b"b"),
                Bytes::from_static(b"a"),
            ]
        );
        assert_eq!(
            db.lpush(
                key.clone(),
                vec![Bytes::from_static(b"d"), Bytes::from_static(b"e")],
            ),
            Ok(5)
        );
        assert_eq!(
            db.rpush(
                key.clone(),
                vec![Bytes::from_static(b"f"), Bytes::from_static(b"g")],
            ),
            Ok(7)
        );
        assert_eq!(
            db.lrange(&key, -3, -1).unwrap(),
            vec![
                Bytes::from_static(b"a"),
                Bytes::from_static(b"f"),
                Bytes::from_static(b"g"),
            ]
        );
        assert_eq!(
            db.lrange(&key, -100, 2).unwrap(),
            vec![
                Bytes::from_static(b"e"),
                Bytes::from_static(b"d"),
                Bytes::from_static(b"c"),
            ]
        );
        assert!(db.lrange(&key, 9, 12).unwrap().is_empty());
        assert!(db.lrange(&key, 3, 2).unwrap().is_empty());
        assert_eq!(db.lpop(&key), Ok(Some(Bytes::from_static(b"e"))));
        assert_eq!(db.rpop(&key), Ok(Some(Bytes::from_static(b"g"))));
        for _ in 0..5 {
            db.lpop(&key).unwrap();
        }
        assert_eq!(db.lpop(&key), Ok(None));
        assert_eq!(db.memory_usage(), 0);
    }

    #[test]
    fn set_operations_count_changes_and_remove_empty_sets() {
        let db = ShardedDb::new(4).unwrap();
        let key = Bytes::from_static(b"set");
        let a = Bytes::from_static(b"a");
        let b = Bytes::from_static(b"b");
        assert_eq!(
            db.sadd(key.clone(), vec![a.clone(), b.clone(), a.clone()]),
            Ok(2)
        );
        assert_eq!(db.sadd(key.clone(), vec![a.clone()]), Ok(0));
        let members = db
            .smembers(&key)
            .unwrap()
            .into_iter()
            .collect::<HashSet<_>>();
        assert_eq!(
            members,
            [a.clone(), b.clone()].into_iter().collect::<HashSet<_>>()
        );
        assert!(db.sismember(&key, &a).unwrap());
        assert!(!db.sismember(&key, &Bytes::from_static(b"missing")).unwrap());
        assert_eq!(db.srem(&key, &[a.clone(), a.clone()]), Ok(1));
        assert_eq!(db.srem(&key, &[b]), Ok(1));
        assert!(db.smembers(&key).unwrap().is_empty());
        assert_eq!(db.memory_usage(), 0);
    }

    #[test]
    fn structure_operations_return_wrong_type_consistently() {
        let db = ShardedDb::new(4).unwrap();
        let string_key = Bytes::from_static(b"string");
        let other_key = Bytes::from_static(b"other");
        let value = Bytes::from_static(b"value");
        db.set_with_condition(
            string_key.clone(),
            value.clone(),
            None,
            SetCondition::Always,
        )
        .unwrap();
        assert_eq!(
            db.hset(string_key.clone(), vec![]),
            Err(StorageError::WrongType)
        );
        assert_eq!(db.hget(&string_key, &value), Err(StorageError::WrongType));
        assert_eq!(db.hdel(&string_key, &[]), Err(StorageError::WrongType));
        assert_eq!(db.hgetall(&string_key), Err(StorageError::WrongType));
        assert_eq!(
            db.lpush(string_key.clone(), vec![]),
            Err(StorageError::WrongType)
        );
        assert_eq!(
            db.rpush(string_key.clone(), vec![]),
            Err(StorageError::WrongType)
        );
        assert_eq!(db.lpop(&string_key), Err(StorageError::WrongType));
        assert_eq!(db.rpop(&string_key), Err(StorageError::WrongType));
        assert_eq!(db.lrange(&string_key, 0, -1), Err(StorageError::WrongType));
        assert_eq!(
            db.sadd(string_key.clone(), vec![]),
            Err(StorageError::WrongType)
        );
        assert_eq!(db.srem(&string_key, &[]), Err(StorageError::WrongType));
        assert_eq!(db.smembers(&string_key), Err(StorageError::WrongType));
        assert_eq!(
            db.sismember(&string_key, &value),
            Err(StorageError::WrongType)
        );

        db.hset(
            other_key.clone(),
            vec![(value.clone(), Bytes::from_static(b"1"))],
        )
        .unwrap();
        assert_eq!(db.get(&other_key), Err(StorageError::WrongType));
        assert_eq!(db.mget(std::slice::from_ref(&other_key)), vec![None]);
        assert_eq!(db.increment(&other_key, 1), Err(IncrementError::WrongType));
    }

    #[test]
    fn structure_mutations_preserve_ttl() {
        let db = ShardedDb::new(4).unwrap();
        let hash = Bytes::from_static(b"hash-ttl");
        let list = Bytes::from_static(b"list-ttl");
        let set = Bytes::from_static(b"set-ttl");
        db.hset(
            hash.clone(),
            vec![(Bytes::from_static(b"a"), Bytes::from_static(b"1"))],
        )
        .unwrap();
        db.lpush(list.clone(), vec![Bytes::from_static(b"a")])
            .unwrap();
        db.sadd(set.clone(), vec![Bytes::from_static(b"a")])
            .unwrap();
        for key in [&hash, &list, &set] {
            assert!(db.expire_after(key, Duration::from_secs(30)).unwrap());
        }
        let deadlines = [&hash, &list, &set].map(|key| db.expire_at_unix_ms(key).unwrap());

        db.hset(
            hash.clone(),
            vec![(Bytes::from_static(b"b"), Bytes::from_static(b"2"))],
        )
        .unwrap();
        db.rpush(list.clone(), vec![Bytes::from_static(b"b")])
            .unwrap();
        db.sadd(set.clone(), vec![Bytes::from_static(b"b")])
            .unwrap();
        assert_eq!(
            [&hash, &list, &set].map(|key| db.expire_at_unix_ms(key).unwrap()),
            deadlines
        );
    }

    #[test]
    fn memory_accounting_and_sampled_lru_eviction_stay_consistent() {
        let db = ShardedDb::with_maxmemory(4, None).unwrap();
        let hash = Bytes::from_static(b"hash");
        let list = Bytes::from_static(b"list");
        let set = Bytes::from_static(b"set");
        let string = Bytes::from_static(b"string");
        db.hset(
            hash.clone(),
            vec![(Bytes::from_static(b"field"), Bytes::from_static(b"value"))],
        )
        .unwrap();
        db.rpush(list.clone(), vec![Bytes::from_static(b"value")])
            .unwrap();
        db.sadd(set.clone(), vec![Bytes::from_static(b"value")])
            .unwrap();
        db.set_with_condition(
            string.clone(),
            Bytes::from_static(b"value"),
            None,
            SetCondition::Always,
        )
        .unwrap();
        assert!(db.memory_usage() > 0);
        assert_eq!(db.delete_many(&[hash, list, set, string]), 4);
        assert_eq!(db.memory_usage(), 0);

        let eviction_db = ShardedDb::with_maxmemory(4, Some(4 * 240)).unwrap();
        let mut same_shard = Vec::new();
        let mut target_shard = None;
        for index in 0..1000 {
            let key = Bytes::from(format!("evict-{index:04}"));
            let shard = eviction_db.shard_index(key.as_ref());
            if target_shard.is_none_or(|target| target == shard) {
                target_shard = Some(shard);
                same_shard.push(key);
                if same_shard.len() == 3 {
                    break;
                }
            }
        }
        assert_eq!(same_shard.len(), 3);
        let value = Bytes::from(vec![b'x'; 40]);
        for key in same_shard.iter().take(2) {
            eviction_db
                .set_with_condition(key.clone(), value.clone(), None, SetCondition::Always)
                .unwrap();
        }
        assert_eq!(
            eviction_db.get(&same_shard[0]).unwrap(),
            Some(value.clone())
        );
        eviction_db
            .set_with_condition(
                same_shard[2].clone(),
                value.clone(),
                None,
                SetCondition::Always,
            )
            .unwrap();
        assert_eq!(
            eviction_db.get(&same_shard[0]).unwrap(),
            Some(value.clone())
        );
        assert_eq!(eviction_db.get(&same_shard[1]).unwrap(), None);
        assert_eq!(eviction_db.get(&same_shard[2]).unwrap(), Some(value));
        assert!(eviction_db.memory_usage() <= 4 * 240);
    }

    #[test]
    fn aof_eviction_tracking_reports_keys_removed_by_memory_pressure() {
        let db = ShardedDb::with_maxmemory(1, Some(100)).unwrap();
        db.enable_aof_eviction_tracking();

        db.set_value_with_ttl(
            Bytes::from_static(b"a"),
            DataValue::String(Bytes::from_static(b"1")),
            None,
        )
        .unwrap();
        db.set_value_with_ttl(
            Bytes::from_static(b"b"),
            DataValue::String(Bytes::from_static(b"2")),
            None,
        )
        .unwrap();

        assert_eq!(db.take_aof_evicted_keys(), vec![Bytes::from_static(b"a")]);
        assert_eq!(db.get(&Bytes::from_static(b"a")).unwrap(), None);
        assert_eq!(
            db.get(&Bytes::from_static(b"b")).unwrap(),
            Some(Bytes::from_static(b"2"))
        );
    }

    #[test]
    fn sampled_expiration_cleanup_updates_memory_accounting() {
        let db = ShardedDb::new(4).unwrap();
        let key = Bytes::from_static(b"cleanup-memory");
        db.set_with_condition(
            key,
            Bytes::from_static(b"value"),
            Some(Duration::from_millis(1)),
            SetCondition::Always,
        )
        .unwrap();
        assert!(db.memory_usage() > 0);
        thread::sleep(Duration::from_millis(5));
        for _ in 0..64 {
            db.clean_expired_sample();
            if db.memory_usage() == 0 {
                break;
            }
        }
        assert_eq!(db.memory_usage(), 0);
    }

    #[test]
    fn expiration_cleanup_removes_at_most_one_bounded_batch() {
        let now = Instant::now();
        let mut shard = Shard::new(ahash::RandomState::new(), None);
        let entry_count = MAX_EXPIRED_PER_SHARD_CLEANUP + 17;
        for index in 0..entry_count {
            let key = Bytes::from(format!("expired-{index}"));
            let entry = Entry::new(
                &key,
                DataValue::String(Bytes::from_static(b"value")),
                Some(now - Duration::from_millis(1)),
                Some(1),
                index as u64,
            );
            shard.insert_entry(key, entry, &mut Vec::new());
        }
        let memory_before = shard.memory_usage;

        let retired = shard.clean_expired(now);

        assert_eq!(retired.len(), MAX_EXPIRED_PER_SHARD_CLEANUP);
        assert_eq!(shard.entries.len(), 17);
        assert_eq!(shard.expiration_index.len(), 17);
        assert!(shard.memory_usage < memory_before);
        drop(retired);
        drop(shard.clean_expired(now));
        assert!(shard.entries.is_empty());
        assert!(shard.expiration_index.is_empty());
        assert_eq!(shard.memory_usage, 0);
    }

    #[test]
    fn updating_ttl_replaces_the_expiration_index_entry() {
        let db = ShardedDb::new(1).unwrap();
        let key = Bytes::from_static(b"updated-expiration-index");
        db.set_with_condition(
            key.clone(),
            Bytes::from_static(b"value"),
            Some(Duration::from_millis(10)),
            SetCondition::Always,
        )
        .unwrap();
        assert!(db.expire_after(&key, Duration::from_secs(5)).unwrap());

        let shard = &db.shards[0];
        let guard = shard.read();
        assert_eq!(guard.expiration_index.len(), 1);
        assert_eq!(guard.entries.len(), 1);
        drop(guard);

        thread::sleep(Duration::from_millis(20));
        db.clean_expired_sample();
        assert_eq!(db.get(&key).unwrap(), Some(Bytes::from_static(b"value")));
    }

    #[test]
    fn expiration_index_tracks_replacement_deletion_and_eviction() {
        let now = Instant::now();
        let key = Bytes::from_static(b"expiration-index-key");
        let mut shard = Shard::new(ahash::RandomState::new(), None);
        let expiring_entry = Entry::new(
            &key,
            DataValue::String(Bytes::from_static(b"old")),
            Some(now + Duration::from_secs(30)),
            Some(unix_time_ms() + 30_000),
            1,
        );
        shard.insert_entry(key.clone(), expiring_entry, &mut Vec::new());
        assert_eq!(shard.expiration_index.len(), 1);

        let persistent_entry = Entry::new(
            &key,
            DataValue::String(Bytes::from_static(b"new")),
            None,
            None,
            2,
        );
        shard.insert_entry(key.clone(), persistent_entry, &mut Vec::new());
        assert!(shard.expiration_index.is_empty());
        assert!(shard.remove_entry(&key).is_some());
        assert!(shard.expiration_index.is_empty());

        let mut eviction_shard = Shard::new(ahash::RandomState::new(), Some(0));
        let evicted_entry = Entry::new(
            &key,
            DataValue::String(Bytes::from_static(b"evicted")),
            Some(now + Duration::from_secs(30)),
            Some(unix_time_ms() + 30_000),
            3,
        );
        eviction_shard.insert_entry(key, evicted_entry, &mut Vec::new());
        assert!(eviction_shard.entries.is_empty());
        assert!(eviction_shard.expiration_index.is_empty());
        assert_eq!(eviction_shard.memory_usage, 0);
    }

    #[test]
    fn mset_and_mget_preserve_order_and_duplicate_keys() {
        let db = ShardedDb::new(8).unwrap();
        let first = Bytes::from_static(b"first");
        let second = Bytes::from_static(b"second");
        db.mset(vec![
            (first.clone(), Bytes::from_static(b"1")),
            (second.clone(), Bytes::from_static(b"2")),
        ]);
        assert_eq!(
            db.mget(&[second.clone(), first.clone(), second]),
            vec![
                Some(Bytes::from_static(b"2")),
                Some(Bytes::from_static(b"1")),
                Some(Bytes::from_static(b"2")),
            ]
        );
    }

    #[test]
    fn increments_are_atomic_and_preserve_expiry() {
        let db = Arc::new(ShardedDb::new(4).unwrap());
        let key = Bytes::from_static(b"counter");
        db.set_with_condition(
            key.clone(),
            Bytes::from_static(b"0"),
            Some(Duration::from_secs(10)),
            SetCondition::Always,
        )
        .unwrap();

        let workers = (0..4)
            .map(|_| {
                let db = Arc::clone(&db);
                let key = key.clone();
                thread::spawn(move || {
                    for _ in 0..1000 {
                        db.increment(&key, 1).unwrap();
                    }
                })
            })
            .collect::<Vec<_>>();
        for worker in workers {
            worker.join().unwrap();
        }
        assert_eq!(db.get(&key).unwrap(), Some(Bytes::from_static(b"4000")));
        assert!(db.ttl(&key) > 0);
        assert_eq!(db.increment(&Bytes::from_static(b"bad"), 1), Ok(1));
        db.set_with_condition(
            Bytes::from_static(b"bad"),
            Bytes::from_static(b"text"),
            None,
            SetCondition::Always,
        )
        .unwrap();
        assert_eq!(
            db.increment(&Bytes::from_static(b"bad"), 1),
            Err(IncrementError::NotInteger)
        );
    }

    #[test]
    fn multi_key_commands_count_duplicates_and_skip_expired_keys() {
        let db = ShardedDb::new(4).unwrap();
        let key = Bytes::from_static(b"a");
        db.set_with_condition(
            key.clone(),
            Bytes::from_static(b"x"),
            Some(Duration::from_millis(1)),
            SetCondition::Always,
        )
        .unwrap();
        thread::sleep(Duration::from_millis(3));
        assert_eq!(db.exists_many(&[key.clone(), key.clone()]), 0);
        assert_eq!(db.delete_many(&[key.clone(), key]), 0);
    }

    #[test]
    fn stream_ids_parse_and_format_without_losing_u64_precision() {
        let id = StreamId {
            ms: u64::MAX,
            seq: u64::MAX - 1,
        };
        assert_eq!(id.to_string(), format!("{}-{}", u64::MAX, u64::MAX - 1));
        assert_eq!(StreamId::parse(id.to_string().as_bytes()), Ok(id));
        assert_eq!(
            "12-34".parse::<StreamId>(),
            Ok(StreamId { ms: 12, seq: 34 })
        );
        assert_eq!(StreamId::parse(b"12-*"), Err(StorageError::InvalidStreamId));
        assert_eq!(
            StreamId::parse(b"12-34-56"),
            Err(StorageError::InvalidStreamId)
        );
    }

    #[test]
    fn stream_add_orders_ids_trims_and_reads_inclusive_and_exclusive_ranges() {
        let db = ShardedDb::new(4).unwrap();
        let key = Bytes::from_static(b"events");
        let fields =
            |value: &'static [u8]| vec![(Bytes::from_static(b"field"), Bytes::from_static(value))];
        let first = StreamId { ms: 10, seq: 0 };
        let second = StreamId { ms: 10, seq: 1 };
        let third = StreamId { ms: 11, seq: 0 };

        assert_eq!(
            db.stream_add(&key, StreamAddId::Explicit(first), fields(b"a"), None),
            Ok(first)
        );
        assert_eq!(
            db.stream_add(&key, StreamAddId::Explicit(second), fields(b"b"), None),
            Ok(second)
        );
        assert_eq!(
            db.stream_add(
                &key,
                StreamAddId::Explicit(first),
                fields(b"duplicate"),
                None
            ),
            Err(StorageError::NonIncreasingStreamId)
        );
        assert_eq!(
            db.stream_add(
                &key,
                StreamAddId::Explicit(third),
                fields(b"c"),
                Some(StreamTrim::Exact(2)),
            ),
            Ok(third)
        );

        assert_eq!(db.stream_len(&key), Ok(2));
        assert_eq!(db.stream_last_id(&key), Ok(Some(third)));
        assert_eq!(
            db.stream_read_after(&key, first, None)
                .unwrap()
                .iter()
                .map(|entry| entry.id)
                .collect::<Vec<_>>(),
            vec![second, third]
        );
        assert_eq!(
            db.stream_range(
                &key,
                StreamBound::Inclusive(second),
                StreamBound::Inclusive(second),
                None,
            )
            .unwrap()
            .iter()
            .map(|entry| entry.id)
            .collect::<Vec<_>>(),
            vec![second]
        );
        assert_eq!(
            db.stream_range(&key, StreamBound::Inclusive(third), StreamBound::Min, None),
            Ok(Vec::new())
        );
    }

    #[test]
    fn stream_auto_ids_remain_monotonic_and_mutations_preserve_ttl() {
        let db = ShardedDb::new(4).unwrap();
        let key = Bytes::from_static(b"auto-stream");
        let first = db
            .stream_add(&key, StreamAddId::Auto, Vec::new(), None)
            .unwrap();
        assert!(db.expire_after(&key, Duration::from_secs(30)).unwrap());
        let expiration = db.expire_at_unix_ms(&key);
        let second = db
            .stream_add(&key, StreamAddId::Auto, Vec::new(), None)
            .unwrap();
        assert!(second > first);
        assert_eq!(db.expire_at_unix_ms(&key), expiration);
        assert_eq!(db.stream_last_id(&key), Ok(Some(second)));
    }

    #[test]
    fn stream_approximate_trim_is_bounded_and_delete_releases_memory() {
        let db = ShardedDb::new(4).unwrap();
        let key = Bytes::from_static(b"trimmed-stream");
        for ms in 1..=450 {
            db.stream_add(
                &key,
                StreamAddId::Explicit(StreamId { ms, seq: 0 }),
                vec![(Bytes::from_static(b"f"), Bytes::from_static(b"v"))],
                Some(StreamTrim::Approximate(100)),
            )
            .unwrap();
        }
        assert!((100..=200).contains(&db.stream_len(&key).unwrap()));
        assert_eq!(db.key_snapshot(&key).unwrap().value.type_name(), "stream");
        assert!(db.memory_usage() > 0);
        assert!(db.delete_key(&key));
        assert_eq!(db.memory_usage(), 0);
    }

    #[test]
    fn stream_commands_preserve_wrongtype_and_empty_key_semantics() {
        let db = ShardedDb::new(4).unwrap();
        let missing = Bytes::from_static(b"missing-stream");
        let string = Bytes::from_static(b"string-key");
        db.set_with_condition(
            string.clone(),
            Bytes::from_static(b"value"),
            None,
            SetCondition::Always,
        )
        .unwrap();

        assert_eq!(db.stream_len(&missing), Ok(0));
        assert_eq!(db.stream_last_id(&missing), Ok(None));
        assert!(db
            .stream_range(&missing, StreamBound::Min, StreamBound::Max, None)
            .unwrap()
            .is_empty());
        assert_eq!(db.stream_len(&string), Err(StorageError::WrongType));
        assert_eq!(db.stream_last_id(&string), Err(StorageError::WrongType));
        assert_eq!(
            db.stream_read_after(&string, StreamId { ms: 0, seq: 0 }, Some(0)),
            Err(StorageError::WrongType)
        );
        assert_eq!(
            db.stream_range(&string, StreamBound::Max, StreamBound::Min, Some(0)),
            Err(StorageError::WrongType)
        );
        assert_eq!(
            db.stream_add(&string, StreamAddId::Auto, Vec::new(), None),
            Err(StorageError::WrongType)
        );
    }

    #[test]
    fn zset_counts_changed_pairs_and_preserves_ordered_indexes() {
        let db = ShardedDb::new(4).unwrap();
        let key = Bytes::from_static(b"ranked");
        assert_eq!(
            db.zadd(
                key.clone(),
                vec![
                    (1.0, Bytes::from_static(b"b")),
                    (2.0, Bytes::from_static(b"a")),
                    (3.0, Bytes::from_static(b"b")),
                ],
                ZAddOptions {
                    ch: true,
                    ..ZAddOptions::default()
                },
            ),
            Ok(3)
        );
        assert_eq!(
            db.zrange(&key, 0, -1),
            Ok(vec![
                (Bytes::from_static(b"a"), 2.0),
                (Bytes::from_static(b"b"), 3.0),
            ])
        );
        assert_eq!(db.zrank(&key, &Bytes::from_static(b"b")), Ok(Some(1)));
        assert_eq!(
            db.zrange_by_score(&key, Some(3.0), Some(2.0), None),
            Ok(vec![])
        );
        assert_eq!(
            db.zadd(
                Bytes::from_static(b"absent"),
                vec![(1.0, Bytes::from_static(b"member"))],
                ZAddOptions {
                    xx: true,
                    ..ZAddOptions::default()
                },
            ),
            Ok(0)
        );
        assert!(db.key_snapshot(&Bytes::from_static(b"absent")).is_none());
    }

    #[tokio::test]
    async fn stream_subscription_catches_writes_before_wait_and_unregisters_on_drop() {
        let db = ShardedDb::new(4).unwrap();
        let key = Bytes::from_static(b"subscribed-stream");
        let subscription = db.subscribe_streams(&[key.clone(), key.clone()]);
        let shard_index = db.shard_index(key.as_ref());
        assert_eq!(db.stream_waiters[shard_index].lock()[&key].len(), 1);

        db.stream_add(&key, StreamAddId::Auto, Vec::new(), None)
            .unwrap();
        tokio::time::timeout(Duration::from_secs(1), subscription.wait())
            .await
            .expect("the write should leave a notification permit");
        assert_eq!(db.stream_len(&key), Ok(1));
        drop(subscription);
        assert!(!db.stream_waiters[shard_index].lock().contains_key(&key));
    }
}
