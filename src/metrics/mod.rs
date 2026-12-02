use std::time::{Duration, SystemTime, UNIX_EPOCH};
use std::{
    net::SocketAddr,
    sync::atomic::{AtomicU64, Ordering},
};

const SLOWLOG_CAPACITY: usize = 128;
const SLOWLOG_COMMAND_BYTES: usize = 32;
const SLOWLOG_CLIENT_ADDR_BYTES: usize = 48;
const DEFAULT_SLOWLOG_THRESHOLD_MICROS: u64 = 10_000;
const COUNTER_STRIPES: usize = 64;
const COMMAND_NAMES: [&str; 27] = [
    "PING",
    "ECHO",
    "GET",
    "SET",
    "HSET",
    "HGET",
    "HDEL",
    "HGETALL",
    "LPUSH",
    "RPUSH",
    "LPOP",
    "RPOP",
    "LRANGE",
    "SADD",
    "SREM",
    "SMEMBERS",
    "SISMEMBER",
    "DEL",
    "EXISTS",
    "EXPIRE",
    "PEXPIREAT",
    "TTL",
    "INCR",
    "DECR",
    "MGET",
    "MSET",
    "OTHER",
];

static NEXT_COUNTER_STRIPE: AtomicU64 = AtomicU64::new(0);

thread_local! {
    static COUNTER_STRIPE_INDEX: usize =
        (NEXT_COUNTER_STRIPE.fetch_add(1, Ordering::Relaxed) as usize) % COUNTER_STRIPES;
}

struct SlowlogSlot {
    sequence: AtomicU64,
    timestamp_ms: AtomicU64,
    duration_micros: AtomicU64,
    shard_id: AtomicU64,
    command_len: AtomicU64,
    command: [AtomicU64; SLOWLOG_COMMAND_BYTES / 8],
    client_addr_len: AtomicU64,
    client_addr: [AtomicU64; SLOWLOG_CLIENT_ADDR_BYTES / 8],
}

impl SlowlogSlot {
    fn new() -> Self {
        Self {
            sequence: AtomicU64::new(0),
            timestamp_ms: AtomicU64::new(0),
            duration_micros: AtomicU64::new(0),
            shard_id: AtomicU64::new(u64::MAX),
            command_len: AtomicU64::new(0),
            command: std::array::from_fn(|_| AtomicU64::new(0)),
            client_addr_len: AtomicU64::new(0),
            client_addr: std::array::from_fn(|_| AtomicU64::new(0)),
        }
    }
}

struct ShardMetrics {
    keys: AtomicU64,
    memory_bytes: AtomicU64,
}

struct CommandCounter {
    calls: AtomicU64,
    total_duration_micros: AtomicU64,
}

impl CommandCounter {
    fn new() -> Self {
        Self {
            calls: AtomicU64::new(0),
            total_duration_micros: AtomicU64::new(0),
        }
    }
}

#[repr(align(64))]
struct CounterStripe {
    total_commands: AtomicU64,
    keyspace_hits: AtomicU64,
    keyspace_misses: AtomicU64,
    commands: [CommandCounter; COMMAND_NAMES.len()],
}

impl CounterStripe {
    fn new() -> Self {
        Self {
            total_commands: AtomicU64::new(0),
            keyspace_hits: AtomicU64::new(0),
            keyspace_misses: AtomicU64::new(0),
            commands: std::array::from_fn(|_| CommandCounter::new()),
        }
    }
}

impl ShardMetrics {
    fn new() -> Self {
        Self {
            keys: AtomicU64::new(0),
            memory_bytes: AtomicU64::new(0),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SlowlogEntry {
    pub id: u64,
    pub timestamp_ms: u64,
    pub duration_micros: u64,
    pub command: String,
    pub shard_id: Option<usize>,
    pub client_addr: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CommandStat {
    pub command: &'static str,
    pub calls: u64,
    pub average_duration_micros: u64,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct ShardSnapshot {
    pub keys: u64,
    pub memory_bytes: u64,
}

/// Low-overhead counters shared by command execution, the TCP server, and the admin API.
pub struct MetricsRegistry {
    counters: [CounterStripe; COUNTER_STRIPES],
    active_connections: AtomicU64,
    slowlog_sequence: AtomicU64,
    slowlog_clear_sequence: AtomicU64,
    slowlog_threshold_micros: AtomicU64,
    slowlog: [SlowlogSlot; SLOWLOG_CAPACITY],
    shards: Vec<ShardMetrics>,
}

impl MetricsRegistry {
    pub fn new(shard_count: usize) -> Self {
        Self {
            counters: std::array::from_fn(|_| CounterStripe::new()),
            active_connections: AtomicU64::new(0),
            slowlog_sequence: AtomicU64::new(0),
            slowlog_clear_sequence: AtomicU64::new(0),
            slowlog_threshold_micros: AtomicU64::new(DEFAULT_SLOWLOG_THRESHOLD_MICROS),
            slowlog: std::array::from_fn(|_| SlowlogSlot::new()),
            shards: (0..shard_count).map(|_| ShardMetrics::new()).collect(),
        }
    }

    pub fn total_commands(&self) -> u64 {
        self.counters.iter().fold(0, |total, stripe| {
            total.saturating_add(stripe.total_commands.load(Ordering::Relaxed))
        })
    }

    pub fn active_connections(&self) -> u64 {
        self.active_connections.load(Ordering::Relaxed)
    }

    pub fn keyspace_hits(&self) -> u64 {
        self.counters.iter().fold(0, |total, stripe| {
            total.saturating_add(stripe.keyspace_hits.load(Ordering::Relaxed))
        })
    }

    pub fn keyspace_misses(&self) -> u64 {
        self.counters.iter().fold(0, |total, stripe| {
            total.saturating_add(stripe.keyspace_misses.load(Ordering::Relaxed))
        })
    }

    pub fn record_keyspace_access(&self, hits: u64, misses: u64) {
        let stripe = self.current_counter_stripe();
        stripe.keyspace_hits.fetch_add(hits, Ordering::Relaxed);
        stripe.keyspace_misses.fetch_add(misses, Ordering::Relaxed);
    }

    pub fn record_command(
        &self,
        command: &[u8],
        elapsed: Duration,
        shard_id: Option<usize>,
        client_addr: Option<SocketAddr>,
    ) {
        let stripe = self.current_counter_stripe();
        stripe.total_commands.fetch_add(1, Ordering::Relaxed);
        let duration_micros = u64::try_from(elapsed.as_micros()).unwrap_or(u64::MAX);
        let command_index = command_index(command);
        let command_counter = &stripe.commands[command_index];
        command_counter.calls.fetch_add(1, Ordering::Relaxed);
        command_counter
            .total_duration_micros
            .fetch_add(duration_micros, Ordering::Relaxed);

        if duration_micros < self.slowlog_threshold_micros.load(Ordering::Relaxed) {
            return;
        }

        let id = self.slowlog_sequence.fetch_add(1, Ordering::Relaxed) + 1;
        let slot = &self.slowlog[(id as usize - 1) % SLOWLOG_CAPACITY];
        slot.timestamp_ms.store(unix_time_ms(), Ordering::Relaxed);
        slot.duration_micros
            .store(duration_micros, Ordering::Relaxed);
        slot.shard_id.store(
            shard_id
                .and_then(|shard| u64::try_from(shard).ok())
                .unwrap_or(u64::MAX),
            Ordering::Relaxed,
        );
        let command_len = command.len().min(SLOWLOG_COMMAND_BYTES);
        slot.command_len
            .store(command_len as u64, Ordering::Relaxed);
        for (index, word) in slot.command.iter().enumerate() {
            let start = index * 8;
            let packed = if start < command_len {
                pack_command(&command[start..command_len])
            } else {
                0
            };
            word.store(packed, Ordering::Relaxed);
        }
        let client_addr = client_addr.map(|address| address.to_string());
        let full_address_bytes = client_addr.as_deref().unwrap_or_default().as_bytes();
        let address_bytes =
            &full_address_bytes[..full_address_bytes.len().min(SLOWLOG_CLIENT_ADDR_BYTES)];
        slot.client_addr_len
            .store(address_bytes.len() as u64, Ordering::Relaxed);
        for (index, word) in slot.client_addr.iter().enumerate() {
            let start = index * 8;
            let packed = if start < address_bytes.len() {
                pack_command(&address_bytes[start..address_bytes.len()])
            } else {
                0
            };
            word.store(packed, Ordering::Relaxed);
        }
        slot.sequence.store(id, Ordering::Relaxed);
    }

    pub fn set_slowlog_threshold(&self, threshold: Duration) {
        let micros = u64::try_from(threshold.as_micros()).unwrap_or(u64::MAX);
        self.slowlog_threshold_micros
            .store(micros, Ordering::Relaxed);
    }

    pub fn slowlog_threshold_micros(&self) -> u64 {
        self.slowlog_threshold_micros.load(Ordering::Relaxed)
    }

    pub fn clear_slowlog(&self) {
        self.slowlog_clear_sequence.store(
            self.slowlog_sequence.load(Ordering::Relaxed),
            Ordering::Relaxed,
        );
    }

    pub fn command_stats(&self) -> Vec<CommandStat> {
        COMMAND_NAMES
            .iter()
            .enumerate()
            .filter_map(|(index, command)| {
                let (calls, total_duration_micros) =
                    self.counters
                        .iter()
                        .fold((0_u64, 0_u64), |(calls, duration), stripe| {
                            let counter = &stripe.commands[index];
                            (
                                calls.saturating_add(counter.calls.load(Ordering::Relaxed)),
                                duration.saturating_add(
                                    counter.total_duration_micros.load(Ordering::Relaxed),
                                ),
                            )
                        });
                (calls > 0).then(|| CommandStat {
                    command,
                    calls,
                    average_duration_micros: total_duration_micros / calls,
                })
            })
            .collect()
    }

    fn current_counter_stripe(&self) -> &CounterStripe {
        let index = COUNTER_STRIPE_INDEX.with(|index| *index);
        &self.counters[index]
    }

    pub fn recent_slowlog(&self, limit: usize) -> Vec<SlowlogEntry> {
        let latest = self.slowlog_sequence.load(Ordering::Relaxed);
        let cleared_through = self.slowlog_clear_sequence.load(Ordering::Relaxed);
        let oldest = latest
            .saturating_sub(SLOWLOG_CAPACITY as u64)
            .saturating_add(1);
        let start = latest
            .saturating_sub(limit.min(SLOWLOG_CAPACITY) as u64)
            .saturating_add(1)
            .max(oldest)
            .max(cleared_through.saturating_add(1));

        let entries = (start..=latest)
            .filter_map(|id| {
                let slot = &self.slowlog[(id as usize - 1) % SLOWLOG_CAPACITY];
                if slot.sequence.load(Ordering::Relaxed) != id {
                    return None;
                }
                let timestamp_ms = slot.timestamp_ms.load(Ordering::Relaxed);
                let duration_micros = slot.duration_micros.load(Ordering::Relaxed);
                let shard_id = slot.shard_id.load(Ordering::Relaxed);
                let command_len = slot.command_len.load(Ordering::Relaxed) as usize;
                let command = unpack_command(&slot.command, command_len);
                let client_addr_len = slot.client_addr_len.load(Ordering::Relaxed) as usize;
                let client_addr = unpack_command(&slot.client_addr, client_addr_len);
                (slot.sequence.load(Ordering::Relaxed) == id).then_some(SlowlogEntry {
                    id,
                    timestamp_ms,
                    duration_micros,
                    command,
                    shard_id: (shard_id != u64::MAX)
                        .then(|| usize::try_from(shard_id).ok())
                        .flatten(),
                    client_addr: (!client_addr.is_empty()).then_some(client_addr),
                })
            })
            .collect::<Vec<_>>();
        entries.into_iter().rev().collect()
    }

    pub fn update_shards(&self, snapshots: &[ShardSnapshot]) {
        for (metrics, snapshot) in self.shards.iter().zip(snapshots) {
            metrics.keys.store(snapshot.keys, Ordering::Relaxed);
            metrics
                .memory_bytes
                .store(snapshot.memory_bytes, Ordering::Relaxed);
        }
    }

    pub fn shard_snapshots(&self) -> Vec<ShardSnapshot> {
        self.shards
            .iter()
            .map(|shard| ShardSnapshot {
                keys: shard.keys.load(Ordering::Relaxed),
                memory_bytes: shard.memory_bytes.load(Ordering::Relaxed),
            })
            .collect()
    }

    pub fn total_memory_bytes(&self) -> u64 {
        self.shards.iter().fold(0_u64, |total, shard| {
            total.saturating_add(shard.memory_bytes.load(Ordering::Relaxed))
        })
    }

    pub(crate) fn connection_opened(&self) {
        self.active_connections.fetch_add(1, Ordering::Relaxed);
    }

    pub(crate) fn connection_closed(&self) {
        self.active_connections.fetch_sub(1, Ordering::Relaxed);
    }
}

impl Default for MetricsRegistry {
    fn default() -> Self {
        Self::new(64)
    }
}

fn pack_command(command: &[u8]) -> u64 {
    command
        .iter()
        .take(8)
        .enumerate()
        .fold(0_u64, |packed, (index, byte)| {
            packed | (u64::from(*byte) << (index * 8))
        })
}

fn command_index(command: &[u8]) -> usize {
    COMMAND_NAMES[..COMMAND_NAMES.len() - 1]
        .iter()
        .position(|name| command.eq_ignore_ascii_case(name.as_bytes()))
        .unwrap_or(COMMAND_NAMES.len() - 1)
}

fn unpack_command(words: &[AtomicU64], length: usize) -> String {
    let word_count = length.div_ceil(8);
    let mut bytes = Vec::with_capacity(length);
    for word in words.iter().take(word_count) {
        bytes.extend_from_slice(&word.load(Ordering::Relaxed).to_le_bytes());
    }
    bytes.truncate(length);
    String::from_utf8_lossy(&bytes).into_owned()
}

fn unix_time_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|duration| u64::try_from(duration.as_millis()).unwrap_or(u64::MAX))
        .unwrap_or(0)
}

#[cfg(test)]
mod tests {
    use super::MetricsRegistry;
    use std::{
        sync::{Arc, Barrier},
        thread,
        time::Duration,
    };

    #[test]
    fn records_commands_connections_and_slowlog_without_locks() {
        let metrics = MetricsRegistry::new(4);
        metrics.connection_opened();
        metrics.record_command(b"SET", Duration::from_millis(20), Some(2), None);
        metrics.record_command(
            b"PEXPIREAT",
            Duration::from_millis(20),
            Some(1),
            Some("127.0.0.1:6379".parse().unwrap()),
        );
        metrics.record_keyspace_access(2, 1);

        assert_eq!(metrics.total_commands(), 2);
        assert_eq!(metrics.active_connections(), 1);
        assert_eq!(metrics.keyspace_hits(), 2);
        assert_eq!(metrics.keyspace_misses(), 1);
        let slowlog = metrics.recent_slowlog(100);
        assert_eq!(slowlog[0].command, "PEXPIREAT");
        assert_eq!(slowlog[0].shard_id, Some(1));
        assert_eq!(slowlog[0].client_addr.as_deref(), Some("127.0.0.1:6379"));
        assert_eq!(slowlog[1].command, "SET");
        metrics.connection_closed();
        assert_eq!(metrics.active_connections(), 0);
    }

    #[test]
    fn aggregates_striped_counters_across_concurrent_threads() {
        const THREADS: usize = 16;
        const ITERATIONS: usize = 10_000;

        let metrics = Arc::new(MetricsRegistry::new(4));
        let barrier = Arc::new(Barrier::new(THREADS));
        let workers = (0..THREADS)
            .map(|_| {
                let metrics = Arc::clone(&metrics);
                let barrier = Arc::clone(&barrier);
                thread::spawn(move || {
                    barrier.wait();
                    for _ in 0..ITERATIONS {
                        metrics.record_command(b"GET", Duration::from_micros(12), Some(0), None);
                        metrics.record_keyspace_access(1, 2);
                    }
                })
            })
            .collect::<Vec<_>>();

        for worker in workers {
            worker.join().unwrap();
        }

        let expected_commands = (THREADS * ITERATIONS) as u64;
        assert_eq!(metrics.total_commands(), expected_commands);
        assert_eq!(metrics.keyspace_hits(), expected_commands);
        assert_eq!(metrics.keyspace_misses(), expected_commands * 2);
        let get = metrics
            .command_stats()
            .into_iter()
            .find(|stat| stat.command == "GET")
            .unwrap();
        assert_eq!(get.calls, expected_commands);
        assert_eq!(get.average_duration_micros, 12);
    }

    #[test]
    fn threshold_changes_and_clear_apply_to_the_slowlog_ring() {
        let metrics = MetricsRegistry::new(4);
        metrics.set_slowlog_threshold(Duration::from_micros(100));
        metrics.record_command(b"GET", Duration::from_micros(99), Some(0), None);
        metrics.record_command(b"SET", Duration::from_micros(100), Some(2), None);

        assert_eq!(metrics.slowlog_threshold_micros(), 100);
        let entry = metrics.recent_slowlog(100).pop().unwrap();
        assert_eq!(entry.command, "SET");
        assert_eq!(entry.shard_id, Some(2));

        metrics.clear_slowlog();
        assert!(metrics.recent_slowlog(100).is_empty());

        metrics.record_command(b"GET", Duration::from_micros(101), None, None);
        assert_eq!(metrics.recent_slowlog(100).len(), 1);
    }
}
