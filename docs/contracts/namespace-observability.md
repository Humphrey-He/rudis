# Namespace observability contract

## Namespace identity

- A namespace is the byte slice before the first `:` in a key. A key with no colon belongs to `default`. A leading colon produces the empty namespace.
- RESP command handling passes borrowed key slices to namespace metrics. The command hot path performs no string/vector allocation and takes no mutex for namespace lookup or counter updates.
- The namespace table is preallocated and bounded to 128 labels with a maximum prefix length of 64 bytes. Longer labels or labels arriving after the table is full are included in the `other` row. The Admin response includes an overflow indicator so this aggregation is visible.
- Namespace counters are approximate atomic snapshots. A keyed read or write contributes once for each key in the request, including multi-key commands. Key count and estimated memory are gauges maintained from storage entry insertions, in-place updates, replacements, and removals, including lazy/background expiration and eviction.
- AOF replay restores the live key and memory gauges but does not count replayed commands as live client reads or writes.
- Commands without an attributable key are excluded from namespace request counters. Global operations such as `KEYS` and `SCAN` do not add requests to any namespace.

## Internal interface

`src/metrics/` provides a shared `NamespaceMetrics` handle with these hot-path methods:

```rust
record_access(&self, key: &[u8], kind: NamespaceAccess)
record_entry_delta(&self, key: &[u8], key_delta: i64, memory_delta: i64)
snapshot(&self) -> Vec<NamespaceSnapshot>
```

`NamespaceAccess` has `Read` and `Write` variants. `NamespaceSnapshot.namespace` is a `Vec<u8>` created only during snapshot serialization. The snapshot contains cumulative `reads`/`writes`, `read_qps`/`write_qps` for the interval since the previous snapshot, live `key_count`, `estimated_memory_bytes`, and `overflowed`. The first sample reports zero QPS. The registry preallocates all namespace slots and stores labels in fixed-size byte arrays. Lookup and updates use atomics only, including first-time label registration. The live database and command `MetricsRegistry` share the same `Arc<NamespaceMetrics>`. Storage applies net entry deltas at the point where entries are inserted, updated, replaced, removed, expired, or evicted. AOF replay uses an isolated request counter while updating the database's storage gauges. Admin snapshot creation may allocate because it runs outside the RESP command path.

## Admin API

- `GET /api/namespaces` returns `namespace` as a display label and `namespace_hex` as the exact prefix bytes, along with `read_qps`, `write_qps`, combined `qps`, `qps_share`, cumulative `reads`/`writes`, `keys`, `memory_bytes`, and `overflow`. Invalid UTF-8 bytes may be replaced in the display label, so clients use `namespace_hex` for identity. QPS is measured since the previous API snapshot and counts per-key operations. `qps_share` is the row's combined QPS divided by the combined QPS across all rows. The first sample reports zero QPS.
- `GET /api/slowlog` reports the active threshold in microseconds.
- `PUT /api/slowlog/config` accepts `{"threshold_micros":100|1000|10000}` and changes the threshold at runtime. Other positive thresholds up to 60,000,000 microseconds are also accepted.
- `DELETE /api/slowlog` clears the visible Slowlog ring without changing its threshold.
- These routes exist only on the existing loopback-bound Admin listener. This phase exposes prefix statistics and does not add key deletion operations.

## Acceptance

- Cover prefix extraction, default and empty namespaces, bounded-table overflow, concurrent atomic request accounting, and storage insert/update/delete/expiration/eviction gauges.
- Verify multi-key commands attribute one operation to each key namespace, while commands without keys are excluded from namespace request totals.
- Verify Admin QPS sampling, Slowlog threshold updates and clear behavior, and loopback-only route exposure.
- Compare the same cloud `redis-benchmark` P=16 workload before and after namespace accounting. Require the new build to retain at least 98% of the baseline throughput.
- Run formatting, Clippy with warnings denied, all Rust targets, and the P=16 A/B benchmark in cloud CI. Do not modify `benches/`.
