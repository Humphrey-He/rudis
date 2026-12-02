# Rudis

Rudis is a Rust in-memory data server with a Redis-compatible RESP2 protocol. It currently focuses on a measured single-node baseline with sharded storage, pipelined TCP I/O, AOF persistence, and an embedded administration UI.

The 1.0 tag records the current project milestone. It does not claim complete Redis command, RESP3, replication, or cluster compatibility. See the current scope and roadmap below before using Rudis as a Redis replacement.

## Current capabilities

- RESP2 request parsing with `bytes::Bytes` payload slices and buffered pipelining.
- Tokio multi-threaded TCP server with one response flush per batch of complete requests. Empty per-connection buffers release retained capacity above 64 KiB.
- Hash-sharded in-memory keyspace with configurable power-of-two shard count, TTL cleanup, approximate max-memory eviction, and String, Hash, List, and Set values. Multi-key deletion releases shard locks before destroying removed entries.
- Core commands: `PING`, `ECHO`, `GET`, `SET` (`EX`, `PX`, `NX`, `XX`, and internal absolute-deadline options), `DEL`, `EXISTS`, `EXPIRE`, `TTL`, `INCR`, `DECR`, `MGET`, `MSET`, `HSET`, `HGET`, `HDEL`, `HGETALL`, `LPUSH`, `RPUSH`, `LPOP`, `RPOP`, `LRANGE`, `SADD`, `SREM`, `SMEMBERS`, and `SISMEMBER`.
- Asynchronous AOF writer with `always`, `everysec`, and `no` fsync policies, plus startup replay of complete RESP frames.
- Optional embedded web administration UI with metrics, cursor-based key browsing, command console, and slowlog. The admin listener defaults to loopback and only accepts loopback addresses.
- GitHub Actions CI for frontend build, formatting, Clippy, tests, and `redis-benchmark` smoke runs.

## Compatibility boundary

Rudis is not yet a drop-in implementation of Redis. RESP3, replication, Redis Cluster, transactions, Pub/Sub, Streams, Lua scripting, snapshotting, AOF rewrite/compaction, and many Redis commands are not implemented. Persistence recovery currently replays complete valid RESP frames. Check command behavior and failure semantics against your workload before migration.

## Build and run

The embedded UI is built from `web/` before the Rust binary. The repository CI performs these steps automatically.

~~~sh
cd web
npm ci
npm run build
cd ..
cargo build --release
./target/release/rudis --host 127.0.0.1 --port 6379 --shards 64
~~~

Open the administration UI on its default loopback address at `http://127.0.0.1:8080/`. To enable AOF persistence, provide a path and select a policy.

~~~sh
./target/release/rudis --aof ./data/appendonly.aof --appendfsync everysec
~~~

Use `--help` to see all server options. `--maxmemory` sets the approximate total value-storage budget. `--admin-addr` configures the UI listener, which must remain loopback-bound.

## Quality gates

From the repository root, run the Rust gates after building the UI.

~~~sh
cargo fmt --all -- --check
cargo clippy --all-targets -- -D warnings
cargo test --all-targets
~~~

The current CI benchmark smoke job runs SET and GET with `redis-benchmark`, using `-P 1` and `-P 16`. On the `1.0` tag commit, GitHub Actions run `46846484430` (commit `1884f92`, December 2, 2026) observed `-P 1` SET 53,163 / GET 52,882 ops/s with p50 0.503 / 0.511 ms, and `-P 16` SET 857,633 / GET 857,633 ops/s with p50 0.503 / 0.495 ms. Hosted runner hardware is not fixed, so these are smoke observations and do not establish a performance gain over an earlier run. The user maintains `benches/`. Agents may review or run existing benchmarks, but should not edit that directory.

## Project documents

- `docs/architecture.md` describes module boundaries and shared contracts.
- `docs/development-guide.md` records contribution rules, quality gates, and release workflow.
- `docs/progress.html` tracks completed milestones, verified measurements, open engineering work, and the next phase.