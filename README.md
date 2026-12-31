# Rudis

Rudis is a Rust in-memory data server with a Redis-compatible RESP2 protocol. It currently focuses on a measured single-node baseline with sharded storage, pipelined TCP I/O, AOF persistence, and an embedded administration UI.

The `1.0` tag records the original engineering baseline, and `1.0.1` records the maintenance baseline. Version `2.0.0` introduced the Go-client and lightweight Stream milestone. Version `2.1.0` adds asynchronous AOF rewriting, compatibility acceptance coverage, and build provenance. Rudis supports a documented RESP2 subset and does not claim complete Redis command, RESP3, Redis replication-wire, or cluster compatibility. The R5 replication and recovery work is an internal Rudis recovery model and does not implement Redis REPLICAOF, PSYNC, or Cluster protocols.

The deployed build was updated on 2026-12-05 to commit `82144f985f00` with ZSet and single-key CAS support. Cargo still reports `2.1.0`, so identify this build by its full commit and binary hash in [the deployment receipt](docs/releases/build-82144f985f00.md). The original `2.1.0` tag and its [release receipt](docs/releases/2.1.0.md) describe the earlier build.

## Current capabilities

- RESP2 request parsing with `bytes::Bytes` payload slices and buffered pipelining.
- Tokio multi-threaded TCP server with one response flush per batch of complete requests. Empty per-connection buffers release retained capacity above 64 KiB.
- Hash-sharded in-memory keyspace with configurable power-of-two shard count, TTL cleanup, approximate max-memory eviction, and String, Hash, List, and Set values. Multi-key deletion releases shard locks before destroying removed entries.
- Core commands: `PING`, `ECHO`, `GET`, `SET` (`EX`, `PX`, `NX`, `XX`, and internal absolute-deadline options), `DEL`, `EXISTS`, `EXPIRE`, `TTL`, `INCR`, `DECR`, `MGET`, `MSET`, `HSET`, `HGET`, `HDEL`, `HGETALL`, `LPUSH`, `RPUSH`, `LPOP`, `RPOP`, `LRANGE`, `SADD`, `SREM`, `SMEMBERS`, and `SISMEMBER`.
- Version 2.0.0 adds RESP2 Go-client handshake commands, `PTTL`, `INCRBY`, `TYPE`, and a bounded Streams subset (`XADD`, `XREAD`, `XLEN`, and `XRANGE`). Cloud CI and official go-redis/v9 client tests cover this milestone.
- Version 2.1.0 adds the single-node compatibility matrix, real-client acceptance checks, and build provenance.
- Commit `82144f985f00` adds ZSet commands, single-key `DELIFEQ`/`SETIFEQ`, deterministic AOF recovery, and ZSet browsing in Admin. Supported options and TTL semantics are defined in [the command contract](docs/contracts/zset-and-atomic-cas.md).
- Asynchronous AOF writer with `always`, `everysec`, and `no` fsync policies, plus startup replay of complete RESP frames.
- Version 2.1.0 adds asynchronous `BGREWRITEAOF`, restoring the live keyspace and concurrent writes through a temporary RESP command stream. Recovery and concurrent-write coverage passed cloud CI. Historical 2.0.0 artifacts do not include this feature.
- Optional embedded web administration UI with metrics, cursor-based key browsing, command console, slowlog, and a Prometheus-compatible `/metrics` endpoint. The admin listener defaults to loopback and only accepts loopback addresses.
- GitHub Actions CI for frontend build, formatting, Clippy, tests, and `redis-benchmark` smoke runs.

## Compatibility boundary

Rudis is not a drop-in implementation of Redis. RESP3, Redis replication-wire protocols, Redis Cluster, transactions, Pub/Sub, Stream consumer groups, Lua scripting, RDB snapshots, and many Redis commands are not implemented. Rudis R5 provides an internal replication log and recovery model. Persistence recovery replays complete valid RESP frames. Check command behavior and failure semantics against your workload before migration.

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

Open the administration UI on its default loopback address at `http://127.0.0.1:18084/`. To enable AOF persistence, provide a path and select a policy.

~~~sh
./target/release/rudis --aof ./data/appendonly.aof --appendfsync everysec
~~~

Use `--help` to see all server options. `--maxmemory` sets the approximate total value-storage budget. `--admin-addr` configures the UI listener, which must remain loopback-bound.

### R5 peer heartbeat

Rudis can monitor multiple configured peers through a dedicated TCP heartbeat listener. The heartbeat frame carries the cluster ID, node ID, and incarnation. It uses a separate port from Redis RESP2 traffic, so command parsing and pipeline execution keep their existing path.

Configure a node to answer heartbeat probes with `--heartbeat-listen 127.0.0.1:16379`. Configure a monitoring node with one or more repeated `--heartbeat-peer <32-hex-node-id>@127.0.0.1:16379` options. `--heartbeat-interval-ms` controls the probe interval and defaults to 1000 milliseconds. The peer node ID comes from the node's persisted identity and the cluster ID must match all nodes. Configure the peer options on each node when bidirectional monitoring is required.

The Admin overview and metrics expose `failure_state_scope` as `peer_membership` when peer monitoring is configured. A Down peer triggers deterministic candidate selection from Alive peers, ordered by the highest R5 log position and then node ID. The selected candidate is passed through the R5 recovery gate before the data-plane handoff fetches a verified suffix, replays its RESP2 command records into the local database, promotes the local replication log, and keeps the existing RESP2 listener serving clients. Enable the dedicated channels with `--replication-listen`, `--replication-handoff-listen`, repeated `--replication-peer <node-id>@<socket-addr>`, and optionally `--replication-log <path>`. Redis REPLICAOF, PSYNC, Sentinel, and Cluster wire protocols remain outside the compatibility boundary.

## Build and release provenance

`build.rs` embeds the commit, dirty state, UTC build time, Cargo profile and target triple. Read the same immutable metadata through `rudis --version` / `rudis -V`, RESP2 `INFO` / `INFO server`, or Admin `GET /api/overview`. The UI footer displays the short commit and highlights dirty builds. Git and the clock are queried only while compiling; ordinary KV/Stream execution is unchanged, and INFO borrows a static response payload.

The Linux release job verifies the running artifact across these interfaces before generating `build-manifest.json` and `rudis-linux-amd64.sha256`. Existing archive and `build-info.json` fields remain available. A deployment workflow can run the read-only verifier after starting the authorized target service:

~~~sh
python3 tests/verify_deployment.py \
  --overview-url http://127.0.0.1:18084/api/overview \
  --expected-commit <full-target-commit> \
  --manifest build-manifest.json
~~~

Unknown commits, dirty or non-release builds, inconsistent metadata and failed requests must exit nonzero. This verifier does not deploy or restart services. See `docs/contracts/build-provenance.md` and `docs/deployment-verification.md`. Older 2.0.0 artifacts predate the embedded provenance endpoints and require the original external manifest/hash checks.

## Quality gates

Run frontend builds, Rust quality gates, tests, and benchmark smoke checks through GitHub Actions or another cloud test host. Do not run project tests, load/stress tests, bulk data operations, or I/O tests on the local workstation.

The 2.1.0 feature baseline at `f063874` passed GitHub Actions run `47129485040` across `ci`, `linux-release`, and `benchmark-smoke`. Admin-enabled median throughput was 53,418.80/52,192.07 SET/GET ops/s at `-P 1` and 856,164.38/884,955.75 at `-P 16`. Concurrent Stream smoke measured XADD/XREAD at 89,558/26,996 ns/op. The hosted runner is not fixed, so these values are smoke observations, not a controlled comparison.

The current CI benchmark smoke job runs SET and GET with `redis-benchmark`, using `-P 1` and `-P 16`. On the `1.0` tag commit, GitHub Actions run `46846484430` (commit `1884f92`, December 2, 2026) observed `-P 1` SET 53,163 / GET 52,882 ops/s with p50 0.503 / 0.511 ms, and `-P 16` SET 857,633 / GET 857,633 ops/s with p50 0.503 / 0.495 ms. Hosted runner hardware is not fixed, so these are smoke observations and do not establish a performance gain over an earlier run. The user maintains `benches/`. Agents may review existing benchmarks and run them only in a cloud environment, but should not edit that directory.

The first storage and persistence hardening milestone is recorded at commit `18ce9a1`. AOF startup now repairs an incomplete final RESP frame while preserving complete frames and refusing protocol corruption. Expiry cleanup uses a deadline index, processes at most 64 expired entries per shard per pass, and drops reclaimed entries after releasing the shard lock. The administration metrics now include per-command counts and average duration, plus client address and shard context in slowlog entries. Cloud verification passed with 61 library unit tests, 25 integration/example tests, six Criterion smoke cases, and 14 Python workload-helper tests. GitHub Actions run `46860575406` passed frontend build, formatting, Clippy, all-target tests, Release build, and benchmark smoke. Its Azure-hosted Ubuntu 26.04 smoke run observed `-P 1` SET 53,219.80 / GET 52,603.89 ops/s with p50 0.503 / 0.503 ms, and `-P 16` SET 856,164.38 / GET 877,193.00 ops/s with p50 0.511 / 0.479 ms. Runner hardware is not fixed, so these measurements are smoke observations rather than a controlled before/after comparison.

The code baseline `16ac54c` and cloud-only verification policy commit `183a563` passed GitHub Actions run `46901104357`, including the frontend build, formatting, Clippy, all-target tests, Release build, and benchmark smoke. That run observed `-P 1` SET 53,879.31 / GET 52,603.89 ops/s with p50 0.503 / 0.503 ms, and `-P 16` SET 863,557.88 / GET 884,955.75 ops/s with p50 0.511 / 0.479 ms. These hosted-runner values are smoke observations, not a controlled performance comparison.

Commit `4628ce5` passed GitHub Actions run `46926980181`, including frontend build, formatting, Clippy, all-target tests, Release build, and the cloud benchmark smoke. The same runner compared three alternating runs with the admin listener enabled and disabled. Median `-P 1` SET/GET throughput was 55,679/57,670 ops/s with the listener disabled and 56,180/53,937 ops/s with it enabled. Median `-P 16` throughput was 843,170/892,857 and 844,595/886,525 ops/s, respectively. The differing GET results do not support a stable overhead conclusion. Runner hardware is not fixed, so these values are smoke observations rather than a controlled performance comparison.

The Go and Stream milestone at commit `95debe5` passed GitHub Actions run `47023207690` on December 3, 2026. Both `ci` and `benchmark-smoke` succeeded, including 121 Rust tests and five official go-redis/v9 integration tests. The same runner measured three alternating admin-listener enabled/disabled rounds. Median SET/GET throughput with the listener enabled was 69,881/69,832 ops/s at `-P 1` and 1,089,325/1,149,425 ops/s at `-P 16`. With the listener disabled, the corresponding values were 70,373/71,942 and 1,091,703/1,136,364 ops/s. Concurrent Go-client Stream benchmarks measured XADD at 62.271 microseconds/op and historical XREAD at 16.378 microseconds/op. Client-side allocations were 880 B/13 allocations per XADD and 1,080 B/20 allocations per XREAD. Hosted-runner measurements provide smoke evidence only. A fixed-host comparison against main and a long-duration memory test remain open. PR #1 is the delivery boundary for this milestone.

The current R5 and resilience baseline is GitHub Actions run `52503912199` on commit `7a2f894`. In-process R4 samples measured p99 latency of 1.853 microseconds for SET, 1.082 microseconds for GET, 55.132 microseconds for ZADD, 19.389 microseconds for ZRANGE, 78.337 microseconds for XADD, and 4.938 microseconds for XREAD. The 20,000-write recovery check reported zero mismatches. The one-hour resilience run completed 354,864 operations with zero errors, one restart, three protocol faults, RSS growth of 304 KiB, and no file-descriptor growth. These are hosted-runner smoke observations and are not cross-machine performance guarantees.

All project tests and validation runs belong on cloud CI or a dedicated cloud test host. The local workstation is reserved for editing, read-only inspection, and Git operations. Linux deployment artifacts are built on Ubuntu 22.04 for the production host's glibc 2.35 baseline and include a source commit and binary SHA-256 in `build-info.json`. Release assets and the deployment receipt establish deployment provenance. See [the current deployment receipt](docs/releases/build-82144f985f00.md) for the running build and recovery boundary. Earlier releases are recorded in `docs/releases/2.1.0.md` and `docs/releases/2.0.0.md`.

## Project documents

- `docs/architecture.md` describes module boundaries and shared contracts.
- `docs/COMPATIBILITY.md` lists the supported single-node RESP2 command subset and tested boundaries.
- `docs/contracts/distillflow-event-bus.md` describes the Go RESP2, KV and lightweight Stream integration contract delivered in 2.0.0.
- `docs/releases/build-82144f985f00.md` records the current ZSet/CAS deployment, provenance checks, and data recovery boundary.
- `docs/releases/2.1.0.md` records the earlier tagged AOF rewriting, compatibility acceptance, and build provenance release.
- `docs/releases/2.0.0.md` describes the Linux release artifact, deployment verification, and rollback procedure.
- `docs/development-guide.md` records contribution rules, quality gates, and release workflow.
- `docs/progress.html` tracks completed milestones, verified measurements, open engineering work, and the next phase.
