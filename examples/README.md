# sim_load — rudis load generator / dashboard traffic simulator

`examples/sim_load.rs` is a self-contained RESP2 client that seeds a deterministic
key space into a running **rudis** server and drives alternating LOW/HIGH
concurrency waves, so the admin panel QPS / keyspace / hit-rate / slowlog curves
show clear peaks and valleys. It also emits slowlog-triggering reads and
intentional RESP error samples without dropping connections.

Zero new dependencies: only `clap` (derive), `tokio`, `bytes`, and the public
`rudis::protocol::{Frame, Parser}` API. Deterministic per-client xorshift64\* PRNG
(no `rand`). Hot path stays on `Bytes`/`BytesMut`; each client task keeps local
counters aggregated after the run (no global locks).

## Build & run

`examples/` is auto-discovered by cargo (no `Cargo.toml` change needed).

```bash
# against a local rudis (RESP2 127.0.0.1:6379)
cargo run --release --example sim_load -- \
  --host 127.0.0.1 --port 6379 --duration-secs 90 --prefix sim: \
  --pipeline 16 --concurrency 16

# seed only, then exit
cargo run --release --example sim_load -- --seed-only

# delete every simulated key, then exit (prints {"attempted":N,"deleted":M})
cargo run --release --example sim_load -- --host 127.0.0.1 --port 6379 --prefix sim: --cleanup
```

> On Windows without MSVC `link.exe`, local `cargo build/test/run` cannot link.
> Compilation / clippy / test verification runs on the Linux CI server.
> `cargo fmt --all -- --check` passes locally.

## CLI

| flag | default | meaning |
| --- | --- | --- |
| `--host` | `127.0.0.1` | server IP |
| `--port` | `6379` | server port |
| `--duration-secs` | `90` | total run seconds (seed + waves + samples) |
| `--prefix` | `sim:` | key namespace prefix |
| `--concurrency` | `16` | clients during HIGH waves |
| `--low-concurrency` | `2` | clients during LOW waves |
| `--wave-secs` | `10` | seconds per wave before alternating |
| `--pipeline` | `16` | commands pipelined per flush per client |
| `--cold-keys` | `20000` | `str:{i}` count |
| `--hot-keys` | `8` | `hot:{i}` count |
| `--ttl-ms` | `5000` | `ttl:{i}` PX lifetime (continuously rewritten) |
| `--big-size` | `120000` | elements per `big:list` / members per `big:set` |
| `--slowlog-keys` | `200000` | tiny `slow:{i}` keys for the MGET slowlog trigger (≤ 999999) |
| `--seed-only` | off | seed then exit |
| `--cleanup` | off | delete all simulated keys then exit |

## Key space (deterministic, enumerable by `--cleanup`)

```
{prefix}str:{i}    i in 0..cold_keys      String ~32B (overwrite-stable)
{prefix}hot:{i}    i in 0..hot_keys       String hot set
{prefix}hash:{i}   i in 0..64             Hash, 8 fields
{prefix}list:{i}   i in 0..64             List, 32 elements
{prefix}set:{i}    i in 0..64             Set, 32 members
{prefix}ttl:{i}    i in 0..2000           short TTL, churned during traffic
{prefix}big:list                        List, big_size elements (<=8B each)
{prefix}big:set                         Set,  big_size members  (<=8B each)
{prefix}slow:{i}   i in 0..slowlog_keys   tiny String ~8B (MGET slowlog trigger)
{prefix}miss:{rand}                      never written -> miss reads (not cleaned)
```

## Phases

1. **SEED** — pipelined creation of all families (batches ≤ 512 commands; big
   collections chunked ≤ 512 elements per RPUSH/SADD). Prints phase stats.
2. **WAVES** — alternate LOW/HIGH every `--wave-secs`. Each client = one TCP
   connection + independent PRNG. Per-command mix: 30% `SET str`, 20% `SET ttl PX`,
   50% `GET` (of GETs: 20% miss, else 80% hot / 20% cold). Each wave prints
   boundary timestamps (`unix_ms`) + ops + errors for panel-curve alignment.
3. **SLOW SAMPLES** — in the final ~20s window, a dedicated connection runs
   `MGET slow:0..N-1` ×30 (reliable >10ms slowlog trigger) plus `LRANGE big:list 0 -1`
   / `SMEMBERS big:set` ×30. Each big read is preceded by an `EXISTS` liveness probe
   (rudis has no `LLEN`/`SCARD`); absent keys are skipped and reported. Client-side
   ms is printed; large responses are parsed then dropped immediately.
4. **ERROR SAMPLES** — ~20 interleaved samples: WRONGTYPE (`GET hash`, `HGET str`,
   `LPUSH set`), arity (`SET` with 1 arg), unknown (`NOTACOMMAND`). Each must return
   a RESP Error frame; `PING` after every sample verifies the connection survives.
5. **SUMMARY** — final JSON line on stdout:
   `{seed_counts, waves:[{level,clients,ops,errors,secs}], slow_reads:[{command,ms}],
   error_samples:{wrongtype,arity,unknown}, total_ops, total_errors, duration_secs}`.

Exit 0 on success. Expected RESP errors are counted, not failures. IO/protocol
errors trigger one reconnect + retry; a second failure exits 1.

`total_ops` counts every command sent (seed + waves + slow/error samples incl.
PING/EXISTS probes); `total_errors` counts every RESP Error frame received
(including the intentional error samples).

## Memory budget (defaults, server `maxmemory 512M` / 64 shards => 8 MiB/shard)

Single-key accounting: list element `len+32`, set member `len+48`. A single key
whose accounted size exceeds the per-shard budget is evicted right after insert
(silent empty reads, no slowlog). Hence:

- `big:list`/`big:set` elements **must stay ≤ 8B**. At `--big-size 120000`:
  list `120k*(8+32)=4.8MB`, set `120k*(8+48)=6.7MB` — both < 8 MiB. Raising
  `--big-size` past ~200k (list) / ~140k (set), or using larger elements, risks
  self-eviction; the slow phase checks liveness first.
- `--slowlog-keys 200000` tiny strings spread across shards: ~16–20MB.
- Default total server-side data ≈ 30MB ≪ 512MB.
- Scaling `--cold-keys`/`--slowlog-keys` grows memory ~linearly (~100B/key across
  shards); scaling `--big-size` grows a SINGLE key and hits the per-shard ceiling
  first. Client pools cost ~40B/key; the reused 200k-key MGET request is ~3.4MB
  encoded; `--cleanup` enumeration is ~10MB transient.

## Tests

`#[cfg(test)] mod tests` (no network/server needed, run by `cargo test --all-targets`):

- `enumeration_matches_seed_formula` — cleanup enumeration count == seed formula
  (incl. big keys + ttl range); default config == 222202.
- `enumeration_contains_all_families_and_boundaries` — every family + boundary
  keys present, no duplicates, `miss:*` never enumerated.
- `prng_is_deterministic_and_bounded` — same seed → same sequence; different seeds
  diverge; `below`/`index` bounded; zero seed normalized.
- `command_frames_are_resp2_bulk_arrays` — `Frame::Array`/`BulkString` structure +
  encode→parse round trip; arity-error trigger shape.
- `mget_frame_targets_slow_keyspace` — MGET frame targets `slow:{i}` correctly.
- `big_elements_are_unique_and_fit_budget` — elements unique and ≤ 8B.