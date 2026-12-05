# AOF rewrite hardening contract

This branch hardens the existing 2.1.0 `BGREWRITEAOF` implementation. It does not replace the current RESP2 command or rewrite snapshot format.

## Snapshot and write safety

- Visit shard indexes in `0..database.shard_count()` in order. The default database has 64 shards. Snapshot one shard at a time, copy its live entries while holding only that shard's read lock, then encode and write after releasing the lock. Skip expired keys. Stream snapshots contain the current retained entries and their concrete IDs.
- Preserve the existing write-order contract. The current AOF remains authoritative while the temporary snapshot is built. At finalization, serialize the final delta with the mutation barrier, flush and sync the temporary file, atomically rename it, then switch the writer handle.
- Bound all rewrite-only encoded data, including first-write key baselines and concurrent mutation frames, with `--aof-rewrite-buffer-limit-bytes` (default 67,108,864). Reaching the limit aborts the rewrite and removes the temporary file. Normal writes continue to the existing AOF and retain their ordinary acknowledgment semantics. The previous AOF remains active. The final status must report failure.

## Automatic rewrite configuration

- `--aof-rewrite-auto-growth-multiplier <N>` is optional and disabled when omitted. Valid values are integers greater than 1.
- `--aof-rewrite-auto-min-size-bytes` defaults to 67,108,864. When auto rewrite is enabled, request a rewrite after the active AOF reaches `max(baseline_size * N, min_size_bytes)`.
- Initialize the baseline from the AOF size at startup. Reset it to the compacted size after a successful rewrite. After a failed automatic attempt, advance the attempt baseline to the current size so each subsequent write does not trigger a retry storm.
- Automatic and manual requests share the same single-flight rewrite state. Automatic checks occur after durable append processing and do not scan shards or perform filesystem work on the command hot path.

## Admin interface

`GET /api/overview` retains the existing AOF fields and adds `aof_rewrite_status`, whose values are `disabled`, `idle`, `running`, `succeeded`, or `failed`.

`POST /api/aof/rewrite` starts the same operation as RESP2 `BGREWRITEAOF`. Return HTTP 202 with `{"started":true,"aof_rewriting":true}` when accepted, HTTP 409 when one is already active, and HTTP 503 when AOF is disabled. The overview page exposes the status, file size, last duration, and a manual trigger button. Disable the button when AOF is disabled or a rewrite is active.

## Acceptance

- Verify all current data types, expirations, retained Stream entries and concrete IDs after restart and replay.
- Verify buffer overflow leaves the previous AOF usable, ordinary writes successful, and restart state correct.
- Verify auto rewrite is disabled by default, triggers at its configured threshold, and does not overlap a manual request.
- Run P16 SET/GET with AOF enabled both without rewrite and while a sufficiently large rewrite is active. Record both QPS values and require rewrite throughput to remain at least 70% of the same-run idle baseline. Run all load tests in cloud CI or a dedicated cloud test host. Do not modify `benches/`.
- Cloud gates include frontend install/build, `cargo fmt --all -- --check`, `cargo clippy --all-targets -- -D warnings`, `cargo test --all-targets`, Go client compatibility, and the rewrite pressure benchmark.
