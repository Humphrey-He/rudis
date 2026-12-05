# ZSet and single-key CAS contract

This document defines the single-node RESP2 contract for sorted sets and
single-key compare-and-set commands in Rudis. It is the integration boundary
for the Engine, WebUI, and QA agents.

## Sorted sets

`DataValue::ZSet` stores each member's score in a hash index and maintains a
second ordered index by `(score, member bytes)`. A member occurs once in each
index. Equal scores sort by the member's binary byte order. Scores accept
finite values and positive or negative infinity. NaN is rejected, and negative
zero is normalized to positive zero.

- `ZADD key [NX | XX] [GT | LT] [CH] score member [score member ...]`
  accepts one or more pairs. `NX` and `XX` conflict, as do `GT` and `LT`.
  `NX` cannot be combined with `GT` or `LT`. `XX` never creates a key.
  `GT`/`LT` update existing members only when the score comparison is strict.
  Without `CH`, return the number of newly added members. With `CH`, return the
  number of added or score-updated score/member pairs processed by the command.
  A repeated member can count more than once when successive pairs change its
  score. A no-op returns integer zero.
- `ZREM key member [member ...]` returns the number of removed members.
- `ZSCORE key member` returns a bulk string containing the score, or a null
  bulk string when the member or key does not exist.
- `ZRANK key member` returns a zero-based integer rank in ascending order, or
  a null bulk string when the member or key does not exist.
- `ZRANGE key start stop [WITHSCORES]` uses inclusive, zero-based rank bounds.
  Negative bounds count from the end. Return an array of members, or an
  alternating member/score array when `WITHSCORES` is supplied.
- `ZRANGEBYSCORE key min max [WITHSCORES] [LIMIT offset count]` uses inclusive
  score bounds and accepts `-inf` and `+inf`. `LIMIT` is applied after score
  filtering and ordering. `WITHSCORES` returns alternating member/score items.
- `ZREMRANGEBYSCORE key min max` removes members in the inclusive score range
  and returns the number removed. `-inf` and `+inf` are supported.
- `ZCARD key` returns the number of members.
- `TYPE` reports `zset`. `DEL`, expiration, and lazy expiration operate on
  sorted-set keys like other values. Sorted-set commands against a key of a
  different type return `-WRONGTYPE Operation against a key holding the wrong
  kind of value`.

Missing keys behave as empty sorted sets for reads and removals. Invalid
options, arity, integer bounds, or score values return command errors without
closing the connection.

## Compare-and-set commands

Both commands compare raw binary values and perform the check and mutation
under the target key's shard write lock. Expired keys are treated as absent.
An existing non-string key returns the standard `WRONGTYPE` error.

- `DELIFEQ key expected_val` deletes the key only when its current string
  value equals `expected_val`. Return integer `1` when deleted and `0` when
  absent or unequal.
- `SETIFEQ key new_val expected_val [EX seconds | PX milliseconds]` replaces
  the string only when its current value equals `expected_val`. Return integer
  `1` on replacement and `0` when absent or unequal. `EX` and `PX` are mutually
  exclusive and use the same duration validation as `SET`. On success, an
  omitted expiration clears the old TTL, matching `SET` behavior. A supplied
  expiration replaces the old TTL.

The commands are single-key atomic primitives. They do not provide multi-key
transactions or fencing tokens.

## AOF ordering and recovery

Successful mutations are appended in the same serialized write order as their
in-memory effects. Failed comparisons produce no AOF mutation record. A
successful `DELIFEQ` is persisted as `DEL key`. A successful `SETIFEQ` is
persisted as a deterministic `SET key new_val PXAT absolute_unix_ms` when the
resulting key has an expiration, and as `SET key new_val` otherwise. This
makes replay independent of the restart time and of the original comparison
result. Failed CAS commands are not persisted.

Snapshot/rewrite output rebuilds each sorted set with deterministic `ZADD`
frames in ascending `(score, member bytes)` order and then restores any TTL
with an absolute expiration. Replay must preserve all member bytes and score
values.

## Admin Key Browser

The key browser reports the type as `zset` and displays members in ascending
score/member order as rows shaped like `{ member, member_hex, score }`. The
`member` field is a readable UTF-8-lossy view, while `member_hex` preserves the
exact member bytes. ZSet details are read-only in the Admin editor, while key
deletion remains available. The renderer must avoid assuming that every value
is a string, hash, list, set, or stream.

## Acceptance

Rust and Go tests cover option parsing, score ordering and boundaries,
wrong-type behavior, TTL, and AOF replay/rewrite. Concurrent CAS tests prove
that only one contender can successfully change a given expected value. The
Go compatibility test exercises sorted-set operations through `go-redis/v9`
and invokes `DELIFEQ` with `Do`.

All project tests, builds, and static checks run on cloud CI or the designated
cloud test host. Local tests, load tests, and I/O tests are prohibited, and
`benches/` remains user-maintained.
