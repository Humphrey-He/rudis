#!/usr/bin/env python3
"""Bounded Redis-protocol workload for exercising rudis and its Admin UI.

Examples:
  python3 tests/load_generator.py --host 127.0.0.1 --port 6379 \
      --duration-secs 90 --prefix sim: --pipeline 16 --concurrency 16
  python3 tests/load_generator.py --host 127.0.0.1 --admin-port 18084 \
      --prefix sim: --cleanup

Cleanup uses the loopback Admin API because rudis does not expose Redis SCAN.
The REST scan is completed before any keys are deleted, and every key is
checked against the literal prefix before deletion.
"""

from __future__ import annotations

import argparse
import concurrent.futures
import json
import socket
import sys
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
from dataclasses import dataclass
from typing import BinaryIO, Dict, List, Optional, Sequence, Tuple, Union


RespValue = Union[bytes, int, None, List["RespValue"], "RespError"]


class RespError(Exception):
    """A RESP error reply. Error replies do not close the Redis connection."""


def encode_resp_command(arguments: Sequence[Union[str, bytes, int]]) -> bytes:
    parts = [b"*" + str(len(arguments)).encode("ascii") + b"\r\n"]
    for argument in arguments:
        if isinstance(argument, bytes):
            value = argument
        else:
            value = str(argument).encode("utf-8")
        parts.extend(
            (
                b"$" + str(len(value)).encode("ascii") + b"\r\n",
                value,
                b"\r\n",
            )
        )
    return b"".join(parts)


def read_resp(reader: BinaryIO) -> RespValue:
    marker = reader.read(1)
    if not marker:
        raise EOFError("Redis connection closed before a complete RESP reply")
    line = reader.readline()
    if not line.endswith(b"\r\n"):
        raise ValueError("malformed RESP line")
    payload = line[:-2]

    if marker == b"+":
        return payload
    if marker == b"-":
        return RespError(payload.decode("utf-8", errors="replace"))
    if marker == b":":
        return int(payload)
    if marker == b"$":
        length = int(payload)
        if length == -1:
            return None
        if length < -1:
            raise ValueError("invalid RESP bulk string length")
        value = reader.read(length)
        ending = reader.read(2)
        if len(value) != length or ending != b"\r\n":
            raise ValueError("truncated RESP bulk string")
        return value
    if marker == b"*":
        length = int(payload)
        if length == -1:
            return None
        if length < -1:
            raise ValueError("invalid RESP array length")
        return [read_resp(reader) for _ in range(length)]
    raise ValueError("unsupported RESP2 type marker: {!r}".format(marker))


class RedisConnection:
    def __init__(self, host: str, port: int, timeout: float = 5.0) -> None:
        self.socket = socket.create_connection((host, port), timeout=timeout)
        self.socket.settimeout(timeout)
        self.reader = self.socket.makefile("rb")

    def execute(self, arguments: Sequence[Union[str, bytes, int]]) -> RespValue:
        self.socket.sendall(encode_resp_command(arguments))
        return read_resp(self.reader)

    def pipeline(self, commands: Sequence[Sequence[Union[str, bytes, int]]]) -> List[RespValue]:
        if not commands:
            return []
        self.socket.sendall(b"".join(encode_resp_command(command) for command in commands))
        return [read_resp(self.reader) for _ in commands]

    def close(self) -> None:
        try:
            self.reader.close()
        finally:
            self.socket.close()


@dataclass(frozen=True)
class Options:
    host: str
    port: int
    admin_host: str
    admin_port: int
    duration_secs: int
    prefix: str
    pipeline: int
    concurrency: int
    key_count: int
    ttl_ms: int
    phase_secs: float
    slowlog_fields: int
    slowlog_max_fields: int
    low_pause_ms: float


@dataclass
class WorkerStats:
    commands: int = 0
    errors: int = 0


@dataclass(frozen=True)
class SlowlogAttempt:
    fields: int
    client_roundtrip_micros: int
    server_duration_micros: Optional[int]


def key_name(prefix: str, category: str, index: Optional[int] = None) -> str:
    suffix = category if index is None else "{}:{}".format(category, index)
    return prefix + suffix


def _checked_reply(reply: RespValue, description: str) -> None:
    if isinstance(reply, RespError):
        raise RuntimeError("{} failed: {}".format(description, reply))


def _setup_samples(options: Options) -> None:
    connection = RedisConnection(options.host, options.port)
    try:
        samples = (
            (["SET", key_name(options.prefix, "sample:string"), "string-value"], "SET string sample"),
            (["HSET", key_name(options.prefix, "sample:hash"), "field", "value"], "HSET hash sample"),
            (["RPUSH", key_name(options.prefix, "sample:list"), "first", "second"], "RPUSH list sample"),
            (["SADD", key_name(options.prefix, "sample:set"), "member-a", "member-b"], "SADD set sample"),
            (["SET", key_name(options.prefix, "sample:seed"), "hit"], "SET hit sample"),
        )
        for command, description in samples:
            _checked_reply(connection.execute(command), description)
    finally:
        connection.close()


def _create_slowlog_sample(options: Options, fields: int, attempt: int) -> int:
    """Issue and immediately delete one bounded large-HSET probe key."""
    key = key_name(options.prefix, "slowlog:bulk-hash", attempt)
    command: List[Union[str, bytes, int]] = ["HSET", key]
    for index in range(fields):
        command.extend(("field-{}".format(index), "value-{}".format(index)))

    connection = RedisConnection(options.host, options.port, timeout=30.0)
    elapsed_micros = 0
    try:
        started = time.perf_counter_ns()
        reply = connection.execute(command)
        elapsed_micros = (time.perf_counter_ns() - started) // 1000
        _checked_reply(reply, "large HSET slowlog sample")
    finally:
        try:
            _checked_reply(connection.execute(["DEL", key]), "delete large HSET sample")
        finally:
            connection.close()
    return elapsed_micros


def _slowlog_snapshot(options: Options) -> Tuple[int, int]:
    url = "http://{}:{}/api/slowlog".format(options.admin_host, options.admin_port)
    response = _admin_json_request(url)
    entries = response.get("entries")
    threshold = response.get("threshold_micros")
    if not isinstance(entries, list) or not isinstance(threshold, int):
        raise RuntimeError("Admin API slowlog response has an unexpected shape")
    latest_id = max(
        (entry.get("id", 0) for entry in entries if isinstance(entry, dict)),
        default=0,
    )
    return latest_id, threshold


def _find_new_slow_hset(options: Options, previous_id: int, threshold: int) -> Optional[int]:
    url = "http://{}:{}/api/slowlog".format(options.admin_host, options.admin_port)
    response = _admin_json_request(url)
    entries = response.get("entries")
    if not isinstance(entries, list):
        raise RuntimeError("Admin API slowlog response has an unexpected shape")
    durations = [
        entry["duration_micros"]
        for entry in entries
        if isinstance(entry, dict)
        and isinstance(entry.get("id"), int)
        and entry["id"] > previous_id
        and entry.get("command") == "HSET"
        and isinstance(entry.get("duration_micros"), int)
    ]
    return max((duration for duration in durations if duration >= threshold), default=None)


def _run_slowlog_probe(options: Options) -> List[SlowlogAttempt]:
    if options.slowlog_fields == 0:
        return []

    attempts: List[SlowlogAttempt] = []
    fields = options.slowlog_fields
    attempt_number = 0
    while True:
        previous_id, threshold = _slowlog_snapshot(options)
        client_elapsed = _create_slowlog_sample(options, fields, attempt_number)
        server_elapsed = _find_new_slow_hset(options, previous_id, threshold)
        attempts.append(SlowlogAttempt(fields, client_elapsed, server_elapsed))
        if server_elapsed is not None or fields >= options.slowlog_max_fields:
            return attempts
        fields = min(fields * 2, options.slowlog_max_fields)
        attempt_number += 1


def _phase_pause_seconds(options: Options, high_phase: bool) -> float:
    return 0.0 if high_phase else options.low_pause_ms / 1000.0


def _worker_commands(options: Options, worker: int, sequence: int) -> List[List[Union[str, bytes, int]]]:
    commands: List[List[Union[str, bytes, int]]] = []
    uniform_index = (worker * 997 + sequence * options.pipeline) % options.key_count
    hot_index = (worker + sequence) % 8
    ttl_index = (worker * 16 + sequence) % 64
    uniform_key = key_name(options.prefix, "uniform", uniform_index)
    hot_key = key_name(options.prefix, "hot", hot_index)
    ttl_key = key_name(options.prefix, "ttl", ttl_index)

    pattern: List[List[Union[str, bytes, int]]] = [
        ["SET", uniform_key, "value-{}".format(sequence)],
        ["GET", uniform_key],
        ["SET", hot_key, "hot-{}".format(sequence)],
        ["GET", hot_key],
        ["GET", key_name(options.prefix, "missing", 0)],
        ["SET", ttl_key, "expires", "PX", options.ttl_ms],
        ["TTL", ttl_key],
        ["GET", key_name(options.prefix, "sample:seed")],
        ["HGET", key_name(options.prefix, "sample:hash"), "field"],
        ["LRANGE", key_name(options.prefix, "sample:list"), "0", "-1"],
        ["SMEMBERS", key_name(options.prefix, "sample:set")],
        ["SET", key_name(options.prefix, "uniform", (uniform_index + 1) % options.key_count), "value"],
        ["GET", key_name(options.prefix, "uniform", (uniform_index + 1) % options.key_count)],
        ["GET", key_name(options.prefix, "sample:seed")],
        ["SET", key_name(options.prefix, "uniform", (uniform_index + 2) % options.key_count), "value"],
        ["GET", key_name(options.prefix, "uniform", (uniform_index + 2) % options.key_count)],
    ]
    while len(commands) < options.pipeline:
        commands.append(pattern[len(commands) % len(pattern)])

    # Keep command-error samples sparse while ensuring the connection survives them.
    if sequence % 50 == 0 and len(commands) >= 2:
        commands[-2] = ["GET", key_name(options.prefix, "sample:hash")]
        commands[-1] = ["SET", key_name(options.prefix, "invalid-arity")]
    return commands


def _worker_loop(
    options: Options,
    worker: int,
    stop: threading.Event,
    pause_seconds: float,
) -> WorkerStats:
    stats = WorkerStats()
    sequence = 0
    connection = RedisConnection(options.host, options.port)
    try:
        while not stop.is_set():
            replies = connection.pipeline(_worker_commands(options, worker, sequence))
            stats.commands += len(replies)
            stats.errors += sum(isinstance(reply, RespError) for reply in replies)
            sequence += 1
            if pause_seconds > 0:
                stop.wait(pause_seconds)
    finally:
        connection.close()
    return stats


def _run_phase(options: Options, workers: int, duration: float, pause_seconds: float) -> WorkerStats:
    stop = threading.Event()
    with concurrent.futures.ThreadPoolExecutor(max_workers=workers) as executor:
        futures = [
            executor.submit(_worker_loop, options, worker, stop, pause_seconds)
            for worker in range(workers)
        ]
        time.sleep(duration)
        stop.set()
        total = WorkerStats()
        for future in futures:
            stats = future.result()
            total.commands += stats.commands
            total.errors += stats.errors
    return total


def run_workload(options: Options) -> WorkerStats:
    _setup_samples(options)
    slowlog_attempts = _run_slowlog_probe(options)
    for index, attempt in enumerate(slowlog_attempts, start=1):
        print(
            "Slowlog probe attempt={} HSET fields={} client_roundtrip_us={} server_duration_us={}".format(
                index,
                attempt.fields,
                attempt.client_roundtrip_micros,
                attempt.server_duration_micros
                if attempt.server_duration_micros is not None
                else "not-recorded",
            )
        )
    if slowlog_attempts and slowlog_attempts[-1].server_duration_micros is None:
        print(
            "Slowlog probe reached max fields={} without a matching server entry".format(
                options.slowlog_max_fields
            )
        )

    deadline = time.monotonic() + options.duration_secs
    low_workers = 1
    total = WorkerStats()
    high_phase = False
    while time.monotonic() < deadline:
        workers = options.concurrency if high_phase else low_workers
        pause_seconds = _phase_pause_seconds(options, high_phase)
        remaining = deadline - time.monotonic()
        phase_duration = min(options.phase_secs, max(0.05, remaining))
        stats = _run_phase(options, workers, phase_duration, pause_seconds)
        total.commands += stats.commands
        total.errors += stats.errors
        print(
            "phase={} workers={} commands={} error_replies={}".format(
                "high" if high_phase else "low", workers, stats.commands, stats.errors
            ),
            flush=True,
        )
        high_phase = not high_phase
    return total


def _admin_json_request(url: str, method: str = "GET") -> Dict[str, object]:
    request = urllib.request.Request(url, method=method)
    try:
        with urllib.request.urlopen(request, timeout=10.0) as response:
            payload = response.read()
    except (urllib.error.URLError, TimeoutError) as exc:
        raise RuntimeError("Admin API request failed for {}: {}".format(url, exc)) from exc
    parsed = json.loads(payload.decode("utf-8"))
    if not isinstance(parsed, dict):
        raise RuntimeError("Admin API returned a non-object JSON response")
    return parsed


def collect_prefixed_keys(admin_host: str, admin_port: int, prefix: str) -> List[str]:
    base = "http://{}:{}/api/keys".format(admin_host, admin_port)
    cursor = "0"
    keys: List[str] = []
    seen_cursors = set()
    while True:
        query = urllib.parse.urlencode({"cursor": cursor, "pattern": prefix + "*", "limit": 200})
        page = _admin_json_request(base + "?" + query)
        page_keys = page.get("keys")
        next_cursor = page.get("next_cursor")
        if not isinstance(page_keys, list) or not isinstance(next_cursor, str):
            raise RuntimeError("Admin API key listing response has an unexpected shape")
        for item in page_keys:
            if isinstance(item, dict):
                key = item.get("key")
                if isinstance(key, str) and key.startswith(prefix):
                    keys.append(key)
        if next_cursor == "0":
            break
        if next_cursor in seen_cursors or next_cursor == cursor:
            raise RuntimeError("Admin API key scan cursor did not advance")
        seen_cursors.add(next_cursor)
        cursor = next_cursor
    return keys


def cleanup_prefix(admin_host: str, admin_port: int, prefix: str) -> int:
    keys = collect_prefixed_keys(admin_host, admin_port, prefix)
    base = "http://{}:{}/api/keys/".format(admin_host, admin_port)
    deleted = 0
    for key in keys:
        if not key.startswith(prefix):
            continue
        url = base + urllib.parse.quote(key, safe="")
        result = _admin_json_request(url, method="DELETE")
        if result.get("deleted") is True:
            deleted += 1
    return deleted


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--host", default="127.0.0.1", help="Redis protocol host")
    parser.add_argument("--port", type=int, default=6379, help="Redis protocol port")
    parser.add_argument("--admin-host", default=None, help="Admin API host, defaults to --host")
    parser.add_argument("--admin-port", type=int, default=18084, help="Admin API port")
    parser.add_argument("--duration-secs", type=int, default=90, help="total workload duration")
    parser.add_argument("--prefix", default="sim:", help="literal prefix for all generated keys")
    parser.add_argument("--pipeline", type=int, default=16, help="commands per pipeline")
    parser.add_argument("--concurrency", type=int, default=16, help="workers in high-load phases")
    parser.add_argument("--key-count", type=int, default=4096, help="bounded uniform-key pool size")
    parser.add_argument("--ttl-ms", type=int, default=3000, help="TTL for the bounded short-TTL key pool")
    parser.add_argument("--phase-secs", type=float, default=2.0, help="duration of each low/high phase")
    parser.add_argument(
        "--slowlog-fields",
        type=int,
        default=24000,
        help="starting field count for the adaptive HSET slowlog probe; 0 disables it",
    )
    parser.add_argument(
        "--slowlog-max-fields",
        type=int,
        default=65536,
        help="maximum HSET probe size after adaptive doubling",
    )
    parser.add_argument(
        "--low-pause-ms",
        type=float,
        default=2.0,
        help="pause after each low-phase pipeline; 0 disables the pause",
    )
    parser.add_argument("--cleanup", action="store_true", help="delete only keys with --prefix via Admin API")
    return parser


def parse_options(argv: Optional[Sequence[str]] = None) -> Tuple[Options, bool]:
    parser = build_parser()
    args = parser.parse_args(argv)
    if not args.prefix:
        parser.error("--prefix must not be empty")
    if any(character in args.prefix for character in "*?[]"):
        parser.error("--prefix cannot contain Redis glob metacharacters")
    if not 1 <= args.port <= 65535 or not 1 <= args.admin_port <= 65535:
        parser.error("ports must be between 1 and 65535")
    if args.duration_secs < 1:
        parser.error("--duration-secs must be at least 1")
    if not 1 <= args.pipeline <= 4096:
        parser.error("--pipeline must be between 1 and 4096")
    if not 1 <= args.concurrency <= 256:
        parser.error("--concurrency must be between 1 and 256")
    if not 1 <= args.key_count <= 1_000_000:
        parser.error("--key-count must be between 1 and 1000000")
    if args.ttl_ms < 100:
        parser.error("--ttl-ms must be at least 100")
    if args.phase_secs <= 0:
        parser.error("--phase-secs must be positive")
    if not 0 <= args.slowlog_fields <= 65_536:
        parser.error("--slowlog-fields must be between 0 and 65536")
    if not 1 <= args.slowlog_max_fields <= 65_536:
        parser.error("--slowlog-max-fields must be between 1 and 65536")
    if args.slowlog_fields > args.slowlog_max_fields:
        parser.error("--slowlog-max-fields must be at least --slowlog-fields")
    if not 0 <= args.low_pause_ms <= 10_000:
        parser.error("--low-pause-ms must be between 0 and 10000")

    options = Options(
        host=args.host,
        port=args.port,
        admin_host=args.admin_host or args.host,
        admin_port=args.admin_port,
        duration_secs=args.duration_secs,
        prefix=args.prefix,
        pipeline=args.pipeline,
        concurrency=args.concurrency,
        key_count=args.key_count,
        ttl_ms=args.ttl_ms,
        phase_secs=args.phase_secs,
        slowlog_fields=args.slowlog_fields,
        slowlog_max_fields=args.slowlog_max_fields,
        low_pause_ms=args.low_pause_ms,
    )
    return options, args.cleanup


def main(argv: Optional[Sequence[str]] = None) -> int:
    options, cleanup = parse_options(argv)
    try:
        if cleanup:
            deleted = cleanup_prefix(options.admin_host, options.admin_port, options.prefix)
            print("cleanup prefix={!r} deleted={}".format(options.prefix, deleted))
            return 0

        started = time.monotonic()
        stats = run_workload(options)
        elapsed = time.monotonic() - started
        print(
            "complete elapsed_secs={:.1f} commands={} error_replies={} average_qps={:.1f}".format(
                elapsed,
                stats.commands,
                stats.errors,
                stats.commands / max(elapsed, 0.001),
            )
        )
    except (OSError, RuntimeError, ValueError, EOFError) as exc:
        print("load generator failed: {}".format(exc), file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
