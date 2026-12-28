#!/usr/bin/env python3
"""Release-binary R4 latency baseline with conservative CI regression gates."""

from __future__ import annotations

import argparse
import signal
import socket
import subprocess
import tempfile
import time
from pathlib import Path


def encode_command(*parts: bytes | str) -> bytes:
    encoded = [part if isinstance(part, bytes) else part.encode() for part in parts]
    payload = [f"*{len(encoded)}\r\n".encode()]
    for part in encoded:
        payload.extend((f"${len(part)}\r\n".encode(), part, b"\r\n"))
    return b"".join(payload)


class RespClient:
    def __init__(self, address: tuple[str, int]):
        self.socket = socket.create_connection(address, timeout=5)
        self.socket.settimeout(5)
        self.buffer = bytearray()

    def close(self) -> None:
        self.socket.close()

    def command(self, *parts: bytes | str):
        self.socket.sendall(encode_command(*parts))
        return self._read_frame()

    def _read_line(self) -> bytes:
        while b"\r\n" not in self.buffer:
            chunk = self.socket.recv(65536)
            if not chunk:
                raise RuntimeError("server closed before a RESP line")
            self.buffer.extend(chunk)
        line, _, remainder = self.buffer.partition(b"\r\n")
        self.buffer = bytearray(remainder)
        return bytes(line)

    def _read_exact(self, size: int) -> bytes:
        while len(self.buffer) < size:
            chunk = self.socket.recv(max(65536, size - len(self.buffer)))
            if not chunk:
                raise RuntimeError("server closed before a RESP payload")
            self.buffer.extend(chunk)
        payload = bytes(self.buffer[:size])
        del self.buffer[:size]
        return payload

    def _read_frame(self):
        prefix = self._read_exact(1)
        if prefix == b"+":
            return self._read_line()
        if prefix == b"-":
            raise RuntimeError(self._read_line().decode(errors="replace"))
        if prefix == b":":
            return int(self._read_line())
        if prefix == b"$":
            size = int(self._read_line())
            if size < 0:
                return None
            payload = self._read_exact(size)
            if self._read_exact(2) != b"\r\n":
                raise RuntimeError("invalid bulk string terminator")
            return payload
        if prefix == b"*":
            size = int(self._read_line())
            if size < 0:
                return None
            return [self._read_frame() for _ in range(size)]
        raise RuntimeError(f"unsupported RESP prefix {prefix!r}")


def free_port() -> int:
    with socket.socket() as probe:
        probe.bind(("127.0.0.1", 0))
        return int(probe.getsockname()[1])


def start_server(binary: Path, aof: Path | None = None):
    port = free_port()
    command = [str(binary), "--host", "127.0.0.1", "--port", str(port), "--disable-admin"]
    if aof is not None:
        command.extend(["--aof", str(aof), "--appendfsync", "no"])
    process = subprocess.Popen(command, stdout=subprocess.DEVNULL, stderr=subprocess.PIPE)
    address = ("127.0.0.1", port)
    deadline = time.monotonic() + 10
    while time.monotonic() < deadline:
        try:
            client = RespClient(address)
            if client.command("PING") == b"PONG":
                return process, address, client
            client.close()
        except (OSError, RuntimeError):
            time.sleep(0.05)
    process.kill()
    _, stderr = process.communicate(timeout=5)
    raise RuntimeError(f"release binary did not start: {stderr.decode(errors='replace')}")


def stop_server(process: subprocess.Popen) -> None:
    if process.poll() is not None:
        return
    process.send_signal(signal.SIGINT)
    try:
        process.wait(timeout=10)
    except subprocess.TimeoutExpired:
        process.kill()
        process.wait(timeout=5)


def percentile(samples: list[int], ratio: float) -> int:
    ordered = sorted(samples)
    return ordered[round((len(ordered) - 1) * ratio)]


def measure(client: RespClient, count: int, request) -> tuple[int, int, int]:
    samples: list[int] = []
    for index in range(count):
        started = time.perf_counter_ns()
        response = request(index)
        if response is None:
            raise RuntimeError("unexpected null response")
        samples.append(time.perf_counter_ns() - started)
    return tuple(percentile(samples, ratio) for ratio in (0.50, 0.95, 0.99))


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--binary", type=Path, required=True)
    parser.add_argument("--samples", type=int, default=500)
    args = parser.parse_args()

    process, _, client = start_server(args.binary)
    try:
        big_value = b"x" * (1024 * 1024)
        client.command("SET", "r4:big", big_value)
        for index in range(128):
            client.command("ZADD", "r4:zset", str(index), f"warmup-{index}")
            client.command("XADD", "r4:stream", "*", "field", f"warmup-{index}")
        client.command("SET", "r4:get", "value")

        set_latency = measure(
            client,
            args.samples,
            lambda index: client.command("SET", "r4:set", f"value-{index}"),
        )
        get_latency = measure(client, args.samples, lambda _: client.command("GET", "r4:get"))
        zadd_latency = measure(
            client,
            args.samples,
            lambda index: client.command("ZADD", "r4:zset", str(index), f"sample-{index}"),
        )
        zrange_latency = measure(
            client, args.samples, lambda _: client.command("ZRANGE", "r4:zset", "0", "127")
        )
        xadd_latency = measure(
            client,
            args.samples,
            lambda index: client.command("XADD", "r4:stream", "*", "field", f"sample-{index}"),
        )
        xread_latency = measure(
            client,
            args.samples,
            lambda _: client.command("XREAD", "COUNT", "1", "STREAMS", "r4:stream", "0"),
        )
        big_get_latency = measure(client, 32, lambda _: client.command("GET", "r4:big"))
        metrics = {
            "set": set_latency,
            "get": get_latency,
            "zadd": zadd_latency,
            "zrange": zrange_latency,
            "xadd": xadd_latency,
            "xread": xread_latency,
            "big_get_1mib": big_get_latency,
        }
        print(
            "R4_RELEASE_PERFORMANCE "
            + f"samples={args.samples} "
            + " ".join(f"{name}_ns={'/'.join(map(str, values))}" for name, values in metrics.items())
        )
        thresholds_ns = {
            "set": 20_000_000,
            "get": 20_000_000,
            "zadd": 50_000_000,
            "zrange": 50_000_000,
            "xadd": 75_000_000,
            "xread": 50_000_000,
            "big_get_1mib": 100_000_000,
        }
        violations = [
            f"{name}.p99={values[2]}ns>{thresholds_ns[name]}ns"
            for name, values in metrics.items()
            if values[2] > thresholds_ns[name]
        ]
        if violations:
            raise AssertionError("R4 release latency thresholds exceeded: " + ", ".join(violations))
    finally:
        client.close()
        stop_server(process)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
