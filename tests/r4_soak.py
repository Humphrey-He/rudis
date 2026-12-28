#!/usr/bin/env python3
"""Release-binary connection/AOF/Rewrite soak with restart recovery validation."""

from __future__ import annotations

import argparse
import signal
import socket
import subprocess
import tempfile
import time
from pathlib import Path

from r4_release_benchmark import RespClient, free_port


def start_server(binary: Path, aof: Path):
    port = free_port()
    command = [
        str(binary),
        "--host",
        "127.0.0.1",
        "--port",
        str(port),
        "--disable-admin",
        "--aof",
        str(aof),
        "--appendfsync",
        "everysec",
    ]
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


def rss_kib(process: subprocess.Popen) -> int | None:
    status = Path(f"/proc/{process.pid}/status")
    if not status.exists():
        return None
    for line in status.read_text().splitlines():
        if line.startswith("VmRSS:"):
            return int(line.split()[1])
    return None


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--binary", type=Path, required=True)
    parser.add_argument("--duration-seconds", type=int, default=45)
    args = parser.parse_args()
    if args.duration_seconds < 10:
        raise ValueError("soak duration must be at least 10 seconds")

    with tempfile.TemporaryDirectory(prefix="rudis-r4-soak-") as directory:
        aof = Path(directory) / "soak.aof"
        process, address, client = start_server(args.binary, aof)
        started = time.monotonic()
        deadline = started + args.duration_seconds
        operations = 0
        errors = 0
        churn_connections = 0
        rewrite_started = 0
        peak_rss = 0
        next_churn = started
        rewrite_requested = False
        try:
            client.command("SET", "r4:soak:sentinel", "alive")
            while time.monotonic() < deadline:
                for _ in range(10):
                    try:
                        client.command("SET", "r4:soak:counter", str(operations))
                        client.command("GET", "r4:soak:counter")
                        operations += 2
                    except (OSError, RuntimeError):
                        errors += 1
                now = time.monotonic()
                if now >= next_churn:
                    for _ in range(4):
                        churn = RespClient(address)
                        try:
                            if churn.command("PING") != b"PONG":
                                errors += 1
                        except (OSError, RuntimeError):
                            errors += 1
                        finally:
                            churn.close()
                        churn_connections += 1
                    next_churn = now + 1
                if not rewrite_requested and now - started >= args.duration_seconds / 3:
                    response = client.command("BGREWRITEAOF")
                    if not isinstance(response, bytes) or not response.startswith(
                        b"Background append only file rewriting started"
                    ):
                        errors += 1
                    else:
                        rewrite_started += 1
                    rewrite_requested = True
                rss = rss_kib(process)
                if rss is not None:
                    peak_rss = max(peak_rss, rss)
            time.sleep(1.2)
        finally:
            client.close()
            stop_server(process)

        recovery_process, _, recovery_client = start_server(args.binary, aof)
        try:
            recovery_ok = recovery_client.command("GET", "r4:soak:sentinel") == b"alive"
        finally:
            recovery_client.close()
            stop_server(recovery_process)

        elapsed = time.monotonic() - started
        print(
            "R4_RELEASE_SOAK "
            f"duration_seconds={elapsed:.1f} operations={operations} errors={errors} "
            f"churn_connections={churn_connections} rewrite_started={rewrite_started} "
            f"peak_rss_kib={peak_rss} recovery_ok={str(recovery_ok).lower()}"
        )
        if elapsed < args.duration_seconds or errors != 0 or rewrite_started != 1 or not recovery_ok:
            raise AssertionError("R4 release soak stability gate failed")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
