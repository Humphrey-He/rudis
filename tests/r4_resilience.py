#!/usr/bin/env python3
"""Long release-binary soak with fault injection and recovery gates.

The default duration is one hour.  The script intentionally keeps the key set
small so that AOF growth and allocator behaviour are observable without
turning the test into an unbounded data-volume benchmark.
"""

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
    deadline = time.monotonic() + 15
    while time.monotonic() < deadline:
        if process.poll() is not None:
            break
        try:
            client = RespClient(address)
            if client.command("PING") == b"PONG":
                return process, address, client
            client.close()
        except (OSError, RuntimeError):
            time.sleep(0.05)
    if process.poll() is None:
        process.kill()
    _, stderr = process.communicate(timeout=5)
    raise RuntimeError(f"release binary did not start: {stderr.decode(errors='replace')}")


def stop_server(process: subprocess.Popen, force: bool = False) -> None:
    if process.poll() is not None:
        return
    if force:
        process.kill()
        process.wait(timeout=10)
        return
    process.send_signal(signal.SIGINT)
    try:
        process.wait(timeout=15)
    except subprocess.TimeoutExpired:
        process.kill()
        process.wait(timeout=5)


def process_metrics(process: subprocess.Popen) -> tuple[int, int] | None:
    """Return RSS KiB and open FD count for a Linux process."""

    status = Path(f"/proc/{process.pid}/status")
    descriptors = Path(f"/proc/{process.pid}/fd")
    if not status.exists() or not descriptors.exists():
        return None
    rss_kib = None
    for line in status.read_text().splitlines():
        if line.startswith("VmRSS:"):
            rss_kib = int(line.split()[1])
            break
    if rss_kib is None:
        return None
    try:
        return rss_kib, len(list(descriptors.iterdir()))
    except FileNotFoundError:
        return None


def send_protocol_faults(address: tuple[str, int]) -> int:
    """Send malformed and incomplete frames and return the number attempted."""

    payloads = (
        b"not-resp\r\n",
        b"*2\r\n$4\r\nPING\r\n",
        b"*1\r\n$999999\r\n",
    )
    for payload in payloads:
        sock = socket.create_connection(address, timeout=3)
        try:
            sock.sendall(payload)
        finally:
            sock.close()
    return len(payloads)


def inject_incomplete_aof_tail(aof: Path) -> int:
    """Append a deliberately incomplete RESP frame for startup tail repair."""

    tail = b"*3\r\n$3\r\nSET\r\n$32\r\nr4:resilience:corrupt\r\n$"
    with aof.open("ab") as handle:
        handle.write(tail)
        handle.flush()
    return len(tail)


def assert_recovered(client: RespClient, checkpoint_count: int) -> int:
    checks = 0
    if client.command("GET", "r4:resilience:sentinel") != b"alive":
        raise AssertionError("sentinel was lost during abnormal recovery")
    checks += 1
    for index in range(checkpoint_count):
        key = f"r4:resilience:checkpoint:{index}"
        expected = f"value-{index}".encode()
        if client.command("GET", key) != expected:
            raise AssertionError(f"checkpoint {index} was lost during recovery")
        checks += 1
    return checks


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--binary", type=Path, required=True)
    parser.add_argument("--duration-seconds", type=int, default=3600)
    parser.add_argument("--churn-per-second", type=int, default=4)
    parser.add_argument("--checkpoint-count", type=int, default=32)
    args = parser.parse_args()
    if args.duration_seconds < 3600:
        raise ValueError("R4 resilience soak must run for at least 3600 seconds")
    if args.churn_per_second < 1 or args.checkpoint_count < 1:
        raise ValueError("churn-per-second and checkpoint-count must be positive")

    with tempfile.TemporaryDirectory(prefix="rudis-r4-resilience-") as directory:
        aof = Path(directory) / "resilience.aof"
        process, address, client = start_server(args.binary, aof)
        started = time.monotonic()
        deadline = started + args.duration_seconds
        operations = 0
        errors = 0
        churn_connections = 0
        protocol_faults = 0
        restarts = 0
        recovery_checks = 0
        aof_tail_injected_bytes = 0
        aof_tail_repaired = False
        rss_initial = 0
        rss_peak = 0
        rss_final = 0
        fd_initial = 0
        fd_peak = 0
        fd_final = 0
        killed = False
        next_churn = started
        next_sample = started
        next_fault = started + min(300, max(60, args.duration_seconds // 6))
        checkpoint_count = args.checkpoint_count

        try:
            client.command("SET", "r4:resilience:sentinel", "alive")
            for index in range(checkpoint_count):
                client.command(
                    "SET",
                    f"r4:resilience:checkpoint:{index}",
                    f"value-{index}",
                )
            # Give appendfsync=everysec a complete interval before fault injection.
            time.sleep(1.2)
            metrics = process_metrics(process)
            if metrics is None:
                raise RuntimeError("resource metrics require a Linux /proc filesystem")
            rss_initial, fd_initial = metrics
            rss_peak, fd_peak = rss_initial, fd_initial

            while time.monotonic() < deadline:
                now = time.monotonic()
                try:
                    slot = operations % 64
                    client.command("SET", f"r4:resilience:key:{slot}", str(operations))
                    client.command("GET", f"r4:resilience:key:{slot}")
                    operations += 2
                except (OSError, RuntimeError):
                    errors += 1

                if now >= next_churn:
                    for _ in range(args.churn_per_second):
                        churn = None
                        try:
                            churn = RespClient(address)
                            if churn.command("PING") != b"PONG":
                                errors += 1
                        except (OSError, RuntimeError):
                            errors += 1
                        finally:
                            if churn is not None:
                                churn.close()
                        churn_connections += 1
                    next_churn = now + 1

                if not killed and now >= next_fault:
                    protocol_faults += send_protocol_faults(address)
                    if client.command("PING") != b"PONG":
                        raise AssertionError("server did not survive protocol fault injection")
                    # Simulate an abrupt process failure after a synced checkpoint.
                    client.close()
                    stop_server(process, force=True)
                    aof_tail_before = aof.stat().st_size
                    aof_tail_injected_bytes = inject_incomplete_aof_tail(aof)
                    aof_tail_after = aof_tail_before + aof_tail_injected_bytes
                    process, address, client = start_server(args.binary, aof)
                    restarts += 1
                    aof_tail_repaired = aof.stat().st_size < aof_tail_after
                    recovery_checks += assert_recovered(client, checkpoint_count)
                    metrics = process_metrics(process)
                    if metrics is not None:
                        rss, descriptors = metrics
                        rss_peak = max(rss_peak, rss)
                        fd_peak = max(fd_peak, descriptors)
                    killed = True

                if now >= next_sample:
                    metrics = process_metrics(process)
                    if metrics is None:
                        errors += 1
                    else:
                        rss, descriptors = metrics
                        rss_peak = max(rss_peak, rss)
                        fd_peak = max(fd_peak, descriptors)
                    next_sample = now + 15
                time.sleep(0.02)
        finally:
            final_metrics = process_metrics(process)
            if final_metrics is not None:
                rss_final, fd_final = final_metrics
            client.close()
            stop_server(process)

        elapsed = time.monotonic() - started

        recovery_process, _, recovery_client = start_server(args.binary, aof)
        try:
            recovery_checks += assert_recovered(recovery_client, checkpoint_count)
        finally:
            recovery_client.close()
            stop_server(recovery_process)

        rss_growth = rss_peak - rss_initial
        fd_growth = fd_peak - fd_initial
        print(
            "R4_LONG_SOAK "
            f"duration_seconds={elapsed:.1f} operations={operations} errors={errors} "
            f"restarts={restarts} protocol_faults={protocol_faults} "
            f"churn_connections={churn_connections} recovery_checks={recovery_checks} "
            f"aof_tail_repaired={str(aof_tail_repaired).lower()}"
        )
        print(
            "R4_RESOURCE_LEAK "
            f"rss_initial_kib={rss_initial} rss_peak_kib={rss_peak} "
            f"rss_final_kib={rss_final} rss_growth_kib={rss_growth} "
            f"fd_initial={fd_initial} fd_peak={fd_peak} fd_final={fd_final} "
            f"fd_growth={fd_growth} "
            f"resource_ok={str(rss_growth <= 64 * 1024 and fd_growth <= 16).lower()}"
        )
        print(
            "R4_ABNORMAL_RECOVERY "
            f"forced_kills={int(killed)} restarts={restarts} "
            f"aof_tail_injected_bytes={aof_tail_injected_bytes} "
            f"aof_tail_repaired={str(aof_tail_repaired).lower()} "
            f"recovery_checks={recovery_checks} "
            f"recovery_ok={str(restarts == 1 and recovery_checks >= checkpoint_count + 1 and aof_tail_repaired).lower()}"
        )
        print(
            "R4_FAULT_INJECTION "
            f"protocol_faults={protocol_faults} forced_kill={str(killed).lower()} "
            f"server_errors={errors}"
        )
        if (
            elapsed < args.duration_seconds
            or errors != 0
            or not killed
            or restarts != 1
            or protocol_faults != 3
            or not aof_tail_repaired
            or recovery_checks < checkpoint_count + 1
            or rss_growth > 64 * 1024
            or fd_growth > 16
        ):
            raise AssertionError("R4 resilience gate failed")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
