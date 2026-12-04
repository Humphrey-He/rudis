"""Compare P16 command throughput with and without an active AOF rewrite.

This workload is intended for cloud CI only. It creates a sizeable live keyspace
so the rewrite remains active long enough to overlap a real redis-benchmark run.
"""

from __future__ import annotations

import json
import os
import re
import signal
import socket
import subprocess
import sys
import tempfile
import time
import urllib.error
import urllib.request
from pathlib import Path


ROOT = Path(__file__).resolve().parents[1]
SERVER = ROOT / "target" / "release" / "rudis"
HOST = "127.0.0.1"
REQUESTS = 100_000
CLIENTS = 50
PIPELINE = 16
SEED_KEYS = 200_000
VALUE = b"v" * 1024
REWRITE_OVERHEAD_LIMIT = 0.70
STARTUP_TIMEOUT_SECONDS = 30
REWRITE_TIMEOUT_SECONDS = 60


def free_ports(count: int) -> list[int]:
    listeners: list[socket.socket] = []
    try:
        for _ in range(count):
            listener = socket.socket()
            listener.bind((HOST, 0))
            listeners.append(listener)
        return [int(listener.getsockname()[1]) for listener in listeners]
    finally:
        for listener in listeners:
            listener.close()


def wait_for_listener(port: int, process: subprocess.Popen[bytes], log_path: Path) -> None:
    deadline = time.monotonic() + STARTUP_TIMEOUT_SECONDS
    while time.monotonic() < deadline:
        if process.poll() is not None:
            raise RuntimeError(
                f"rudis exited before port {port} opened.\n{read_log(log_path)}"
            )
        try:
            with socket.create_connection((HOST, port), timeout=0.25):
                return
        except OSError:
            time.sleep(0.1)
    raise RuntimeError(f"timed out waiting for port {port}.\n{read_log(log_path)}")


def read_log(path: Path) -> str:
    try:
        return path.read_text(encoding="utf-8", errors="replace")
    except OSError:
        return ""


def stop_server(process: subprocess.Popen[bytes]) -> None:
    if process.poll() is not None:
        process.wait()
        return
    process.send_signal(signal.SIGINT)
    try:
        process.wait(timeout=10)
    except subprocess.TimeoutExpired:
        process.terminate()
        try:
            process.wait(timeout=5)
        except subprocess.TimeoutExpired:
            process.kill()
            process.wait()


def redis_cli(port: int, *arguments: str, input_bytes: bytes | None = None) -> str:
    result = subprocess.run(
        ["redis-cli", "-h", HOST, "-p", str(port), *arguments],
        input=input_bytes,
        check=True,
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        timeout=180,
    )
    return result.stdout.decode("utf-8", errors="replace")


def seed_keyspace(port: int) -> None:
    print(
        f"Seeding {SEED_KEYS:,} keys with {len(VALUE):,}-byte values for rewrite overlap.",
        flush=True,
    )
    process = subprocess.Popen(
        ["redis-cli", "-h", HOST, "-p", str(port), "--pipe"],
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
    )
    assert process.stdin is not None
    for index in range(SEED_KEYS):
        key = f"rewrite:seed:{index:06d}".encode("ascii")
        process.stdin.write(
            b"*3\r\n$3\r\nSET\r\n"
            + f"${len(key)}\r\n".encode("ascii")
            + key
            + b"\r\n"
            + f"${len(VALUE)}\r\n".encode("ascii")
            + VALUE
            + b"\r\n"
        )
        if index % 1000 == 999:
            process.stdin.flush()
    process.stdin.close()
    output = process.stdout.read().decode("utf-8", errors="replace") if process.stdout else ""
    return_code = process.wait(timeout=180)
    if return_code != 0 or "errors: 0" not in output.lower():
        raise RuntimeError(f"redis-cli --pipe failed with status {return_code}: {output}")
    print(output.strip(), flush=True)


def benchmark_command(port: int) -> list[str]:
    return [
        "redis-benchmark",
        "-h",
        HOST,
        "-p",
        str(port),
        "-t",
        "set,get",
        "-n",
        str(REQUESTS),
        "-c",
        str(CLIENTS),
        "-P",
        str(PIPELINE),
        "-q",
    ]


def parse_benchmark_output(output: str) -> dict[str, float]:
    print(output, end="", flush=True)
    measured: dict[str, float] = {}
    for line in output.splitlines():
        match = re.search(
            r"\b(SET|GET):\s*([\d,.]+)\s+requests per second",
            line,
            re.IGNORECASE,
        )
        if match:
            measured[match.group(1).upper()] = float(match.group(2).replace(",", ""))
    if set(measured) != {"SET", "GET"}:
        raise RuntimeError(f"Could not parse SET/GET throughput from output: {output}")
    return measured


def benchmark(port: int) -> dict[str, float]:
    result = subprocess.run(
        benchmark_command(port),
        check=True,
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        text=True,
        timeout=180,
    )
    return parse_benchmark_output(result.stdout)


def rewrite_status(admin_port: int) -> dict[str, object]:
    request = urllib.request.Request(
        f"http://{HOST}:{admin_port}/api/overview",
        headers={"Accept": "application/json"},
    )
    try:
        with urllib.request.urlopen(request, timeout=2) as response:
            return json.loads(response.read())
    except (OSError, urllib.error.URLError, json.JSONDecodeError) as error:
        raise RuntimeError(f"Could not read Rudis AOF status: {error}") from error


def run_benchmark_during_rewrite(resp_port: int, admin_port: int) -> dict[str, float]:
    print("Triggering BGREWRITEAOF and waiting for the active status.", flush=True)
    response = redis_cli(resp_port, "BGREWRITEAOF")
    print(f"BGREWRITEAOF: {response.strip()}", flush=True)
    deadline = time.monotonic() + REWRITE_TIMEOUT_SECONDS
    while time.monotonic() < deadline:
        status = rewrite_status(admin_port)
        if status.get("aof_rewriting") is True:
            break
        if status.get("aof_rewrite_status") == "failed":
            raise RuntimeError("AOF rewrite failed before the P16 benchmark started.")
        time.sleep(0.02)
    else:
        raise RuntimeError("AOF rewrite did not enter the running state.")

    print("P16 measurement started while aof_rewriting=true.", flush=True)
    process = subprocess.Popen(
        benchmark_command(resp_port),
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        text=True,
    )
    try:
        while process.poll() is None:
            status = rewrite_status(admin_port)
            if status.get("aof_rewriting") is not True:
                process.kill()
                output, _ = process.communicate()
                raise RuntimeError(
                    "AOF rewrite left the running state before the complete P16 measurement. "
                    f"Benchmark output so far: {output}"
                )
            time.sleep(0.02)
        output, _ = process.communicate()
        if process.returncode != 0:
            raise RuntimeError(f"active-rewrite redis-benchmark failed: {output}")
        final_status = rewrite_status(admin_port)
        while final_status.get("aof_rewriting") is True and time.monotonic() < deadline:
            time.sleep(0.05)
            final_status = rewrite_status(admin_port)
        if final_status.get("aof_rewriting") is True:
            raise RuntimeError("AOF rewrite did not finish within the configured timeout.")
        rewrite_result = final_status.get("aof_rewrite_status")
        if rewrite_result == "failed":
            raise RuntimeError("AOF rewrite failed while running the P16 benchmark.")
        return parse_benchmark_output(output)
    finally:
        if process.poll() is None:
            process.kill()
            process.wait()


def main() -> int:
    if not SERVER.is_file():
        raise RuntimeError(f"release binary not found at {SERVER}")

    resp_port, admin_port = free_ports(2)
    server_command = [
        str(SERVER),
        "--host",
        HOST,
        "--port",
        str(resp_port),
        "--admin-addr",
        f"{HOST}:{admin_port}",
        "--aof",
        "appendonly.aof",
        "--appendfsync",
        "no",
    ]
    server_env = os.environ.copy()
    server_env["RUST_LOG"] = "warn"

    with tempfile.TemporaryDirectory(prefix="rudis-aof-rewrite-bench-") as temporary:
        workdir = Path(temporary)
        log_path = workdir / "rudis.log"
        with log_path.open("wb") as log_file:
            process = subprocess.Popen(
                server_command,
                cwd=workdir,
                env=server_env,
                stdin=subprocess.DEVNULL,
                stdout=log_file,
                stderr=subprocess.STDOUT,
            )
            try:
                wait_for_listener(resp_port, process, log_path)
                wait_for_listener(admin_port, process, log_path)
                seed_keyspace(resp_port)
                idle = benchmark(resp_port)
                during = run_benchmark_during_rewrite(resp_port, admin_port)
                print("\n## AOF rewrite P16 throughput comparison", flush=True)
                print("| Command | Idle QPS | Rewrite QPS | Retained |", flush=True)
                print("| --- | ---: | ---: | ---: |", flush=True)
                for command in ("SET", "GET"):
                    ratio = during[command] / idle[command] if idle[command] else 0.0
                    print(
                        f"| {command} | {idle[command]:,.2f} | {during[command]:,.2f} | "
                        f"{ratio:.1%} |",
                        flush=True,
                    )
                    if ratio < REWRITE_OVERHEAD_LIMIT:
                        raise RuntimeError(
                            f"{command} rewrite throughput retained {ratio:.1%}, below "
                            f"the {REWRITE_OVERHEAD_LIMIT:.0%} minimum."
                        )

                summary_path = os.environ.get("GITHUB_STEP_SUMMARY")
                if summary_path:
                    with Path(summary_path).open("a", encoding="utf-8") as summary:
                        summary.write("\n## AOF rewrite P16 throughput comparison\n\n")
                        summary.write("| Command | Idle QPS | Rewrite QPS | Retained |\n")
                        summary.write("| --- | ---: | ---: | ---: |\n")
                        for command in ("SET", "GET"):
                            ratio = during[command] / idle[command] if idle[command] else 0.0
                            summary.write(
                                f"| {command} | {idle[command]:,.2f} | "
                                f"{during[command]:,.2f} | {ratio:.1%} |\n"
                            )
            finally:
                stop_server(process)
                if process.returncode not in (0, -signal.SIGINT):
                    print(read_log(log_path), file=sys.stderr)
    return 0


if __name__ == "__main__":
    try:
        raise SystemExit(main())
    except (OSError, RuntimeError, subprocess.SubprocessError) as error:
        print(f"AOF rewrite benchmark failed: {error}", file=sys.stderr)
        raise SystemExit(1) from error
