"""Compare the RESP benchmark with the admin listener enabled and disabled.

This script is intended to run only in the cloud benchmark-smoke workflow.
It starts a fresh release server for every measurement and uses identical
redis-benchmark arguments for each enabled/disabled pair.
"""

from __future__ import annotations

import os
import re
import signal
import socket
import statistics
import subprocess
import sys
import tempfile
import time
from dataclasses import dataclass
from pathlib import Path


ROOT = Path(__file__).resolve().parents[1]
SERVER = ROOT / "target" / "release" / "rudis"
RESP_HOST = "127.0.0.1"
RESP_PORT = 6379
ADMIN_HOST = "127.0.0.1"
ADMIN_PORT = 18084
ROUNDS = 3
STARTUP_TIMEOUT_SECONDS = 30
SHUTDOWN_TIMEOUT_SECONDS = 10
PORT_CLOSE_TIMEOUT_SECONDS = 5
BENCHMARK_TIMEOUT_SECONDS = 120


@dataclass(frozen=True)
class BenchmarkProfile:
    name: str
    requests: int
    clients: int
    pipeline: int


@dataclass(frozen=True)
class BenchmarkResult:
    qps: float
    p50_ms: float
    p99_ms: float


PROFILES = (
    BenchmarkProfile("P1", requests=100_000, clients=50, pipeline=1),
    BenchmarkProfile("P16", requests=500_000, clients=50, pipeline=16),
)


def port_is_open(host: str, port: int) -> bool:
    try:
        with socket.create_connection((host, port), timeout=0.5):
            return True
    except OSError:
        return False


def server_log_text(log_path: Path) -> str:
    try:
        return log_path.read_text(encoding="utf-8", errors="replace")
    except OSError:
        return ""


def wait_for_port(
    host: str,
    port: int,
    should_be_open: bool,
    process: subprocess.Popen[bytes] | None,
    log_path: Path,
    description: str,
    timeout_seconds: int,
) -> None:
    deadline = time.monotonic() + timeout_seconds
    while time.monotonic() < deadline:
        if process is not None and process.poll() is not None:
            raise RuntimeError(
                f"rudis exited before {description} was ready.\n"
                f"=== rudis log ===\n{server_log_text(log_path)}"
            )

        if port_is_open(host, port) == should_be_open:
            return
        time.sleep(0.2)

    expected = "open" if should_be_open else "closed"
    raise RuntimeError(
        f"Timed out waiting for {description} to be {expected}.\n"
        f"=== rudis log ===\n{server_log_text(log_path)}"
    )


def stop_server(process: subprocess.Popen[bytes]) -> None:
    if process.poll() is None:
        try:
            process.send_signal(signal.SIGINT)
        except ProcessLookupError:
            pass
        try:
            process.wait(timeout=SHUTDOWN_TIMEOUT_SECONDS)
        except subprocess.TimeoutExpired:
            try:
                process.terminate()
            except ProcessLookupError:
                pass
            try:
                process.wait(timeout=SHUTDOWN_TIMEOUT_SECONDS)
            except subprocess.TimeoutExpired:
                try:
                    process.kill()
                except ProcessLookupError:
                    pass
                process.wait()
    else:
        process.wait()


def benchmark_command(profile: BenchmarkProfile) -> list[str]:
    return [
        "redis-benchmark",
        "-h",
        RESP_HOST,
        "-p",
        str(RESP_PORT),
        "-t",
        "set,get",
        "-n",
        str(profile.requests),
        "-c",
        str(profile.clients),
        "-P",
        str(profile.pipeline),
    ]


def parse_benchmark_results(output: str) -> dict[str, BenchmarkResult]:
    sections = re.split(r"(?m)^=+\s*(SET|GET)\s*=+\s*$", output)
    results: dict[str, BenchmarkResult] = {}
    for index in range(1, len(sections), 2):
        command = sections[index].upper()
        section = sections[index + 1]
        qps = parse_throughput(section, command)
        p50_ms, p99_ms = parse_latency_percentiles(section, command)
        results[command] = BenchmarkResult(qps, p50_ms, p99_ms)

    if set(results) != {"SET", "GET"}:
        raise RuntimeError(
            "redis-benchmark output did not include both SET and GET sections."
        )
    return results


def parse_throughput(section: str, command: str) -> float:
    match = re.search(
        r"throughput summary:\s*([\d,.]+)\s+requests per second",
        section,
        flags=re.IGNORECASE,
    )
    if match is None:
        raise RuntimeError(
            f"Could not parse {command} throughput summary from its redis-benchmark section."
        )
    return float(match.group(1).replace(",", ""))


def parse_latency_percentiles(section: str, command: str) -> tuple[float, float]:
    lines = section.splitlines()
    summary_index = next(
        (
            index
            for index, line in enumerate(lines)
            if re.search(r"latency summary\s*\(msec\)", line, re.IGNORECASE)
        ),
        None,
    )
    if summary_index is None:
        raise RuntimeError(
            f"Could not find {command} latency summary (msec) in its "
            "redis-benchmark section."
        )

    for header_index in range(summary_index + 1, len(lines)):
        headers = lines[header_index].split()
        normalized_headers = [header.lower() for header in headers]
        if "p50" not in normalized_headers or "p99" not in normalized_headers:
            continue

        values_index = header_index + 1
        while values_index < len(lines) and not lines[values_index].strip():
            values_index += 1
        if values_index == len(lines):
            break

        values = lines[values_index].split()
        if len(values) != len(headers):
            raise RuntimeError(
                f"Could not parse {command} latency summary values. The p50/p99 "
                "header and value columns have different lengths."
            )

        try:
            p50_ms = float(values[normalized_headers.index("p50")].replace(",", ""))
            p99_ms = float(values[normalized_headers.index("p99")].replace(",", ""))
        except ValueError as error:
            raise RuntimeError(
                f"Could not parse numeric {command} p50/p99 latency values."
            ) from error
        return p50_ms, p99_ms

    raise RuntimeError(
        f"Could not find p50 and p99 columns in the {command} latency summary."
    )


def run_measurement(
    profile: BenchmarkProfile,
    round_number: int,
    admin_enabled: bool,
    log_path: Path,
) -> dict[str, BenchmarkResult]:
    if not SERVER.is_file():
        raise RuntimeError(f"Release binary not found at {SERVER}.")

    for host, port, name in (
        (RESP_HOST, RESP_PORT, "RESP"),
        (ADMIN_HOST, ADMIN_PORT, "admin"),
    ):
        if port_is_open(host, port):
            raise RuntimeError(f"{name} port {port} is already in use.")

    server_command = [
        str(SERVER),
        "--host",
        RESP_HOST,
        "--port",
        str(RESP_PORT),
    ]
    if not admin_enabled:
        server_command.append("--disable-admin")

    server_env = os.environ.copy()
    server_env["RUST_LOG"] = "warn"

    mode = "admin-on" if admin_enabled else "admin-off"
    print(
        f"\n=== {profile.name} round {round_number} {mode} ===",
        flush=True,
    )

    benchmark_results: dict[str, BenchmarkResult] = {}
    with log_path.open("wb") as server_log:
        process = subprocess.Popen(
            server_command,
            cwd=ROOT,
            env=server_env,
            stdin=subprocess.DEVNULL,
            stdout=server_log,
            stderr=subprocess.STDOUT,
        )
        try:
            wait_for_port(
                RESP_HOST,
                RESP_PORT,
                should_be_open=True,
                process=process,
                log_path=log_path,
                description="RESP listener",
                timeout_seconds=STARTUP_TIMEOUT_SECONDS,
            )
            wait_for_port(
                ADMIN_HOST,
                ADMIN_PORT,
                should_be_open=admin_enabled,
                process=process,
                log_path=log_path,
                description="admin listener",
                timeout_seconds=STARTUP_TIMEOUT_SECONDS,
            )

            try:
                result = subprocess.run(
                    benchmark_command(profile),
                    cwd=ROOT,
                    check=True,
                    stdout=subprocess.PIPE,
                    stderr=subprocess.STDOUT,
                    text=True,
                    encoding="utf-8",
                    errors="replace",
                    timeout=BENCHMARK_TIMEOUT_SECONDS,
                )
            except subprocess.TimeoutExpired as error:
                partial_output = error.stdout or error.output
                if isinstance(partial_output, bytes):
                    partial_output = partial_output.decode("utf-8", errors="replace")
                if partial_output:
                    print(
                        partial_output,
                        end="" if partial_output.endswith("\n") else "\n",
                        flush=True,
                    )
                raise
            except subprocess.CalledProcessError as error:
                if error.stdout:
                    print(error.stdout, end="")
                raise
            print(
                result.stdout,
                end="" if result.stdout.endswith("\n") else "\n",
                flush=True,
            )
            try:
                benchmark_results = parse_benchmark_results(result.stdout)
            except RuntimeError as error:
                raise RuntimeError(
                    f"{error} Raw redis-benchmark output was printed above."
                ) from error
        finally:
            stop_server(process)
            wait_for_port(
                RESP_HOST,
                RESP_PORT,
                should_be_open=False,
                process=None,
                log_path=log_path,
                description="RESP listener shutdown",
                timeout_seconds=PORT_CLOSE_TIMEOUT_SECONDS,
            )
            wait_for_port(
                ADMIN_HOST,
                ADMIN_PORT,
                should_be_open=False,
                process=None,
                log_path=log_path,
                description="admin listener shutdown",
                timeout_seconds=PORT_CLOSE_TIMEOUT_SECONDS,
            )
    return benchmark_results


def markdown_summary(
    results: dict[tuple[str, bool, str], list[BenchmarkResult]],
) -> str:
    lines = [
        "## Admin listener benchmark",
        "",
        "Median throughput across three alternating rounds on the same runner.",
        "",
        "| Profile | Admin listener | Command | Median QPS | p50 (ms) | p99 (ms) |",
        "| --- | --- | --- | ---: | ---: | ---: |",
    ]

    for profile in PROFILES:
        for enabled in (False, True):
            mode = "enabled" if enabled else "disabled"
            for command in ("SET", "GET"):
                samples = results[(profile.name, enabled, command)]
                qps = statistics.median(sample.qps for sample in samples)
                p50_ms = statistics.median(sample.p50_ms for sample in samples)
                p99_ms = statistics.median(sample.p99_ms for sample in samples)
                lines.append(
                    f"| {profile.name} | {mode} | {command} | "
                    f"{qps:,.2f} | {p50_ms:.3f} | {p99_ms:.3f} |"
                )

        set_change = median_qps_change(results, profile.name, "SET")
        get_change = median_qps_change(results, profile.name, "GET")
        lines.append(
            f"{profile.name} admin-enabled median QPS change vs disabled: "
            f"SET {set_change:+.2f}%, GET {get_change:+.2f}%."
        )
        lines.append("")

    return "\n".join(lines)


def median_qps_change(
    results: dict[tuple[str, bool, str], list[BenchmarkResult]],
    profile_name: str,
    command: str,
) -> float:
    disabled_qps = statistics.median(
        sample.qps for sample in results[(profile_name, False, command)]
    )
    enabled_qps = statistics.median(
        sample.qps for sample in results[(profile_name, True, command)]
    )
    if disabled_qps == 0:
        return 0.0
    return (enabled_qps / disabled_qps - 1.0) * 100.0


def main() -> int:
    results: dict[tuple[str, bool, str], list[BenchmarkResult]] = {}

    with tempfile.TemporaryDirectory(prefix="rudis-admin-benchmark-") as temp_dir:
        log_dir = Path(temp_dir)
        for profile in PROFILES:
            for round_index in range(ROUNDS):
                round_number = round_index + 1
                order = (False, True) if round_index % 2 == 0 else (True, False)
                for admin_enabled in order:
                    mode = "on" if admin_enabled else "off"
                    log_path = log_dir / (
                        f"rudis-{profile.name.lower()}-round-{round_number}-"
                        f"admin-{mode}.log"
                    )
                    values = run_measurement(
                        profile,
                        round_number,
                        admin_enabled,
                        log_path,
                    )
                    for command, benchmark_result in values.items():
                        key = (profile.name, admin_enabled, command)
                        results.setdefault(key, []).append(benchmark_result)

    summary = markdown_summary(results)
    print(f"\n{summary}", flush=True)

    summary_path = os.environ.get("GITHUB_STEP_SUMMARY")
    if summary_path:
        with Path(summary_path).open("a", encoding="utf-8") as summary_file:
            summary_file.write(f"\n{summary}\n")

    return 0


if __name__ == "__main__":
    try:
        raise SystemExit(main())
    except (OSError, RuntimeError, subprocess.SubprocessError) as error:
        print(f"Benchmark failed: {error}", file=sys.stderr)
        raise SystemExit(1) from error
