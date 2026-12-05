"""Compare namespace-accounting overhead against the PR base on one CI runner.

This script is run only by the cloud benchmark-smoke workflow. It alternates
the base and candidate binaries across three rounds, uses a fresh server for
each sample, and compares median P=16 SET/GET throughput.
"""

from __future__ import annotations

import argparse
import os
import socket
import statistics
import subprocess
import sys
import tempfile
import time
from pathlib import Path

from admin_listener_benchmark import (
    BenchmarkProfile,
    BenchmarkResult,
    SHUTDOWN_TIMEOUT_SECONDS,
    parse_benchmark_results,
    stop_server,
    wait_for_port,
)


ROOT = Path(__file__).resolve().parents[1]
RESP_HOST = "127.0.0.1"
RESP_PORT = 16379
ROUNDS = 3
STARTUP_TIMEOUT_SECONDS = 30
BENCHMARK_TIMEOUT_SECONDS = 120
PROFILE = BenchmarkProfile("P16", requests=500_000, clients=50, pipeline=16)


def port_is_open(host: str, port: int) -> bool:
    try:
        with socket.create_connection((host, port), timeout=0.5):
            return True
    except OSError:
        return False


def benchmark_command() -> list[str]:
    return [
        "redis-benchmark",
        "-h",
        RESP_HOST,
        "-p",
        str(RESP_PORT),
        "-t",
        "set,get",
        "-n",
        str(PROFILE.requests),
        "-c",
        str(PROFILE.clients),
        "-P",
        str(PROFILE.pipeline),
    ]


def wait_for_resp_ping(
    process: subprocess.Popen[bytes],
    log_path: Path,
) -> None:
    deadline = time.monotonic() + STARTUP_TIMEOUT_SECONDS
    ping = b"*1\r\n$4\r\nPING\r\n"
    while time.monotonic() < deadline:
        if process.poll() is not None:
            raise RuntimeError(
                f"Rudis exited before RESP PING readiness.\n"
                f"{log_path.read_text(errors='replace')}"
            )
        try:
            with socket.create_connection((RESP_HOST, RESP_PORT), timeout=0.5) as connection:
                connection.settimeout(0.5)
                connection.sendall(ping)
                with connection.makefile("rb") as response:
                    if response.readline() == b"+PONG\r\n":
                        return
        except OSError:
            pass
        time.sleep(0.2)
    raise RuntimeError(
        f"Timed out waiting for a valid RESP PING response.\n"
        f"{log_path.read_text(errors='replace')}"
    )


def run_sample(
    binary: Path,
    log_path: Path,
    label: str,
    round_number: int,
) -> dict[str, BenchmarkResult]:
    if port_is_open(RESP_HOST, RESP_PORT):
        raise RuntimeError(f"RESP port {RESP_PORT} is already in use.")

    server_env = os.environ.copy()
    server_env["RUST_LOG"] = "warn"
    server_command = [
        str(binary),
        "--host",
        RESP_HOST,
        "--port",
        str(RESP_PORT),
        "--disable-admin",
    ]
    print(f"\n=== P16 round {round_number} {label} ===", flush=True)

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
            wait_for_resp_ping(process, log_path)
            try:
                result = subprocess.run(
                    benchmark_command(),
                    check=True,
                    stdout=subprocess.PIPE,
                    stderr=subprocess.STDOUT,
                    text=True,
                    encoding="utf-8",
                    errors="replace",
                    timeout=BENCHMARK_TIMEOUT_SECONDS,
                )
            except subprocess.CalledProcessError as error:
                if error.stdout:
                    print(error.stdout, end="", flush=True)
                raise
            except subprocess.TimeoutExpired as error:
                partial = error.stdout or error.output
                if isinstance(partial, bytes):
                    partial = partial.decode("utf-8", errors="replace")
                if partial:
                    print(
                        partial,
                        end="" if partial.endswith("\n") else "\n",
                        flush=True,
                    )
                raise

            print(
                result.stdout,
                end="" if result.stdout.endswith("\n") else "\n",
                flush=True,
            )
            return parse_benchmark_results(result.stdout)
        finally:
            stop_server(process)
            wait_for_port(
                RESP_HOST,
                RESP_PORT,
                should_be_open=False,
                process=None,
                log_path=log_path,
                description="RESP listener shutdown",
                timeout_seconds=SHUTDOWN_TIMEOUT_SECONDS,
            )


def summarize(samples: dict[str, list[BenchmarkResult]]) -> dict[str, float]:
    return {
        command: statistics.median(sample.qps for sample in values)
        for command, values in samples.items()
    }


def run_comparison(
    baseline: Path,
    candidate: Path,
    baseline_commit: str,
    candidate_commit: str,
    log_dir: Path,
) -> tuple[str, bool]:
    for name, binary in (("baseline", baseline), ("candidate", candidate)):
        if not binary.is_file():
            raise RuntimeError(f"{name} binary does not exist: {binary}")

    samples: dict[str, dict[str, list[BenchmarkResult]]] = {
        "baseline": {"SET": [], "GET": []},
        "candidate": {"SET": [], "GET": []},
    }
    binaries = {"baseline": baseline, "candidate": candidate}

    for round_index in range(ROUNDS):
        round_number = round_index + 1
        order = ("baseline", "candidate") if round_index % 2 == 0 else ("candidate", "baseline")
        for label in order:
            log_path = log_dir / f"rudis-p16-{label}-round-{round_number}.log"
            result = run_sample(binaries[label], log_path, label, round_number)
            for command, benchmark_result in result.items():
                samples[label][command].append(benchmark_result)

    baseline_qps = summarize(samples["baseline"])
    candidate_qps = summarize(samples["candidate"])
    lines = [
        "## Namespace accounting P=16 A/B benchmark",
        "",
        f"Base commit: `{baseline_commit}`. Candidate commit: `{candidate_commit}`.",
        "",
        "Same hosted runner and redis-benchmark arguments. Every sample starts a fresh Rudis process across three alternating rounds.",
        "",
        "| Command | Base median QPS | Candidate median QPS | Change | Result |",
        "| --- | ---: | ---: | ---: | --- |",
    ]
    passed = True
    for command in ("SET", "GET"):
        base = baseline_qps[command]
        candidate_value = candidate_qps[command]
        change = (candidate_value / base - 1.0) * 100.0 if base else float("-inf")
        command_passed = base > 0 and candidate_value >= base * 0.98
        passed = passed and command_passed
        result = "PASS" if command_passed else "FAIL"
        lines.append(
            f"| {command} | {base:,.2f} | {candidate_value:,.2f} | {change:+.2f}% | {result} |"
        )
    lines.extend(
        [
            "",
            "Gate: both candidate command medians must retain at least 98% of the base medians.",
        ]
    )
    summary = "\n".join(lines)
    print(f"\n{summary}", flush=True)

    summary_path = os.environ.get("GITHUB_STEP_SUMMARY")
    if summary_path:
        with Path(summary_path).open("a", encoding="utf-8") as summary_file:
            summary_file.write(f"\n{summary}\n")
    return summary, passed


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--baseline-bin", type=Path, required=True)
    parser.add_argument("--candidate-bin", type=Path, required=True)
    parser.add_argument("--baseline-commit", required=True)
    parser.add_argument("--candidate-commit", required=True)
    args = parser.parse_args()

    with tempfile.TemporaryDirectory(prefix="rudis-namespace-benchmark-") as temp_dir:
        _, passed = run_comparison(
            args.baseline_bin.resolve(),
            args.candidate_bin.resolve(),
            args.baseline_commit,
            args.candidate_commit,
            Path(temp_dir),
        )
    return 0 if passed else 1


if __name__ == "__main__":
    try:
        raise SystemExit(main())
    except (OSError, RuntimeError, subprocess.SubprocessError) as error:
        print(f"Namespace benchmark failed: {error}", file=sys.stderr)
        raise SystemExit(1) from error
