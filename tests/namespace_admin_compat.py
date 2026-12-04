"""Cloud-only black-box acceptance for namespace and Slowlog Admin APIs."""

from __future__ import annotations

import argparse
import concurrent.futures
import json
import os
import re
import signal
import socket
import subprocess
import tempfile
import time
import urllib.error
import urllib.request
from pathlib import Path
from typing import Any


RESP_HOST = "127.0.0.1"
STARTUP_TIMEOUT_SECONDS = 30
SHUTDOWN_TIMEOUT_SECONDS = 10


def reserve_port() -> int:
    with socket.socket() as reservation:
        reservation.bind((RESP_HOST, 0))
        return reservation.getsockname()[1]


def encode_command(*parts: bytes) -> bytes:
    encoded = [f"*{len(parts)}\r\n".encode()]
    for part in parts:
        encoded.extend((f"${len(part)}\r\n".encode(), part, b"\r\n"))
    return b"".join(encoded)


def read_resp(stream: Any) -> bytes | None:
    prefix = stream.read(1)
    if prefix in (b"+", b"-", b":"):
        return stream.readline().rstrip(b"\r\n")
    if prefix == b"$":
        length = int(stream.readline().rstrip(b"\r\n"))
        if length < 0:
            return None
        value = stream.read(length)
        if stream.read(2) != b"\r\n":
            raise RuntimeError("invalid RESP bulk-string terminator")
        return value
    raise RuntimeError(f"unexpected RESP response prefix: {prefix!r}")


def command(connection: socket.socket, stream: Any, *parts: bytes) -> bytes | None:
    connection.sendall(encode_command(*parts))
    return read_resp(stream)


def admin_json(
    admin_port: int,
    path: str,
    method: str = "GET",
    body: dict[str, Any] | None = None,
) -> dict[str, Any]:
    data = json.dumps(body).encode() if body is not None else None
    request = urllib.request.Request(
        f"http://{RESP_HOST}:{admin_port}{path}",
        data=data,
        method=method,
        headers={"Content-Type": "application/json"},
    )
    with urllib.request.urlopen(request, timeout=10) as response:
        if response.status != 200:
            raise RuntimeError(f"{method} {path} returned HTTP {response.status}")
        value = json.loads(response.read())
    if not isinstance(value, dict):
        raise RuntimeError(f"{method} {path} returned a non-object JSON value")
    return value


def wait_for_admin(admin_port: int, process: subprocess.Popen[bytes], log_path: Path) -> None:
    deadline = time.monotonic() + STARTUP_TIMEOUT_SECONDS
    while time.monotonic() < deadline:
        if process.poll() is not None:
            raise RuntimeError(
                f"Rudis exited before Admin readiness.\n"
                f"{log_path.read_text(errors='replace')}"
            )
        try:
            with urllib.request.urlopen(
                f"http://{RESP_HOST}:{admin_port}/api/overview", timeout=1
            ) as response:
                if response.status == 200:
                    return
        except (OSError, urllib.error.URLError):
            time.sleep(0.2)
    raise RuntimeError(f"Admin readiness timeout.\n{log_path.read_text(errors='replace')}")


def concurrent_namespace_load(
    resp_port: int,
    workers: int = 8,
    keys_per_worker: int = 50,
) -> None:
    def worker(worker_id: int) -> None:
        with socket.create_connection((RESP_HOST, resp_port), timeout=5) as connection:
            connection.settimeout(5)
            stream = connection.makefile("rb")
            try:
                for key_index in range(keys_per_worker):
                    key = f"parallel:{worker_id}:{key_index}".encode()
                    if command(connection, stream, b"SET", key, b"value") != b"OK":
                        raise RuntimeError("concurrent SET did not return OK")
                    if command(connection, stream, b"GET", key) != b"value":
                        raise RuntimeError("concurrent GET did not return its value")
            finally:
                stream.close()

    with concurrent.futures.ThreadPoolExecutor(max_workers=workers) as executor:
        futures = [executor.submit(worker, worker_id) for worker_id in range(workers)]
        for future in futures:
            future.result()


def require_namespace(snapshots: list[dict[str, Any]], name: str) -> dict[str, Any]:
    for snapshot in snapshots:
        if snapshot.get("namespace") == name:
            return snapshot
    raise RuntimeError(f"namespace {name!r} is missing from the Admin API response")


def namespace_snapshot(admin_port: int, name: str) -> dict[str, Any]:
    response = admin_json(admin_port, "/api/namespaces")
    return require_namespace(response["namespaces"], name)


def check_entry_gauge_updates(resp_port: int, admin_port: int) -> None:
    def write(*parts: bytes) -> dict[str, Any]:
        with socket.create_connection((RESP_HOST, resp_port), timeout=5) as connection:
            connection.settimeout(5)
            stream = connection.makefile("rb")
            try:
                if command(connection, stream, *parts) is None:
                    raise RuntimeError(f"mutation {parts[0]!r} returned a null response")
            finally:
                stream.close()
        namespace = parts[1].split(b":", 1)[0].decode("ascii")
        return namespace_snapshot(admin_port, namespace)

    updates = (
        ("qa-string", (b"SET", b"qa-string:key", b"x"), (b"SET", b"qa-string:key", b"x" * 64)),
        (
            "qa-hash",
            (b"HSET", b"qa-hash:key", b"field", b"x"),
            (b"HSET", b"qa-hash:key", b"field", b"x" * 64),
        ),
        ("qa-list", (b"LPUSH", b"qa-list:key", b"x"), (b"LPUSH", b"qa-list:key", b"x" * 64)),
        ("qa-set", (b"SADD", b"qa-set:key", b"x"), (b"SADD", b"qa-set:key", b"x" * 64)),
        (
            "qa-stream",
            (b"XADD", b"qa-stream:key", b"*", b"field", b"x"),
            (b"XADD", b"qa-stream:key", b"*", b"field", b"x" * 64),
        ),
    )
    for namespace, create, update in updates:
        initial = write(*create)
        updated = write(*update)
        if (
            initial["keys"] != 1
            or initial["memory_bytes"] <= 0
            or initial["reads"] != 0
            or initial["writes"] != 1
        ):
            raise RuntimeError(f"{namespace!r} initial gauges did not record its key")
        if (
            updated["keys"] != 1
            or updated["memory_bytes"] <= initial["memory_bytes"]
            or updated["reads"] != 0
            or updated["writes"] != 2
        ):
            raise RuntimeError(f"{namespace!r} in-place update did not refresh its memory gauge")

    expiring = write(b"SET", b"qa-expire:key", b"x", b"PX", b"5")
    if expiring["keys"] != 1 or expiring["memory_bytes"] <= 0:
        raise RuntimeError("expiring namespace key was not included in its initial gauges")
    time.sleep(0.02)
    with socket.create_connection((RESP_HOST, resp_port), timeout=5) as connection:
        connection.settimeout(5)
        stream = connection.makefile("rb")
        try:
            if command(connection, stream, b"GET", b"qa-expire:key") is not None:
                raise RuntimeError("expired namespace key was still readable")
        finally:
            stream.close()
    expired = namespace_snapshot(admin_port, "qa-expire")
    if (
        expired["keys"] != 0
        or expired["memory_bytes"] != 0
        or expired["reads"] != 1
        or expired["writes"] != 1
    ):
        raise RuntimeError("lazy expiration did not clear namespace key and memory gauges")

    delete_key = "qa-delete"
    with socket.create_connection((RESP_HOST, resp_port), timeout=5) as connection:
        connection.settimeout(5)
        stream = connection.makefile("rb")
        try:
            for suffix in (b"first", b"second"):
                if (
                    command(connection, stream, b"SET", delete_key.encode() + b":" + suffix, b"v")
                    != b"OK"
                ):
                    raise RuntimeError("DEL gauge fixture SET did not return OK")
        finally:
            stream.close()

    before_delete = namespace_snapshot(admin_port, delete_key)
    if (
        before_delete["keys"] != 2
        or before_delete["memory_bytes"] <= 0
        or before_delete["reads"] != 0
        or before_delete["writes"] != 2
    ):
        raise RuntimeError("namespace gauges did not count both DEL fixture keys")

    with socket.create_connection((RESP_HOST, resp_port), timeout=5) as connection:
        connection.settimeout(5)
        stream = connection.makefile("rb")
        try:
            if (
                command(
                    connection,
                    stream,
                    b"EXISTS",
                    b"qa-delete:first",
                    b"qa-delete:second",
                )
                != b"2"
            ):
                raise RuntimeError("multi-key EXISTS did not find both fixture keys")
            removed = command(
                connection,
                stream,
                b"DEL",
                b"qa-delete:first",
                b"qa-delete:second",
            )
            if removed != b"2":
                raise RuntimeError("multi-key DEL did not remove both fixture keys")
        finally:
            stream.close()

    after_delete = namespace_snapshot(admin_port, delete_key)
    if (
        after_delete["keys"] != 0
        or after_delete["memory_bytes"] != 0
        or after_delete["reads"] != 2
        or after_delete["writes"] != 4
    ):
        raise RuntimeError(
            "multi-key EXISTS/DEL did not update per-key counters and gauges correctly"
        )


def check_eviction_gauges(binary: Path) -> None:
    resp_port = reserve_port()
    admin_port = reserve_port()
    while admin_port == resp_port:
        admin_port = reserve_port()

    with tempfile.TemporaryDirectory(prefix="rudis-namespace-eviction-") as temp_dir:
        directory = Path(temp_dir)
        log_path = directory / "rudis.log"
        command_args = [
            str(binary),
            "--host",
            RESP_HOST,
            "--port",
            str(resp_port),
            "--admin-addr",
            f"{RESP_HOST}:{admin_port}",
            "--shards",
            "1",
            "--maxmemory",
            "400",
        ]
        with log_path.open("w+b") as log_file:
            process = subprocess.Popen(
                command_args,
                cwd=directory,
                env={**os.environ, "RUST_LOG": "warn"},
                stdin=subprocess.DEVNULL,
                stdout=log_file,
                stderr=subprocess.STDOUT,
            )
            problem: BaseException | None = None
            try:
                wait_for_admin(admin_port, process, log_path)
                first_memory = None
                with socket.create_connection((RESP_HOST, resp_port), timeout=5) as connection:
                    connection.settimeout(5)
                    stream = connection.makefile("rb")
                    try:
                        for index in range(5):
                            key = f"evict:key:{index}".encode()
                            if command(connection, stream, b"SET", key, b"v" * 128) != b"OK":
                                raise RuntimeError("maxmemory SET did not return OK")
                            snapshot = namespace_snapshot(admin_port, "evict")
                            if index == 0:
                                first_memory = snapshot["memory_bytes"]
                    finally:
                        stream.close()

                final = namespace_snapshot(admin_port, "evict")
                if (
                    final["keys"] != 1
                    or final["memory_bytes"] != first_memory
                    or final["memory_bytes"] <= 0
                    or final["memory_bytes"] > 400
                ):
                    raise RuntimeError(
                        "maxmemory eviction did not keep namespace key/memory gauges in sync"
                    )
            except BaseException as error:
                problem = error
            finally:
                if process.poll() is None:
                    process.send_signal(signal.SIGINT)
                    try:
                        process.wait(timeout=SHUTDOWN_TIMEOUT_SECONDS)
                    except subprocess.TimeoutExpired:
                        process.kill()
                        process.wait(timeout=5)
                        problem = RuntimeError("Rudis eviction check shutdown timed out")
                log_file.flush()
                log_file.seek(0)
                log_text = log_file.read().decode("utf-8", errors="replace")

            if process.returncode != 0 and problem is None:
                problem = RuntimeError("Rudis eviction check exited with a nonzero status")
            if re.search(
                r"(?im)(^panic:|thread[^\n]*panicked|panicked at|fatal runtime error:)",
                log_text,
            ):
                problem = RuntimeError("panic detected during the maxmemory eviction check")
            if problem is not None:
                print("Eviction check Rudis log (tail):", flush=True)
                print(log_text[-12_000:], flush=True)
                raise problem


def check_admin_and_namespaces(resp_port: int, admin_port: int) -> None:
    initial = admin_json(admin_port, "/api/namespaces")
    if not isinstance(initial.get("namespaces"), list):
        raise RuntimeError("/api/namespaces did not return a namespaces array")

    boot_snapshot = require_namespace(initial["namespaces"], "boot")
    if (
        boot_snapshot["keys"] != 2
        or boot_snapshot["memory_bytes"] <= 0
        or boot_snapshot["reads"] != 0
        or boot_snapshot["writes"] != 0
    ):
        raise RuntimeError(
            "AOF replay must restore namespace gauges without counting live requests"
        )

    with socket.create_connection((RESP_HOST, resp_port), timeout=5) as connection:
        connection.settimeout(5)
        stream = connection.makefile("rb")
        try:
            cases = (
                (b"SET", b"df:article", b"progress"),
                (b"GET", b"df:article"),
                (b"SET", b"vanx:worker", b"online"),
                (b"SET", b"plain-key", b"value"),
                (b"SET", b":empty-namespace", b"value"),
            )
            expected = (b"OK", b"progress", b"OK", b"OK", b"OK")
            for request, reply in zip(cases, expected):
                if command(connection, stream, *request) != reply:
                    raise RuntimeError(f"unexpected RESP result for {request[0]!r}")
            if (
                command(connection, stream, b"SET", b"df:expires", b"soon", b"PX", b"25")
                != b"OK"
            ):
                raise RuntimeError("expiring SET did not return OK")
        finally:
            stream.close()

    concurrent_namespace_load(resp_port)
    check_entry_gauge_updates(resp_port, admin_port)

    with socket.create_connection((RESP_HOST, resp_port), timeout=5) as connection:
        connection.settimeout(5)
        stream = connection.makefile("rb")
        try:
            for index in range(130):
                key = f"overflow{index}:item".encode()
                if command(connection, stream, b"SET", key, b"value") != b"OK":
                    raise RuntimeError("overflow-label SET did not return OK")
        finally:
            stream.close()

    time.sleep(0.15)
    with socket.create_connection((RESP_HOST, resp_port), timeout=5) as connection:
        connection.settimeout(5)
        stream = connection.makefile("rb")
        try:
            if command(connection, stream, b"GET", b"df:expires") is not None:
                raise RuntimeError("expired namespace key was still readable")
        finally:
            stream.close()

    first_sample = admin_json(admin_port, "/api/namespaces")
    snapshots = first_sample["namespaces"]
    required_fields = {
        "namespace",
        "namespace_hex",
        "read_qps",
        "write_qps",
        "qps",
        "qps_share",
        "reads",
        "writes",
        "keys",
        "memory_bytes",
        "overflow",
    }
    for snapshot in snapshots:
        if not required_fields.issubset(snapshot):
            raise RuntimeError("namespace response is missing required statistics fields")
        if (
            not isinstance(snapshot["namespace"], str)
            or not isinstance(snapshot["namespace_hex"], str)
            or not isinstance(snapshot["overflow"], bool)
        ):
            raise RuntimeError("namespace response has invalid label or overflow types")
        for field in ("read_qps", "write_qps", "qps", "qps_share"):
            if not isinstance(snapshot[field], (int, float)) or snapshot[field] < 0:
                raise RuntimeError(f"namespace response has invalid {field} value")
        if abs(snapshot["qps"] - snapshot["read_qps"] - snapshot["write_qps"]) > 0.001:
            raise RuntimeError("namespace QPS does not match read and write rates")

    with socket.create_connection((RESP_HOST, resp_port), timeout=5) as connection:
        connection.settimeout(5)
        stream = connection.makefile("rb")
        try:
            if command(connection, stream, b"SET", b"df:qps-probe", b"temporary") != b"OK":
                raise RuntimeError("QPS probe SET did not return OK")
            if command(connection, stream, b"DEL", b"df:qps-probe") != b"1":
                raise RuntimeError("QPS probe DEL did not remove its key")
        finally:
            stream.close()
    time.sleep(0.01)

    response = admin_json(admin_port, "/api/namespaces")
    snapshots = response["namespaces"]
    df_snapshot = require_namespace(snapshots, "df")
    if df_snapshot["write_qps"] <= 0 or df_snapshot["qps_share"] <= 0:
        raise RuntimeError("namespace QPS sampling did not report the recent writes")

    parallel_operations = 8 * 50
    expected_counts = {
        "df": (2, 4, 1),
        "vanx": (0, 1, 1),
        "default": (0, 1, 1),
        "": (0, 1, 1),
        "parallel": (parallel_operations, parallel_operations, parallel_operations),
    }
    for name, (reads, writes, keys) in expected_counts.items():
        snapshot = require_namespace(snapshots, name)
        actual = (snapshot["reads"], snapshot["writes"], snapshot["keys"])
        if actual != (reads, writes, keys):
            raise RuntimeError(
                f"namespace {name!r} counters were {actual}, expected {(reads, writes, keys)}"
            )
        if snapshot["memory_bytes"] < 0:
            raise RuntimeError(f"namespace {name!r} memory gauge is negative")
        if keys > 0 and snapshot["memory_bytes"] == 0:
            raise RuntimeError(f"namespace {name!r} has keys but no estimated memory")

    if not any(
        snapshot.get("namespace") == "other" and snapshot.get("overflow")
        for snapshot in snapshots
    ):
        raise RuntimeError("namespace overflow aggregation row is missing")

    slowlog = admin_json(admin_port, "/api/slowlog")
    if slowlog.get("threshold_micros") != 10_000:
        raise RuntimeError("default Slowlog threshold is not 10,000 microseconds")
    updated = admin_json(
        admin_port,
        "/api/slowlog/config",
        method="PUT",
        body={"threshold_micros": 100},
    )
    if updated.get("threshold_micros") != 100:
        raise RuntimeError("Slowlog threshold update was not applied")
    try:
        admin_json(
            admin_port,
            "/api/slowlog/config",
            method="PUT",
            body={"threshold_micros": 0},
        )
    except urllib.error.HTTPError as error:
        if error.code != 400:
            raise RuntimeError(f"invalid Slowlog threshold returned HTTP {error.code}") from error
    else:
        raise RuntimeError("invalid Slowlog threshold was accepted")
    cleared = admin_json(admin_port, "/api/slowlog", method="DELETE")
    if cleared.get("cleared") is not True or cleared.get("threshold_micros") != 100:
        raise RuntimeError("Slowlog clear changed the threshold or omitted its status")

    with socket.create_connection((RESP_HOST, resp_port), timeout=5) as connection:
        connection.sendall(
            b"GET /api/namespaces HTTP/1.1\r\nHost: 127.0.0.1\r\nConnection: close\r\n\r\n"
        )
        reply = connection.recv(64)
        if reply.startswith(b"HTTP/"):
            raise RuntimeError("Admin HTTP route was also exposed on the RESP listener")


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", type=Path, required=True)
    args = parser.parse_args()
    binary = args.binary.resolve()
    if not binary.is_file():
        raise RuntimeError(f"Rudis binary does not exist: {binary}")

    resp_port = reserve_port()
    admin_port = reserve_port()
    while admin_port == resp_port:
        admin_port = reserve_port()

    with tempfile.TemporaryDirectory(prefix="rudis-namespace-admin-") as temp_dir:
        directory = Path(temp_dir)
        log_path = directory / "rudis.log"
        aof_path = directory / "appendonly.aof"
        aof_path.write_bytes(
            encode_command(b"SET", b"boot:string", b"restored")
            + encode_command(b"HSET", b"boot:hash", b"field", b"restored")
        )
        command = [
            str(binary),
            "--host",
            RESP_HOST,
            "--port",
            str(resp_port),
            "--admin-addr",
            f"{RESP_HOST}:{admin_port}",
            "--aof",
            str(aof_path),
            "--appendfsync",
            "no",
        ]
        with log_path.open("w+b") as log_file:
            process = subprocess.Popen(
                command,
                cwd=directory,
                env={**os.environ, "RUST_LOG": "warn"},
                stdin=subprocess.DEVNULL,
                stdout=log_file,
                stderr=subprocess.STDOUT,
            )
            problem: BaseException | None = None
            try:
                wait_for_admin(admin_port, process, log_path)
                check_admin_and_namespaces(resp_port, admin_port)
            except BaseException as error:
                problem = error
            finally:
                if process.poll() is None:
                    process.send_signal(signal.SIGINT)
                    try:
                        process.wait(timeout=SHUTDOWN_TIMEOUT_SECONDS)
                    except subprocess.TimeoutExpired:
                        process.kill()
                        process.wait(timeout=5)
                        problem = RuntimeError("Rudis SIGINT shutdown timed out")
                log_file.flush()
                log_file.seek(0)
                log_text = log_file.read().decode("utf-8", errors="replace")

            if process.returncode != 0 and problem is None:
                problem = RuntimeError("isolated Rudis exited with a nonzero status")
            if re.search(
                r"(?im)(^panic:|thread[^\n]*panicked|panicked at|fatal runtime error:)",
                log_text,
            ):
                problem = RuntimeError("panic detected in isolated Rudis log")
            if problem is not None:
                print("Isolated Rudis log (tail):", flush=True)
                print(log_text[-12_000:], flush=True)
                raise problem

    check_eviction_gauges(binary)

    print("namespace Admin compatibility gate passed", flush=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
