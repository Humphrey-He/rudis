"""Cloud-only release smoke and provenance manifest generation."""

import argparse
import datetime
import hashlib
import json
import os
import pathlib
import platform
import re
import shutil
import signal
import socket
import subprocess
import sys
import tempfile
import time
import urllib.request

sys.dont_write_bytecode = True

from verify_deployment import METADATA_FIELDS, fetch_overview, validate_metadata


def read_frame(stream):
    line = stream.readline()
    if not line.endswith(b"\r\n"):
        raise RuntimeError("incomplete RESP frame")
    if line[:1] == b"+":
        return line[1:-2]
    if line[:1] != b"$":
        raise RuntimeError("unexpected RESP frame type")
    size = int(line[1:-2])
    if size < 0:
        raise RuntimeError("unexpected null INFO response")
    value = stream.read(size)
    if len(value) != size or stream.read(2) != b"\r\n":
        raise RuntimeError("incomplete RESP bulk string")
    return value


def verify_info(port, metadata):
    pipeline = (
        b"*1\r\n$4\r\nINFO\r\n"
        b"*2\r\n$4\r\nINFO\r\n$6\r\nserver\r\n"
        b"*1\r\n$4\r\nPING\r\n"
    )
    with socket.create_connection(("127.0.0.1", port), timeout=3) as client:
        client.sendall(pipeline)
        with client.makefile("rb") as stream:
            info, server, pong = read_frame(stream), read_frame(stream), read_frame(stream)
    if info != server or pong != b"PONG" or not info.startswith(b"# Server\r\n"):
        raise RuntimeError("INFO/Pipeline responses disagree")
    fields = dict(
        line.split(":", 1) for line in info.decode("ascii").split("\r\n")
        if line and not line.startswith("#")
    )
    expected = {
        "rudis_version": metadata["version"], "rudis_git_sha": metadata["git_sha"],
        "rudis_git_dirty": str(metadata["dirty"]).lower(),
        "rudis_build_time": metadata["build_time"],
        "rudis_build_profile": metadata["profile"], "rudis_build_target": metadata["target"],
    }
    if any(fields.get(key) != value for key, value in expected.items()):
        raise RuntimeError("INFO and overview metadata disagree")


def verify_cli(binary, metadata):
    version = subprocess.check_output([str(binary), "--version"], text=True).strip()
    short = subprocess.check_output([str(binary), "-V"], text=True).strip()
    expected = (
        f"rudis {metadata['version']} (git={metadata['git_sha']}, "
        f"dirty={str(metadata['dirty']).lower()})\n"
        f"build_time={metadata['build_time']} profile={metadata['profile']} target={metadata['target']}"
    )
    if version != short or version != expected:
        raise RuntimeError("CLI and overview metadata disagree")
    print(version, flush=True)


def smoke(binary, expected_commit, output, expected_version):
    with tempfile.TemporaryDirectory(prefix="rudis-release-smoke-") as temporary:
        directory = pathlib.Path(temporary)
        with socket.socket() as resp, socket.socket() as admin:
            resp.bind(("127.0.0.1", 0))
            admin.bind(("127.0.0.1", 0))
            resp_port, admin_port = resp.getsockname()[1], admin.getsockname()[1]
        url = f"http://127.0.0.1:{admin_port}/api/overview"
        with (directory / "rudis.log").open("w+") as log:
            process = subprocess.Popen(
                [str(binary), "--host", "127.0.0.1", "--port", str(resp_port),
                 "--admin-addr", f"127.0.0.1:{admin_port}",
                 "--aof", str(directory / "appendonly.aof"), "--appendfsync", "always"],
                cwd=directory, env={**os.environ, "RUST_LOG": "warn"},
                stdout=log, stderr=subprocess.STDOUT,
            )
            try:
                deadline = time.monotonic() + 15
                while True:
                    if process.poll() is not None:
                        raise RuntimeError("release exited before readiness")
                    try:
                        with socket.create_connection(("127.0.0.1", resp_port), timeout=1):
                            pass
                        with urllib.request.urlopen(url, timeout=1) as response:
                            if response.status != 200:
                                raise RuntimeError("overview is not ready")
                        break
                    except OSError:
                        if time.monotonic() >= deadline:
                            raise RuntimeError("release readiness timed out")
                        time.sleep(0.1)
                metadata = fetch_overview(url)
                validate_metadata(metadata, expected_commit)
                if metadata["version"] != expected_version:
                    raise RuntimeError("embedded package version and Cargo.toml disagree")
                if metadata["target"] != "x86_64-unknown-linux-gnu":
                    raise RuntimeError("unexpected Linux release target")
                verify_cli(binary, metadata)
                verify_info(resp_port, metadata)
                for path in ("/", "/api/metrics"):
                    with urllib.request.urlopen(
                        f"http://127.0.0.1:{admin_port}{path}", timeout=3
                    ) as response:
                        if response.status != 200:
                            raise RuntimeError("unexpected Admin HTTP status")
                output.mkdir(parents=True, exist_ok=True)
                packaged = output / "rudis"
                shutil.copy2(binary, packaged)
                checksum = hashlib.sha256(packaged.read_bytes()).hexdigest()
                running_checksum = hashlib.sha256(
                    pathlib.Path(f"/proc/{process.pid}/exe").read_bytes()
                ).hexdigest()
                if running_checksum != checksum:
                    raise RuntimeError("packaged binary differs from the running smoke process")
                manifest = {key: metadata[key] for key in METADATA_FIELDS}
                manifest.update(binary_size_bytes=packaged.stat().st_size, sha256=checksum)
                manifest_path = output / "build-manifest.json"
                manifest_path.write_text(json.dumps(manifest, indent=2) + "\n", encoding="utf-8")
                legacy = {
                    **manifest, "package": "rudis", "source_sha": metadata["git_sha_full"],
                    "built_at_utc": metadata["build_time"],
                    "packaged_at_utc": datetime.datetime.now(datetime.timezone.utc).isoformat(),
                    "runner_os": os.environ.get("RUNNER_OS", platform.system()),
                    "runner_image": os.environ.get("ImageOS", "ubuntu22"),
                    "platform": platform.platform(),
                    "workflow_run_id": os.environ.get("GITHUB_RUN_ID", "unknown"),
                }
                (output / "build-info.json").write_text(
                    json.dumps(legacy, indent=2) + "\n", encoding="utf-8"
                )
                (output / "rudis-linux-amd64.sha256").write_text(
                    f"{checksum}  rudis\n", encoding="ascii"
                )
                subprocess.check_call([
                    sys.executable, str(pathlib.Path(__file__).with_name("verify_deployment.py")),
                    "--overview-url", url, "--expected-commit", expected_commit,
                    "--manifest", str(manifest_path),
                ])
                print(json.dumps(manifest, indent=2), flush=True)
                print("Release provenance: CLI, INFO, overview and manifest agree", flush=True)
            except BaseException:
                log.flush()
                log.seek(0)
                print(log.read(), flush=True)
                raise
            finally:
                if process.poll() is None:
                    process.send_signal(signal.SIGINT)
                    try:
                        process.wait(timeout=10)
                    except subprocess.TimeoutExpired:
                        process.kill()
                        process.wait(timeout=5)
                        raise RuntimeError("release did not shut down gracefully")
            if process.returncode != 0:
                raise RuntimeError(f"release exited with status {process.returncode}")


def verify_checkout(root, expected_commit):
    actual = subprocess.check_output(["git", "-C", str(root), "rev-parse", "HEAD"], text=True).strip()
    if actual != expected_commit or os.environ.get("GITHUB_SHA", actual) != actual:
        raise RuntimeError("checkout HEAD and expected workflow commit disagree")
    status = subprocess.check_output(
        ["git", "-C", str(root), "status", "--porcelain"], text=True
    )
    if status.strip():
        raise RuntimeError("release checkout is dirty; refuse to package cached clean metadata")
    cargo = (root / "Cargo.toml").read_text(encoding="utf-8")
    package = re.search(r"(?ms)^\[package\][ \t]*\n(.*?)(?=^\[|\Z)", cargo)
    version = None if package is None else re.search(
        r'(?m)^[ \t]*version[ \t]*=[ \t]*"([^"\r\n]+)"[ \t]*(?:#.*)?$', package[1]
    )
    if version is None:
        raise RuntimeError("cannot determine the package version from Cargo.toml")
    return actual, version[1]


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", type=pathlib.Path, required=True)
    parser.add_argument("--output-dir", type=pathlib.Path, required=True)
    parser.add_argument("--expected-commit", required=True)
    args = parser.parse_args()
    root = pathlib.Path(__file__).resolve().parent.parent
    actual, version = verify_checkout(root, args.expected_commit)
    smoke(args.binary.resolve(), actual, args.output_dir.resolve(), version)


if __name__ == "__main__":
    main()
