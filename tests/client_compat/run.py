"""Cloud-only real-client gate; never connects to an existing Rudis instance."""

import argparse
import os
import pathlib
import re
import signal
import socket
import subprocess
import tempfile
import time


def ready(port, process):
    deadline = time.monotonic() + 15
    while time.monotonic() < deadline:
        if process.poll() is not None:
            raise RuntimeError("isolated Rudis exited before readiness")
        try:
            with socket.create_connection(("127.0.0.1", port), timeout=1) as connection:
                connection.sendall(b"*1\r\n$4\r\nPING\r\n")
                with connection.makefile("rb") as stream:
                    if stream.readline() != b"+PONG\r\n":
                        raise RuntimeError("isolated PING did not return PONG")
            return
        except OSError:
            time.sleep(0.1)
    raise RuntimeError("isolated Rudis startup timeout")


def run_client(module, address):
    client = subprocess.Popen(
        ["go", "run", "../client_compat/main.go"], cwd=module,
        env={**os.environ, "RUDIS_ADDR": address}, start_new_session=True,
    )
    try:
        return client.wait(timeout=120)
    except subprocess.TimeoutExpired:
        os.killpg(client.pid, signal.SIGTERM)
        try:
            client.wait(timeout=5)
        except subprocess.TimeoutExpired:
            os.killpg(client.pid, signal.SIGKILL)
            client.wait(timeout=5)
        raise RuntimeError("real-client gate timed out") from None
    finally:
        if client.poll() is None:
            try:
                os.killpg(client.pid, signal.SIGTERM)
            except ProcessLookupError:
                pass
            try:
                client.wait(timeout=5)
            except subprocess.TimeoutExpired:
                os.killpg(client.pid, signal.SIGKILL)
                client.wait(timeout=5)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", type=pathlib.Path, required=True)
    args = parser.parse_args()
    binary = args.binary.resolve()
    module = pathlib.Path(__file__).resolve().parents[1] / "compat_goredis"
    with tempfile.TemporaryDirectory(prefix="rudis-client-compat-") as temporary:
        directory = pathlib.Path(temporary)
        with socket.socket() as reservation:
            reservation.bind(("127.0.0.1", 0))
            port = reservation.getsockname()[1]
        log_path = directory / "rudis.log"
        with log_path.open("w+") as log:
            process = subprocess.Popen(
                [str(binary), "--host", "127.0.0.1", "--port", str(port),
                 "--shards", "64", "--disable-admin", "--aof", str(directory / "appendonly.aof"),
                 "--appendfsync", "everysec"],
                cwd=directory, env={**os.environ, "RUST_LOG": "warn"},
                stdout=log, stderr=subprocess.STDOUT,
            )
            problem = None
            try:
                ready(port, process)
                if run_client(module, f"127.0.0.1:{port}") != 0:
                    raise RuntimeError("real Go client returned a nonzero exit status")
            except BaseException as error:
                problem = error
            finally:
                if process.poll() is None:
                    process.send_signal(signal.SIGINT)
                    try:
                        process.wait(timeout=15)
                    except subprocess.TimeoutExpired:
                        process.kill()
                        process.wait(timeout=5)
                        problem = RuntimeError("Rudis SIGINT shutdown timed out")
                log.flush()
                log.seek(0)
                output = log.read()
            if process.returncode != 0 and problem is None:
                problem = RuntimeError("isolated Rudis exited nonzero")
            if re.search(r"(?im)(^panic:|thread[^\n]*panicked|panicked at|fatal runtime error:)", output):
                problem = RuntimeError("panic detected in isolated Rudis log")
            if problem is not None:
                print("Isolated Rudis log (tail):", flush=True)
                print(output[-12_000:], flush=True)
                raise problem
            print("client_compat gate: client exit=0, Rudis exit=0, no panic logs, SIGINT clean", flush=True)


if __name__ == "__main__":
    main()
