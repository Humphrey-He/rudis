import contextlib
import copy
import http.server
import io
import json
import threading
import unittest
from unittest import mock

import verify_deployment as verify


def metadata():
    return {
        "version": "2.0.0", "git_sha": "a" * 12, "git_sha_full": "a" * 40,
        "dirty": False, "build_time": "2026-12-03T03:00:00Z", "profile": "release",
        "target": "x86_64-unknown-linux-gnu",
    }


def manifest():
    return {**metadata(), "binary_size_bytes": 123, "sha256": "b" * 64}


@contextlib.contextmanager
def endpoint(body, status=200):
    class Handler(http.server.BaseHTTPRequestHandler):
        def do_GET(self):
            self.send_response(status)
            self.end_headers()
            self.wfile.write(body)

        def log_message(self, *args):
            pass

    server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        yield f"http://127.0.0.1:{server.server_port}/api/overview"
    finally:
        server.shutdown()
        server.server_close()
        thread.join(timeout=5)


class VerificationTests(unittest.TestCase):
    def test_full_commit_and_manifest_match(self):
        self.assertEqual(verify.validate_metadata(metadata(), "a" * 40, manifest()), "full")

    def test_prefix_mode_is_explicit(self):
        self.assertIn("prefix-only", verify.validate_metadata(metadata(), "a" * 12))

    def test_rejects_expected_commit_mismatch(self):
        with self.assertRaisesRegex(verify.VerificationError, "does not match"):
            verify.validate_metadata(metadata(), "c" * 40)

    def test_rejects_invalid_or_unknown_metadata(self):
        changes = [
            {"dirty": True}, {"dirty": "false"}, {"git_sha": "unknown"},
            {"git_sha_full": "unknown"}, {"git_sha": "b" * 12}, {"profile": "debug"},
            {"build_time": "2026-02-30T00:00:00Z"}, {"build_time": "2026-12-03T03:00:00+00:00"},
            {"target": "unknown"}, {"version": "unknown"}, {"git_sha_full": None},
        ]
        for change in changes:
            with self.subTest(change=change), self.assertRaises(verify.VerificationError):
                verify.validate_metadata({**metadata(), **change}, "a" * 40)
        for value in (None, [], {}, "not an object"):
            with self.subTest(value=value), self.assertRaises(verify.VerificationError):
                verify.validate_metadata(value, "a" * 40)

    def test_rejects_invalid_expected_commit(self):
        for value in ("main", "a" * 7, "x" * 40, None):
            with self.subTest(value=value), self.assertRaises(verify.VerificationError):
                verify.validate_metadata(metadata(), value)

    def test_rejects_manifest_disagreement_and_invalid_checksum(self):
        changes = [
            {"git_sha_full": "c" * 40}, {"build_time": "2026-12-02T03:00:00Z"},
            {"dirty": True}, {"dirty": 0}, {"binary_size_bytes": False},
            {"binary_size_bytes": 0}, {"sha256": "invalid"}, {"source_sha": "c" * 40},
        ]
        for change in changes:
            with self.subTest(change=change), self.assertRaises(verify.VerificationError):
                verify.validate_metadata(metadata(), "a" * 40, {**manifest(), **change})
        missing = copy.copy(manifest())
        del missing["target"]
        with self.assertRaises(verify.VerificationError):
            verify.validate_metadata(metadata(), "a" * 40, missing)

    def test_fetches_actual_http_overview(self):
        with endpoint(json.dumps(metadata()).encode()) as url:
            self.assertEqual(verify.fetch_overview(url), metadata())

    def test_rejects_http_failure_and_malformed_json(self):
        for body, status in ((b"server error", 503), (b"{broken", 200), (b"secret", 302)):
            with self.subTest(status=status), endpoint(body, status) as url:
                with self.assertRaises(verify.VerificationError):
                    verify.fetch_overview(url)

    def test_rejects_duplicate_fields_and_oversized_response(self):
        with self.assertRaises(verify.VerificationError):
            verify.decode_json(b'{"dirty":true,"dirty":false}')
        with endpoint(b" " * 65_537) as url:
            with self.assertRaises(verify.VerificationError):
                verify.fetch_overview(url)

    def test_cli_returns_nonzero_without_exposing_url_credentials(self):
        stderr = io.StringIO()
        with contextlib.redirect_stderr(stderr):
            code = verify.main([
                "--overview-url", "http://user:private-token@127.0.0.1/api/overview",
                "--expected-commit", "a" * 40,
            ])
        self.assertEqual(code, 1)
        self.assertNotIn("private-token", stderr.getvalue())
        self.assertNotIn("127.0.0.1", stderr.getvalue())

    def test_cli_match_and_mismatch_exit_codes(self):
        with mock.patch.object(verify, "fetch_overview", return_value=metadata()):
            with contextlib.redirect_stdout(io.StringIO()):
                self.assertEqual(verify.main([
                    "--overview-url", "http://127.0.0.1/api/overview",
                    "--expected-commit", "a" * 40,
                ]), 0)
            with contextlib.redirect_stderr(io.StringIO()):
                self.assertEqual(verify.main([
                    "--overview-url", "http://127.0.0.1/api/overview",
                    "--expected-commit", "b" * 40,
                ]), 1)


if __name__ == "__main__":
    unittest.main()
