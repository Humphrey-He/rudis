import io
import unittest
from unittest import mock

import load_generator


class RespCodecTests(unittest.TestCase):
    def test_encodes_binary_and_text_command_arguments(self):
        self.assertEqual(
            load_generator.encode_resp_command(["SET", b"k\x00", "v"]),
            b"*3\r\n$3\r\nSET\r\n$2\r\nk\x00\r\n$1\r\nv\r\n",
        )

    def test_reads_nested_resp_values_and_error_without_raising(self):
        reader = io.BytesIO(b"*4\r\n+OK\r\n:7\r\n$-1\r\n-WRONGTYPE bad\r\n")

        value = load_generator.read_resp(reader)

        self.assertEqual(value[:3], [b"OK", 7, None])
        self.assertIsInstance(value[3], load_generator.RespError)
        self.assertEqual(str(value[3]), "WRONGTYPE bad")

    def test_rejects_truncated_bulk_string(self):
        with self.assertRaises(ValueError):
            load_generator.read_resp(io.BytesIO(b"$3\r\nab"))


class CliAndWorkloadTests(unittest.TestCase):
    def test_cli_defaults_match_the_runbook_contract(self):
        options, cleanup = load_generator.parse_options([])

        self.assertEqual(options.host, "127.0.0.1")
        self.assertEqual(options.port, 6379)
        self.assertEqual(options.admin_port, 18084)
        self.assertEqual(options.duration_secs, 90)
        self.assertEqual(options.prefix, "sim:")
        self.assertEqual(options.pipeline, 16)
        self.assertEqual(options.concurrency, 16)
        self.assertEqual(options.key_count, 4096)
        self.assertEqual(options.slowlog_fields, 24000)
        self.assertEqual(options.slowlog_max_fields, 65536)
        self.assertEqual(options.low_pause_ms, 2.0)
        self.assertFalse(cleanup)

    def test_cli_rejects_glob_prefixes_that_could_broaden_cleanup(self):
        with self.assertRaises(SystemExit):
            load_generator.parse_options(["--prefix", "sim?*"])

    def test_workload_uses_a_bounded_key_pool(self):
        options, _ = load_generator.parse_options(
            ["--prefix", "sim:", "--pipeline", "16", "--key-count", "3"]
        )

        commands = load_generator._worker_commands(options, worker=2, sequence=99)
        uniform_keys = {
            command[1]
            for command in commands
            if len(command) > 1
            and isinstance(command[1], str)
            and command[1].startswith("sim:uniform:")
        }

        self.assertLessEqual(len(uniform_keys), 3)
        self.assertTrue(any(command[0] == "TTL" for command in commands))
        self.assertTrue(any(command[0] == "GET" and command[1] == "sim:missing:0" for command in commands))

    def test_low_phase_pause_is_configurable_and_high_phase_never_pauses(self):
        options, _ = load_generator.parse_options([])
        self.assertEqual(load_generator._phase_pause_seconds(options, high_phase=False), 0.002)
        self.assertEqual(load_generator._phase_pause_seconds(options, high_phase=True), 0.0)

        no_pause, _ = load_generator.parse_options(["--low-pause-ms", "0"])
        self.assertEqual(load_generator._phase_pause_seconds(no_pause, high_phase=False), 0.0)

        custom_pause, _ = load_generator.parse_options(["--low-pause-ms", "1.5"])
        self.assertEqual(load_generator._phase_pause_seconds(custom_pause, high_phase=False), 0.0015)


class CleanupTests(unittest.TestCase):
    @mock.patch.object(load_generator, "_admin_json_request")
    def test_collects_all_pages_then_filters_exact_prefix(self, request):
        request.side_effect = [
            {
                "keys": [{"key": "sim:one"}, {"key": "sim-extra:ignored"}],
                "next_cursor": "7",
            },
            {"keys": [{"key": "sim:two"}], "next_cursor": "0"},
        ]

        keys = load_generator.collect_prefixed_keys("127.0.0.1", 18084, "sim:")

        self.assertEqual(keys, ["sim:one", "sim:two"])
        self.assertTrue(
            request.call_args_list[0].args[0].startswith("http://127.0.0.1:18084/api/keys?")
        )
        self.assertIn("pattern=sim%3A%2A", request.call_args_list[0].args[0])

    @mock.patch.object(load_generator, "_admin_json_request")
    def test_cleanup_deletes_only_literal_prefix_keys(self, request):
        request.side_effect = [
            {"keys": [{"key": "sim:one"}, {"key": "other:keep"}], "next_cursor": "0"},
            {"deleted": True},
        ]

        deleted = load_generator.cleanup_prefix("127.0.0.1", 18084, "sim:")

        self.assertEqual(deleted, 1)
        self.assertEqual(request.call_count, 2)
        self.assertEqual(request.call_args_list[1].args[0], "http://127.0.0.1:18084/api/keys/sim%3Aone")
        self.assertEqual(request.call_args_list[1].kwargs["method"], "DELETE")


class SlowlogProbeTests(unittest.TestCase):
    @mock.patch.object(load_generator, "_admin_json_request")
    def test_slowlog_snapshot_uses_latest_id_and_server_threshold(self, request):
        request.return_value = {
            "entries": [{"id": 5}, {"id": 8}],
            "threshold_micros": 10000,
        }
        options, _ = load_generator.parse_options([])

        snapshot = load_generator._slowlog_snapshot(options)

        self.assertEqual(snapshot, (8, 10000))
        request.assert_called_once_with("http://127.0.0.1:18084/api/slowlog")

    @mock.patch.object(load_generator, "_admin_json_request")
    def test_slowlog_probe_accepts_only_new_hset_over_threshold(self, request):
        request.return_value = {
            "entries": [
                {"id": 10, "command": "HSET", "duration_micros": 30000},
                {"id": 11, "command": "HSET", "duration_micros": 9999},
                {"id": 12, "command": "GET", "duration_micros": 50000},
                {"id": 13, "command": "HSET", "duration_micros": 12000},
            ],
            "threshold_micros": 10000,
        }
        options, _ = load_generator.parse_options([])

        duration = load_generator._find_new_slow_hset(options, 10, 10000)

        self.assertEqual(duration, 12000)
        request.assert_called_once_with("http://127.0.0.1:18084/api/slowlog")

    @mock.patch.object(load_generator, "_find_new_slow_hset")
    @mock.patch.object(load_generator, "_create_slowlog_sample")
    @mock.patch.object(load_generator, "_slowlog_snapshot")
    def test_adaptive_probe_doubles_until_a_new_server_entry_appears(
        self, snapshot, create_sample, find_entry
    ):
        options, _ = load_generator.parse_options([])
        snapshot.side_effect = [(8, 10000), (10, 10000), (12, 10000)]
        create_sample.side_effect = [101, 202, 303]
        find_entry.side_effect = [None, None, 27899]

        attempts = load_generator._run_slowlog_probe(options)

        self.assertEqual([attempt.fields for attempt in attempts], [24000, 48000, 65536])
        self.assertEqual(
            [attempt.server_duration_micros for attempt in attempts],
            [None, None, 27899],
        )
        self.assertEqual(
            [call.args[1] for call in create_sample.call_args_list],
            [24000, 48000, 65536],
        )
        self.assertEqual(
            [call.args[2] for call in create_sample.call_args_list],
            [0, 1, 2],
        )

    @mock.patch.object(load_generator, "_slowlog_snapshot")
    def test_probe_can_be_disabled(self, snapshot):
        options, _ = load_generator.parse_options(["--slowlog-fields", "0"])

        self.assertEqual(load_generator._run_slowlog_probe(options), [])
        snapshot.assert_not_called()

    @mock.patch.object(load_generator, "RedisConnection")
    def test_each_large_hash_is_deleted_immediately_after_hset(self, connection_type):
        connection = connection_type.return_value
        connection.execute.return_value = 1
        options, _ = load_generator.parse_options([])

        load_generator._create_slowlog_sample(options, fields=2, attempt=3)

        self.assertEqual(connection.execute.call_count, 2)
        hset_command = connection.execute.call_args_list[0].args[0]
        delete_command = connection.execute.call_args_list[1].args[0]
        self.assertEqual(hset_command[0], "HSET")
        self.assertEqual(hset_command[1], "sim:slowlog:bulk-hash:3")
        self.assertEqual(delete_command, ["DEL", "sim:slowlog:bulk-hash:3"])


if __name__ == "__main__":
    unittest.main()
