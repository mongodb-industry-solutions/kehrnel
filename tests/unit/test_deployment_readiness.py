"""Exercise real startup failures without a production server or database."""
import importlib.util
import json
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
import socket
import struct
import threading
import unittest

spec = importlib.util.spec_from_file_location("deployment_readiness", Path(__file__).parents[2] / "scripts/check_deployment_readiness.py")
probe = importlib.util.module_from_spec(spec)
spec.loader.exec_module(probe)


class ReadinessTests(unittest.TestCase):
    def test_rejects_nonfinite_or_nonpositive_wait_settings(self):
        for setting in ("timeout", "interval"):
            for value in (float("nan"), float("inf"), float("-inf"), 0, -1):
                with self.subTest(setting=setting, value=value):
                    with self.assertRaisesRegex(ValueError, "finite and positive"):
                        probe.wait_for_readiness("http://127.0.0.1:0", "new", **{setting: value})

    def server(self, replies):
        calls = []

        class Handler(BaseHTTPRequestHandler):
            def do_GET(self):
                calls.append(self.path)
                reply = replies.pop(0) if len(replies) > 1 else replies[0]
                if reply == "reset":
                    self.connection.setsockopt(socket.SOL_SOCKET, socket.SO_LINGER, struct.pack("ii", 1, 0))
                    self.connection.close()
                    self.close_connection = True
                    return
                self.send_response(200)
                self.end_headers()
                self.wfile.write(reply if isinstance(reply, bytes) else json.dumps(reply).encode())

            def log_message(self, *args):
                pass

        server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        thread = threading.Thread(target=server.serve_forever, kwargs={"poll_interval": .01}, daemon=True)
        thread.start()
        self.addCleanup(server.server_close)
        self.addCleanup(thread.join, 2)
        self.addCleanup(server.shutdown)
        return f"http://127.0.0.1:{server.server_port}", calls

    def test_retries_connection_reset_partial_json_and_old_revision(self):
        url, calls = self.server([
            "reset", b'{"ok":', {"ok": True, "build_sha": "old"},
            {"ok": True, "build_sha": "new"},
            {"paths": dict.fromkeys(probe.REQUIRED_ROUTES, {})},
        ])
        probe.wait_for_readiness(url, "new", timeout=2, interval=.01)
        self.assertEqual(calls, ["/health"] * 4 + ["/openapi.json"])

    def test_does_not_accept_wrong_revision(self):
        url, calls = self.server([{"ok": True, "build_sha": "old"}])
        with self.assertRaisesRegex(RuntimeError, "timed out"):
            probe.wait_for_readiness(url, "new", timeout=.3, interval=.01)
        self.assertNotIn("/openapi.json", calls)

    def test_requires_prepared_routes(self):
        replies = [{"ok": True, "build_sha": "new"}, {"paths": {}}] * 20
        url, calls = self.server(replies)
        with self.assertRaisesRegex(RuntimeError, "timed out"):
            probe.wait_for_readiness(url, "new", timeout=.3, interval=.01)
        self.assertIn("/openapi.json", calls)

    def test_retries_schema_transport_failure_as_a_complete_check(self):
        url, calls = self.server([
            {"ok": True, "build_sha": "new"}, "reset",
            {"ok": True, "build_sha": "new"}, {"paths": dict.fromkeys(probe.REQUIRED_ROUTES, {})},
        ])
        probe.wait_for_readiness(url, "new", timeout=2, interval=.01)
        self.assertEqual(calls, ["/health", "/openapi.json"] * 2)


    def test_accepts_mounted_route_capability_without_public_schema(self):
        url, calls = self.server([{"ok": True, "build_sha": "new", "capabilities": ["prepared-queries"]}])
        probe.wait_for_readiness(url, "new", timeout=2, interval=.01)
        self.assertEqual(calls, ["/health"])
