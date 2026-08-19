import json
import unittest
from unittest.mock import patch

from mosslog.mcp_server import MossLogClient


class FakeResponse:
    def __init__(self, payload, status=200):
        self.payload = payload
        self.status = status

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc, traceback):
        return None

    def read(self):
        return json.dumps(self.payload).encode("utf-8")


class MossLogClientTest(unittest.TestCase):
    def test_get_status_reads_debug_endpoint(self):
        payload = {
            "runtime_id": "runtime-1",
            "events": [],
            "event_count": 4,
            "last_id": 4,
            "has_more": False,
            "reset": False,
        }
        with patch("mosslog.mcp_server.urlopen", return_value=FakeResponse(payload)):
            result = MossLogClient("http://127.0.0.1:8791").get_status()

        self.assertTrue(result["available"])
        self.assertEqual(result["runtime_id"], "runtime-1")
        self.assertEqual(result["last_id"], 4)

    def test_list_events_passes_filters_and_returns_metadata(self):
        payload = {
            "runtime_id": "runtime-1",
            "events": [{"id": 5, "tag": "error", "message": "failed", "time": "now"}],
            "event_count": 5,
            "last_id": 5,
            "has_more": False,
            "reset": False,
        }
        with patch("mosslog.mcp_server.urlopen", return_value=FakeResponse(payload)) as request:
            result = MossLogClient().list_events(
                after_id=4,
                tags=["error"],
                limit=20,
                runtime_id="runtime-1",
            )

        requested_url = request.call_args.args[0].full_url
        self.assertIn("after_id=4", requested_url)
        self.assertIn("tags=error", requested_url)
        self.assertIn("runtime_id=runtime-1", requested_url)
        self.assertEqual(result["events"][0]["id"], 5)

    def test_watch_events_marks_empty_response_as_timeout(self):
        payload = {
            "runtime_id": "runtime-1",
            "events": [],
            "event_count": 5,
            "last_id": 5,
            "has_more": False,
            "reset": False,
        }
        with patch("mosslog.mcp_server.urlopen", return_value=FakeResponse(payload)):
            result = MossLogClient().watch_events(after_id=5, timeout_ms=10)

        self.assertTrue(result["timed_out"])


if __name__ == "__main__":
    unittest.main()
