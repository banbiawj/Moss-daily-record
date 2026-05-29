import unittest
import asyncio
import json

from mosslog.hub import EventHub
from mosslog.server import create_app, encode_sse


def route_endpoint(app, path, method):
    for route in app.routes:
        if getattr(route, "path", None) == path and method in getattr(route, "methods", set()):
            return route.endpoint
    raise AssertionError(f"Route not found: {method} {path}")


class ServerTest(unittest.TestCase):
    def test_snapshot_returns_current_events(self):
        hub = EventHub()
        hub.publish("debug", "started")
        app = create_app(hub)

        response = asyncio.run(route_endpoint(app, "/snapshot", "GET")())

        self.assertEqual(response.status_code, 200)
        payload = json.loads(response.body)
        self.assertEqual(payload["max_events"], 1000)
        self.assertEqual(payload["events"][0]["tag"], "debug")

    def test_clear_removes_events(self):
        hub = EventHub()
        hub.publish("debug", "started")
        app = create_app(hub)

        response = asyncio.run(route_endpoint(app, "/clear", "POST")())

        self.assertEqual(response.status_code, 200)
        self.assertEqual(json.loads(response.body), {"ok": True})
        self.assertEqual(hub.snapshot(), [])

    def test_index_serves_viewer_html(self):
        app = create_app(EventHub())

        response = asyncio.run(route_endpoint(app, "/", "GET")())

        self.assertEqual(response.status_code, 200)
        self.assertIn("text/html", response.headers["content-type"])
        self.assertIn("MossLog", response.body.decode("utf-8"))

    def test_encode_sse_formats_event(self):
        result = encode_sse({"id": 1, "tag": "llm"})

        self.assertTrue(result.startswith("event: mosslog\n"))
        self.assertIn('"tag": "llm"', result)
        self.assertTrue(result.endswith("\n\n"))


if __name__ == "__main__":
    unittest.main()
