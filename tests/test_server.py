import asyncio
import json
import unittest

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

    def test_debug_events_returns_compact_filtered_events(self):
        hub = EventHub()
        hub.publish("debug", "started", large={"hidden": True})
        error = hub.publish("error", "failed", error={"type": "ValueError"})
        app = create_app(hub)

        response = asyncio.run(
            route_endpoint(app, "/debug/events", "GET")(
                after_id=0,
                tags="error",
                limit=100,
                wait_ms=0,
                runtime_id=hub.runtime_id,
            )
        )

        payload = json.loads(response.body)
        self.assertEqual(payload["runtime_id"], hub.runtime_id)
        self.assertEqual(payload["last_id"], error["id"])
        self.assertEqual(payload["events"], [{key: error[key] for key in ("id", "time", "tag", "message")}])
        self.assertNotIn("fields", payload["events"][0])
        self.assertFalse(payload["reset"])

    def test_debug_events_reports_runtime_reset(self):
        hub = EventHub()
        app = create_app(hub)

        response = asyncio.run(
            route_endpoint(app, "/debug/events", "GET")(
                after_id=20,
                tags=None,
                limit=100,
                wait_ms=0,
                runtime_id="old-runtime",
            )
        )

        payload = json.loads(response.body)
        self.assertTrue(payload["reset"])
        self.assertEqual(payload["reset_reason"], "runtime_changed")
        self.assertEqual(payload["runtime_id"], hub.runtime_id)

    def test_debug_events_waits_for_matching_event(self):
        async def scenario():
            hub = EventHub()
            app = create_app(hub)
            endpoint = route_endpoint(app, "/debug/events", "GET")
            request = asyncio.create_task(
                endpoint(
                    after_id=0,
                    tags="error",
                    limit=100,
                    wait_ms=500,
                    runtime_id=hub.runtime_id,
                )
            )
            await asyncio.sleep(0.01)
            hub.publish("debug", "not selected")
            expected = hub.publish("error", "selected")
            response = await request
            payload = json.loads(response.body)
            self.assertEqual(payload["events"][0]["id"], expected["id"])

        asyncio.run(scenario())

    def test_debug_event_returns_full_event(self):
        hub = EventHub()
        event = hub.publish("error", "failed", error={"type": "ValueError"})
        app = create_app(hub)

        response = asyncio.run(
            route_endpoint(app, "/debug/events/{event_id}", "GET")(event["id"])
        )

        payload = json.loads(response.body)
        self.assertEqual(payload["runtime_id"], hub.runtime_id)
        self.assertEqual(payload["event"], event)


if __name__ == "__main__":
    unittest.main()
