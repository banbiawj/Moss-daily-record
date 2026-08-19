import asyncio
import threading
import unittest

from mosslog.hub import EventHub


class EventHubTest(unittest.TestCase):
    def test_publish_creates_event_and_keeps_ring_buffer_limit(self):
        hub = EventHub(max_events=2)

        first = hub.publish("debug", "first")
        second = hub.publish("llm", "second", model="gpt-4o")
        third = hub.publish("tool", "third")

        self.assertEqual(first["id"], 1)
        self.assertEqual(second["id"], 2)
        self.assertEqual(third["id"], 3)
        self.assertEqual([event["message"] for event in hub.snapshot()], ["second", "third"])
        self.assertEqual(second["fields"]["model"], "gpt-4o")
        self.assertIn("T", second["time"])
        self.assertEqual(hub.event_count, 2)
        self.assertEqual(hub.last_id, 3)
        self.assertEqual(len(hub.runtime_id), 32)

    def test_events_can_be_filtered_and_read_by_id(self):
        hub = EventHub(max_events=10)
        hub.publish("debug", "first")
        error = hub.publish("error", "failed")
        hub.publish("llm", "response")

        events, has_more = hub.events_after(0, tags={"error", "llm"}, limit=1)

        self.assertEqual([event["id"] for event in events], [error["id"]])
        self.assertTrue(has_more)
        self.assertEqual(hub.get_event(error["id"]), error)
        self.assertIsNone(hub.get_event(999))

    def test_subscribers_receive_events_and_clear_signal(self):
        async def scenario():
            hub = EventHub(max_events=10)
            subscriber = hub.subscribe()
            try:
                event = hub.publish("llm", "hello")
                received = await asyncio.wait_for(subscriber.get(), timeout=0.5)
                self.assertEqual(received, event)

                hub.clear()
                clear_event = await asyncio.wait_for(subscriber.get(), timeout=0.5)
                self.assertEqual(clear_event["type"], "clear")
            finally:
                hub.unsubscribe(subscriber)

            hub.publish("debug", "after unsubscribe")
            self.assertEqual(len(hub.subscribers), 0)

        asyncio.run(scenario())

    def test_publish_from_other_thread_reaches_async_subscriber(self):
        async def scenario():
            hub = EventHub(max_events=10)
            subscriber = hub.subscribe()
            try:
                thread = threading.Thread(target=lambda: hub.publish("llm", "from thread"))
                thread.start()
                received = await asyncio.wait_for(subscriber.get(), timeout=0.5)
                thread.join(timeout=1)

                self.assertEqual(received["tag"], "llm")
                self.assertEqual(received["message"], "from thread")
            finally:
                hub.unsubscribe(subscriber)

        asyncio.run(scenario())


if __name__ == "__main__":
    unittest.main()
