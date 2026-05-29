import unittest
import socket

import mosslog.api as api
from mosslog import mosslog, mossview


class ApiTest(unittest.TestCase):
    def setUp(self):
        api._reset_for_tests()

    def test_mosslog_publishes_to_default_hub_without_server(self):
        event = mosslog("debug", "hello", count=1)

        self.assertEqual(event["tag"], "debug")
        self.assertEqual(event["message"], "hello")
        self.assertEqual(event["fields"]["count"], 1)
        self.assertEqual(api._runtime.hub.snapshot(), [event])

    def test_mosslog_never_raises_for_unserializable_input(self):
        class Demo:
            pass

        event = mosslog("debug", "object", value=Demo())

        self.assertIn("Demo", event["fields"]["value"])

    def test_mossview_reuses_existing_runtime(self):
        first = mossview(open_browser=False, port=0)
        second = mossview(open_browser=False, port=0)

        self.assertIs(first, second)
        self.assertIsNotNone(api._runtime)

    def test_mossview_raises_clear_error_when_port_is_busy(self):
        with socket.socket() as sock:
            sock.bind(("127.0.0.1", 0))
            port = sock.getsockname()[1]

            with self.assertRaisesRegex(OSError, f"127.0.0.1:{port}"):
                mossview(open_browser=False, port=port)


if __name__ == "__main__":
    unittest.main()
