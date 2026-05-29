import json
import unittest

from mosslog.serializer import safe_serialize


class Unserializable:
    def __repr__(self):
        return "<Unserializable demo>"


class SafeSerializeTest(unittest.TestCase):
    def test_preserves_json_native_values(self):
        value = {
            "text": "hello",
            "items": [1, True, None],
            "nested": {"ok": "yes"},
        }

        result = safe_serialize(value)

        self.assertEqual(result, value)
        json.dumps(result)

    def test_converts_unserializable_values_to_repr(self):
        result = safe_serialize({"obj": Unserializable()})

        self.assertEqual(result, {"obj": "<Unserializable demo>"})
        json.dumps(result)

    def test_normalizes_exception_with_traceback(self):
        try:
            raise ValueError("bad output")
        except ValueError as exc:
            result = safe_serialize(exc)

        self.assertEqual(result["type"], "ValueError")
        self.assertEqual(result["message"], "bad output")
        self.assertIsInstance(result["traceback"], list)
        self.assertTrue(any("ValueError: bad output" in line for line in result["traceback"]))


if __name__ == "__main__":
    unittest.main()
