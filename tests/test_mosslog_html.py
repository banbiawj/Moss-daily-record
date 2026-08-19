from pathlib import Path
import re
import unittest


HTML_PATH = Path(__file__).resolve().parents[1] / "mosslog" / "static" / "index.html"


class MosslogHtmlDesignTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.html = HTML_PATH.read_text(encoding="utf-8")
        cls.css = cls.html.split("</style>", 1)[0]

    def test_theme_selectors_target_details_element(self):
        for tag in ("llm", "tool", "node", "debug", "error"):
            self.assertIn(f"details.{tag}", self.css)
            self.assertNotIn(f".{tag} details", self.css)

    def test_raw_payload_is_collapsible(self):
        self.assertIn('<details class="raw-data">', self.html)
        self.assertRegex(self.html, r"<summary>\s*Raw Payload\s*</summary>")
        self.assertNotIn('<div class="raw-data-title">Raw Payload</div>', self.html)

    def test_chat_blocks_are_plain_solid_surfaces(self):
        match = re.search(r"\.chat-block\s*\{(?P<body>.*?)\}", self.css, re.S)
        self.assertIsNotNone(match)
        block_css = match.group("body")
        self.assertNotIn("border: 1px solid var(--line)", block_css)
        self.assertIn("background: rgba(255, 255, 255, 0.72)", block_css)

    def test_keyboard_focus_is_visible(self):
        self.assertIn(":focus-visible", self.css)
        self.assertIn("outline: 2px solid #0f172a", self.css)

    def test_runtime_javascript_connects_snapshot_and_sse(self):
        self.assertIn('fetch("/snapshot")', self.html)
        self.assertIn('new EventSource("/events")', self.html)
        self.assertIn('fetch("/clear"', self.html)

    def test_messages_field_renders_as_role_based_message_list(self):
        self.assertIn("function createMessagesBlock(messages)", self.html)
        self.assertIn("fields.messages !== undefined", self.html)
        self.assertIn('roleEl.textContent = "Messages"', self.html)
        self.assertIn('content.startsWith("<runtime_context>")', self.html)
        self.assertIn('return "User · Runtime Context"', self.html)
        self.assertIn("message.tool_calls !== undefined", self.html)
        self.assertIn("function messageKind(message)", self.html)
        self.assertIn('item.className = `message-item message-${messageKind(message)}`', self.html)
        self.assertIn("max-height: 220px", self.css)
        self.assertIn("overflow-y: auto", self.css)
        for role in ("system", "user", "runtime", "assistant", "tool", "error"):
            self.assertIn(f".message-{role}", self.css)

    def test_control_buttons_use_icons_not_visible_text(self):
        markup = self.html.split("<script>", 1)[0]
        self.assertIn('id="pause-button"', markup)
        self.assertIn('id="clear-button"', markup)
        self.assertIn("<svg", markup)
        self.assertNotIn(">Pause<", markup)
        self.assertNotIn(">Clear<", markup)
        self.assertRegex(markup, r'id="pause-button"[^>]*aria-label="[^"]+"')
        self.assertRegex(markup, r'id="clear-button"[^>]*aria-label="[^"]+"')


if __name__ == "__main__":
    unittest.main()
