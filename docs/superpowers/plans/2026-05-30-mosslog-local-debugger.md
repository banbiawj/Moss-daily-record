# MossLog Local Debugger Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Build the first working MossLog Python package: manual `mosslog()` event logging, `mossview()` local FastAPI viewer, SSE live updates, snapshot loading, clear behavior, and the approved Swagger-style Chat/IO frontend.

**Architecture:** The package keeps all events in an in-memory hub with a bounded ring buffer and async subscriber queues. `mossview()` starts a Uvicorn/FastAPI app in a background thread; the static frontend loads `/snapshot`, connects to `/events` with `EventSource`, and renders log events as solid color expandable blocks.

**Tech Stack:** Python standard library, FastAPI, Uvicorn, `unittest`, FastAPI `TestClient`, vanilla HTML/CSS/JavaScript.

---

## File Structure

- Create `mosslog/__init__.py`: public exports for `mosslog`, `mossview`, and test reset helper.
- Create `mosslog/api.py`: global runtime, public API, background server lifecycle.
- Create `mosslog/hub.py`: event creation, ring buffer, subscriber queue management, clear broadcast.
- Create `mosslog/serializer.py`: safe JSON serialization and exception normalization.
- Create `mosslog/server.py`: FastAPI app factory, `/`, `/snapshot`, `/events`, `/clear`, static viewer loading.
- Create `mosslog/static/index.html`: approved UI direction adapted from `mosslog.html`, with runtime JS.
- Create `examples/basic_usage.py`: local demo script.
- Modify `tests/test_mosslog_html.py`: point UI structure assertions at `mosslog/static/index.html`.
- Create `tests/test_serializer.py`: serializer behavior.
- Create `tests/test_hub.py`: event buffer and subscriber behavior.
- Create `tests/test_api.py`: public API behavior.
- Create `tests/test_server.py`: FastAPI endpoint behavior.
- Create `requirements.txt`: `fastapi`, `uvicorn`.

The workspace is not a git repository, so commit steps are omitted.

---

### Task 1: Serializer

**Files:**
- Create: `mosslog/serializer.py`
- Create: `tests/test_serializer.py`

- [ ] **Step 1: Write the failing serializer tests**

Create `tests/test_serializer.py`:

```python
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
```

- [ ] **Step 2: Run tests and verify they fail**

Run: `python -m unittest tests.test_serializer`

Expected: import failure because `mosslog.serializer` does not exist yet.

- [ ] **Step 3: Implement serializer**

Create `mosslog/serializer.py`:

```python
from __future__ import annotations

import json
import traceback
from collections.abc import Mapping
from dataclasses import asdict, is_dataclass
from typing import Any


def safe_serialize(value: Any) -> Any:
    if isinstance(value, BaseException):
        return {
            "type": type(value).__name__,
            "message": str(value),
            "traceback": traceback.format_exception(type(value), value, value.__traceback__),
        }

    if is_dataclass(value) and not isinstance(value, type):
        return safe_serialize(asdict(value))

    if isinstance(value, Mapping):
        return {str(key): safe_serialize(item) for key, item in value.items()}

    if isinstance(value, (list, tuple, set, frozenset)):
        return [safe_serialize(item) for item in value]

    try:
        json.dumps(value)
    except (TypeError, ValueError):
        return repr(value)

    return value
```

- [ ] **Step 4: Run serializer tests and verify they pass**

Run: `python -m unittest tests.test_serializer`

Expected: `OK`.

---

### Task 2: Event Hub

**Files:**
- Create: `mosslog/hub.py`
- Create: `tests/test_hub.py`

- [ ] **Step 1: Write failing hub tests**

Create `tests/test_hub.py`:

```python
import asyncio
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


if __name__ == "__main__":
    unittest.main()
```

- [ ] **Step 2: Run tests and verify they fail**

Run: `python -m unittest tests.test_hub`

Expected: import failure because `mosslog.hub` does not exist yet.

- [ ] **Step 3: Implement hub**

Create `mosslog/hub.py`:

```python
from __future__ import annotations

import asyncio
import threading
from collections import deque
from datetime import datetime, timezone
from typing import Any

from .serializer import safe_serialize


class EventHub:
    def __init__(self, max_events: int = 1000):
        self.max_events = max_events
        self._events: deque[dict[str, Any]] = deque(maxlen=max_events)
        self._next_id = 1
        self._subscribers: set[asyncio.Queue] = set()
        self._lock = threading.Lock()

    @property
    def subscribers(self) -> set[asyncio.Queue]:
        return self._subscribers

    def publish(self, tag: str, message: Any = None, **fields: Any) -> dict[str, Any]:
        with self._lock:
            event = {
                "id": self._next_id,
                "time": datetime.now(timezone.utc).astimezone().isoformat(),
                "tag": str(tag),
                "message": safe_serialize(message),
                "fields": safe_serialize(fields),
            }
            self._next_id += 1
            self._events.append(event)
            subscribers = list(self._subscribers)

        self._broadcast(event, subscribers)
        return event

    def snapshot(self) -> list[dict[str, Any]]:
        with self._lock:
            return list(self._events)

    def clear(self) -> dict[str, Any]:
        with self._lock:
            self._events.clear()
            clear_event = {"type": "clear"}
            subscribers = list(self._subscribers)

        self._broadcast(clear_event, subscribers)
        return clear_event

    def subscribe(self) -> asyncio.Queue:
        queue: asyncio.Queue = asyncio.Queue()
        with self._lock:
            self._subscribers.add(queue)
        return queue

    def unsubscribe(self, queue: asyncio.Queue) -> None:
        with self._lock:
            self._subscribers.discard(queue)

    def _broadcast(self, event: dict[str, Any], subscribers: list[asyncio.Queue]) -> None:
        for queue in subscribers:
            try:
                queue.put_nowait(event)
            except asyncio.QueueFull:
                pass
```

- [ ] **Step 4: Run serializer and hub tests**

Run: `python -m unittest tests.test_serializer tests.test_hub`

Expected: `OK`.

---

### Task 3: FastAPI Server

**Files:**
- Create: `mosslog/server.py`
- Create: `tests/test_server.py`
- Create: `requirements.txt`

- [ ] **Step 1: Add dependencies**

Create `requirements.txt`:

```text
fastapi
uvicorn
```

- [ ] **Step 2: Write failing server tests**

Create `tests/test_server.py`:

```python
import unittest

from fastapi.testclient import TestClient

from mosslog.hub import EventHub
from mosslog.server import create_app, encode_sse


class ServerTest(unittest.TestCase):
    def test_snapshot_returns_current_events(self):
        hub = EventHub()
        hub.publish("debug", "started")
        client = TestClient(create_app(hub))

        response = client.get("/snapshot")

        self.assertEqual(response.status_code, 200)
        payload = response.json()
        self.assertEqual(payload["max_events"], 1000)
        self.assertEqual(payload["events"][0]["tag"], "debug")

    def test_clear_removes_events(self):
        hub = EventHub()
        hub.publish("debug", "started")
        client = TestClient(create_app(hub))

        response = client.post("/clear")

        self.assertEqual(response.status_code, 200)
        self.assertEqual(response.json(), {"ok": True})
        self.assertEqual(hub.snapshot(), [])

    def test_index_serves_viewer_html(self):
        client = TestClient(create_app(EventHub()))

        response = client.get("/")

        self.assertEqual(response.status_code, 200)
        self.assertIn("text/html", response.headers["content-type"])
        self.assertIn("MossLog", response.text)

    def test_encode_sse_formats_event(self):
        result = encode_sse({"id": 1, "tag": "llm"})

        self.assertTrue(result.startswith("event: mosslog\n"))
        self.assertIn('"tag": "llm"', result)
        self.assertTrue(result.endswith("\n\n"))


if __name__ == "__main__":
    unittest.main()
```

- [ ] **Step 3: Run tests and verify they fail**

Run: `python -m unittest tests.test_server`

Expected: import failure because `mosslog.server` does not exist yet.

- [ ] **Step 4: Implement server**

Create `mosslog/server.py`:

```python
from __future__ import annotations

import asyncio
import json
from pathlib import Path
from typing import Any

from fastapi import FastAPI, Request
from fastapi.responses import HTMLResponse, JSONResponse, StreamingResponse

from .hub import EventHub


STATIC_DIR = Path(__file__).resolve().parent / "static"
INDEX_PATH = STATIC_DIR / "index.html"


def encode_sse(event: dict[str, Any]) -> str:
    return "event: mosslog\n" + f"data: {json.dumps(event, ensure_ascii=False)}\n\n"


def create_app(hub: EventHub) -> FastAPI:
    app = FastAPI(title="MossLog")

    @app.get("/", response_class=HTMLResponse)
    async def index() -> HTMLResponse:
        return HTMLResponse(INDEX_PATH.read_text(encoding="utf-8"))

    @app.get("/snapshot")
    async def snapshot() -> JSONResponse:
        return JSONResponse({"events": hub.snapshot(), "max_events": hub.max_events})

    @app.get("/events")
    async def events(request: Request) -> StreamingResponse:
        queue = hub.subscribe()

        async def stream():
            try:
                while True:
                    if await request.is_disconnected():
                        break
                    try:
                        event = await asyncio.wait_for(queue.get(), timeout=15)
                    except asyncio.TimeoutError:
                        yield ": keepalive\n\n"
                        continue
                    yield encode_sse(event)
            finally:
                hub.unsubscribe(queue)

        return StreamingResponse(stream(), media_type="text/event-stream")

    @app.post("/clear")
    async def clear() -> JSONResponse:
        hub.clear()
        return JSONResponse({"ok": True})

    return app
```

- [ ] **Step 5: Run server tests**

Run: `python -m unittest tests.test_server`

Expected: `OK`.

---

### Task 4: Public API And Background Server

**Files:**
- Create: `mosslog/__init__.py`
- Create: `mosslog/api.py`
- Create: `tests/test_api.py`

- [ ] **Step 1: Write failing API tests**

Create `tests/test_api.py`:

```python
import unittest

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


if __name__ == "__main__":
    unittest.main()
```

- [ ] **Step 2: Run tests and verify they fail**

Run: `python -m unittest tests.test_api`

Expected: import failure because `mosslog.api` and package exports do not exist yet.

- [ ] **Step 3: Implement public API**

Create `mosslog/api.py`:

```python
from __future__ import annotations

import threading
import webbrowser
from dataclasses import dataclass
from typing import Any

import uvicorn

from .hub import EventHub
from .server import create_app


@dataclass
class MossRuntime:
    hub: EventHub
    host: str
    port: int
    server: uvicorn.Server | None = None
    thread: threading.Thread | None = None
    started: bool = False

    @property
    def url(self) -> str:
        return f"http://{self.host}:{self.port}"


_runtime = MossRuntime(hub=EventHub(), host="127.0.0.1", port=8765)
_runtime_lock = threading.Lock()


def mosslog(tag: str, message: object = None, **fields: Any) -> dict[str, Any] | None:
    try:
        return _runtime.hub.publish(tag, message, **fields)
    except Exception:
        return None


def mossview(
    host: str = "127.0.0.1",
    port: int = 8765,
    open_browser: bool = True,
    max_events: int = 1000,
) -> MossRuntime:
    global _runtime

    with _runtime_lock:
        if _runtime.started:
            if open_browser:
                webbrowser.open(_runtime.url)
            return _runtime

        _runtime = MossRuntime(hub=EventHub(max_events=max_events), host=host, port=port)

        if port == 0:
            _runtime.started = True
            return _runtime

        app = create_app(_runtime.hub)
        config = uvicorn.Config(app, host=host, port=port, log_level="warning")
        server = uvicorn.Server(config)
        thread = threading.Thread(target=server.run, name="mosslog-viewer", daemon=True)

        _runtime.server = server
        _runtime.thread = thread
        _runtime.started = True
        thread.start()

    if open_browser:
        webbrowser.open(_runtime.url)

    return _runtime


def _reset_for_tests() -> None:
    global _runtime
    with _runtime_lock:
        if _runtime.server is not None:
            _runtime.server.should_exit = True
        _runtime = MossRuntime(hub=EventHub(), host="127.0.0.1", port=8765)
```

Create `mosslog/__init__.py`:

```python
from .api import mosslog, mossview

__all__ = ["mosslog", "mossview"]
```

- [ ] **Step 4: Run API tests**

Run: `python -m unittest tests.test_api`

Expected: `OK`.

---

### Task 5: Static Viewer

**Files:**
- Create: `mosslog/static/index.html`
- Modify: `tests/test_mosslog_html.py`

- [ ] **Step 1: Update failing UI structure tests**

Modify `tests/test_mosslog_html.py` so `HTML_PATH` points to `mosslog/static/index.html`, and keep assertions for:

```python
HTML_PATH = Path(__file__).resolve().parents[1] / "mosslog" / "static" / "index.html"
```

Add assertions that runtime JS exists:

```python
    def test_runtime_javascript_connects_snapshot_and_sse(self):
        self.assertIn('fetch("/snapshot")', self.html)
        self.assertIn('new EventSource("/events")', self.html)
        self.assertIn('fetch("/clear"', self.html)
```

- [ ] **Step 2: Run UI tests and verify they fail**

Run: `python -m unittest tests.test_mosslog_html`

Expected: file not found because `mosslog/static/index.html` does not exist yet.

- [ ] **Step 3: Create runtime viewer**

Create `mosslog/static/index.html` using the approved `mosslog.html` visual structure, plus JavaScript functions:

```javascript
async function loadSnapshot() {
  const response = await fetch("/snapshot");
  const payload = await response.json();
  events = payload.events || [];
  render();
}

function connectEvents() {
  source = new EventSource("/events");
  source.addEventListener("mosslog", (message) => {
    const event = JSON.parse(message.data);
    if (event.type === "clear") {
      events = [];
    } else {
      events.push(event);
    }
    render();
  });
}

async function clearEvents() {
  await fetch("/clear", { method: "POST" });
  events = [];
  render();
}
```

The viewer must include:

- `details.${tag}` event cards.
- `.io-view` and `.chat-block`.
- Folded `<details class="raw-data">`.
- Tag filter buttons.
- Client-side pause button.
- Client-side clear button wired to `/clear`.
- Safe text insertion with `textContent`, not raw event HTML.

- [ ] **Step 4: Run UI and server tests**

Run: `python -m unittest tests.test_mosslog_html tests.test_server`

Expected: `OK`.

---

### Task 6: Example And Full Verification

**Files:**
- Create: `examples/basic_usage.py`

- [ ] **Step 1: Create example script**

Create `examples/basic_usage.py`:

```python
from __future__ import annotations

import time

from mosslog import mosslog, mossview


def main() -> None:
    mossview()
    mosslog("debug", "agent started", pid="demo")
    mosslog("node", "planner node -> search", input={"question": "整理今天的日志"}, output={"next": "search"})
    mosslog(
        "llm",
        "openai response received",
        model="gpt-4o",
        duration_ms=1420,
        input=[{"role": "user", "content": "整理今天的日志"}],
        output={"role": "assistant", "content": "我会先读取记录，然后再为你整理。"},
        tool_call={"name": "read_daily_records", "arguments": {"date": "2026-05-30"}},
        usage={"prompt_tokens": 842, "completion_tokens": 442},
    )
    mosslog("tool", "read_daily_records", output=["09:20 整理 agent 日志需求", "10:05 测试 OpenAI SDK 调用"])

    try:
        raise ValueError("Expecting property name enclosed in double quotes")
    except ValueError as exc:
        mosslog("error", "failed to parse model output", error=exc)

    print("MossLog viewer: http://127.0.0.1:8765")
    time.sleep(60)


if __name__ == "__main__":
    main()
```

- [ ] **Step 2: Run the full test suite**

Run: `python -m unittest discover`

Expected: all tests pass.

- [ ] **Step 3: Verify the static viewer endpoint**

Run: `python -m unittest tests.test_server tests.test_mosslog_html`

Expected: all endpoint and HTML structure tests pass.

- [ ] **Step 4: Manual smoke command**

Run: `python examples/basic_usage.py`

Expected: script prints `MossLog viewer: http://127.0.0.1:8765`, browser viewer can be opened, and events appear.
