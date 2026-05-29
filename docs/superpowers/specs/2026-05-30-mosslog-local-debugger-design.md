# MossLog Local Debugger Design

## Goal

MossLog is a lightweight local debugging viewer for Python agent development. It lets a developer add simple manual log calls inside agent code, then watch those events stream into a local browser page in real time.

The first implementation targets local development only:

- No database.
- No cloud upload.
- No account system.
- No automatic LangChain, LangGraph, or OpenAI SDK instrumentation.
- No long-term production tracing.

The product shape is a temporary local debug session:

```python
from mosslog import mossview, mosslog

mossview()

mosslog("debug", "agent started")
mosslog("llm", "openai response received", input=messages, output=response)
mosslog("tool", "read_daily_records", input={"date": "2026-05-30"}, output=rows)
```

The browser opens a FastAPI-powered page and receives new events through Server-Sent Events.

## Public API

### `mossview`

```python
def mossview(
    host: str = "127.0.0.1",
    port: int = 8765,
    open_browser: bool = True,
    max_events: int = 1000,
) -> None:
    ...
```

Responsibilities:

- Start the local FastAPI viewer in a background thread.
- Keep the caller's Python script running normally.
- Serve the HTML/CSS/JS viewer.
- Expose snapshot and SSE endpoints.
- Open the browser when `open_browser=True`.
- Reuse the existing server if `mossview()` is called more than once in the same process.

Port conflict behavior for MVP: raise a clear error that includes the attempted URL and port.

### `mosslog`

```python
def mosslog(tag: str, message: object = None, **fields) -> None:
    ...
```

Responsibilities:

- Create one structured event.
- Store it in an in-memory ring buffer.
- Publish it to all active SSE subscribers.
- Never break the user's agent if logging itself fails.

Rules:

- `tag` is a free string such as `llm`, `tool`, `node`, `debug`, or `error`.
- `message` is the main human-readable text. It may also be a dict, list, exception, or arbitrary object.
- `fields` stores structured detail such as `input`, `output`, `model`, `duration_ms`, `usage`, `metadata`, or `error`.
- Non-JSON-serializable values are converted safely with `repr()`.
- Exceptions are normalized into type, message, and traceback data.

## Event Schema

Each event is stored and streamed as JSON:

```json
{
  "id": 37,
  "time": "2026-05-30T10:30:15.431+08:00",
  "tag": "llm",
  "message": "openai response received",
  "fields": {
    "model": "gpt-4o",
    "duration_ms": 1420,
    "input": [
      {"role": "user", "content": "整理今天的日志"}
    ],
    "output": {
      "role": "assistant",
      "content": "我会先读取记录，然后再为你整理。"
    }
  }
}
```

The viewer treats `input`, `output`, `error`, `tool_call`, `tool_calls`, `usage`, and `duration_ms` as recognizable fields, but the backend does not require any specific schema beyond `tag`, `message`, and `fields`.

## Architecture

```text
User Python code
  |
  | mossview()
  | mosslog(tag, message, **fields)
  v
MossLog runtime
  |
  | in-memory ring buffer
  | subscriber queues
  v
FastAPI app in background thread
  |
  | GET  /
  | GET  /snapshot
  | GET  /events
  | POST /clear
  v
Browser viewer
```

### Runtime Components

- `mosslog/__init__.py`: exports `mossview` and `mosslog`.
- `mosslog/api.py`: public API functions and global runtime access.
- `mosslog/hub.py`: event buffer, event ids, subscriber queues, clear behavior.
- `mosslog/serializer.py`: safe JSON serialization and exception normalization.
- `mosslog/server.py`: FastAPI app, background server thread, routes.
- `mosslog/static/index.html`: viewer UI.
- `tests/`: unit tests for serialization, hub behavior, and HTTP/SSE endpoints.

## Server Endpoints

### `GET /`

Returns the browser viewer page.

### `GET /snapshot`

Returns the current in-memory events:

```json
{
  "events": [...],
  "max_events": 1000
}
```

The frontend loads this first so a browser refresh does not start from an empty screen.

### `GET /events`

Streams new events using SSE:

```text
event: mosslog
data: {"id": 38, "tag": "tool", "...": "..."}
```

The browser uses `EventSource("/events")`.

### `POST /clear`

Clears the server-side in-memory buffer and broadcasts a clear event to connected viewers.

This endpoint exists only for local viewer convenience. It does not control or pause the user's agent.

## Frontend Design

The approved UI direction is based on `mosslog.html`.

Principles:

- No navigation bar.
- Swagger-like flat event blocks.
- Solid color themes per tag.
- The expanded body prioritizes human-readable IO over raw JSON.
- Raw payload is present but folded by default.

Event block layout:

```text
[time] [tag] [message] [metadata]

expanded body:
  Chat / IO View
    User / Input State
    Assistant / Output State
    Tool Call / Tool Result
    Error

  Raw Payload
    collapsed JSON
```

Tag theming:

- `llm`: blue
- `tool`: green
- `node`: purple
- `debug`: amber
- `error`: red
- unknown tags: neutral gray

The frontend should derive readable blocks from event fields:

- If `fields.input` exists, show it as `Input` or `User`.
- If `fields.output` exists, show it as `Output` or `Assistant`.
- If `fields.tool_call` or `fields.tool_calls` exists, show tool call blocks.
- If `fields.error` exists or tag is `error`, show error content.
- Always allow the user to inspect the raw event JSON.

Toolbar behavior:

- Tag filters are client-side in the MVP.
- Pause is client-side only: it stops appending visible events while the EventSource remains connected.
- Clear calls `POST /clear` and clears the current visible list.

## Error Handling

MossLog should be safe to leave inside development scripts.

- `mosslog()` must not raise from serialization or publishing failures.
- Server startup errors should be explicit and actionable.
- Port conflicts should include the host and port.
- SSE subscriber cleanup should happen when the browser disconnects.
- Large or unusual Python objects should degrade to `repr()` instead of crashing.

## Privacy And Safety

MVP defaults:

- Bind to `127.0.0.1`.
- Do not write logs to disk.
- Do not upload anything.
- Do not expose remote access by default.

The first version will not implement automatic secret redaction. The README and viewer should state that any value passed to `mosslog()` is visible in the local browser session.

## Testing Plan

Core tests:

- `mosslog(tag, message, **fields)` creates normalized events.
- Non-serializable objects become readable strings.
- Exceptions include type, message, and traceback.
- Ring buffer enforces `max_events`.
- Multiple subscribers receive newly published events.
- Clearing the hub removes snapshot events.
- FastAPI `/snapshot` returns the current events.
- FastAPI `/events` streams event data in SSE format.
- Static viewer HTML contains the approved UI structure:
  - Swagger-style `details` blocks.
  - chat/IO view.
  - folded raw payload.

Manual verification:

- Run a sample Python script.
- Confirm `mossview()` starts in the background.
- Open `http://127.0.0.1:8765`.
- Confirm snapshot loads.
- Confirm new `mosslog()` calls appear live.
- Confirm tag filters, pause, clear, and raw payload expansion work.

## Out Of Scope For First Implementation

- SQLite or persistent history.
- LangChain callback handlers.
- LangGraph automatic node wrapping.
- OpenAI SDK monkey-patching or automatic instrumentation.
- Authentication.
- Remote team sharing.
- Replay or re-run controls.
- Editing agent input from the browser.
- Production observability dashboards.

These can be added later because the first version keeps the core event schema generic.

## Implementation Readiness

The implementation can begin after this design is reviewed. The next step is to write a concrete implementation plan that breaks the work into tested increments:

1. Package scaffold and public API.
2. Event serialization and hub.
3. FastAPI server and background thread.
4. Static viewer using the approved `mosslog.html` direction.
5. Example script and verification.
