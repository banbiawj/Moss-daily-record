from __future__ import annotations

import asyncio
import json
from pathlib import Path
from typing import Any

from fastapi import FastAPI, HTTPException, Query, Request
from fastapi.responses import HTMLResponse, JSONResponse, StreamingResponse

from .hub import EventHub

STATIC_DIR = Path(__file__).resolve().parent / "static"
INDEX_PATH = STATIC_DIR / "index.html"
FALLBACK_INDEX = "<!doctype html><html><head><title>MossLog</title></head><body>MossLog</body></html>"


def encode_sse(event: dict[str, Any]) -> str:
    return "event: mosslog\n" + f"data: {json.dumps(event, ensure_ascii=False)}\n\n"


def event_meta(event: dict[str, Any]) -> dict[str, Any]:
    return {
        "id": event["id"],
        "time": event["time"],
        "tag": event["tag"],
        "message": event["message"],
    }


def parse_tags(value: str | None) -> set[str] | None:
    if not value:
        return None
    tags = {tag.strip() for tag in value.split(",") if tag.strip()}
    return tags or None


def debug_events_payload(
    hub: EventHub,
    *,
    after_id: int,
    tags: set[str] | None,
    limit: int,
) -> dict[str, Any]:
    events, has_more = hub.events_after(after_id, tags=tags, limit=limit)
    return {
        "runtime_id": hub.runtime_id,
        "events": [event_meta(event) for event in events],
        "event_count": hub.event_count,
        "last_id": hub.last_id,
        "has_more": has_more,
        "reset": False,
    }


def create_app(hub: EventHub) -> FastAPI:
    app = FastAPI(title="MossLog")

    @app.get("/", response_class=HTMLResponse)
    async def index() -> HTMLResponse:
        if INDEX_PATH.exists():
            return HTMLResponse(INDEX_PATH.read_text(encoding="utf-8"))
        return HTMLResponse(FALLBACK_INDEX)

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

    @app.get("/debug/events")
    async def debug_events(
        after_id: int = Query(default=0, ge=0),
        tags: str | None = None,
        limit: int = Query(default=100, ge=0, le=1000),
        wait_ms: int = Query(default=0, ge=0, le=30_000),
        runtime_id: str | None = None,
    ) -> JSONResponse:
        if runtime_id is not None and runtime_id != hub.runtime_id:
            return JSONResponse(
                {
                    "runtime_id": hub.runtime_id,
                    "events": [],
                    "event_count": hub.event_count,
                    "last_id": hub.last_id,
                    "has_more": False,
                    "reset": True,
                    "reset_reason": "runtime_changed",
                }
            )

        parsed_tags = parse_tags(tags)
        queue = hub.subscribe()
        try:
            payload = debug_events_payload(
                hub,
                after_id=after_id,
                tags=parsed_tags,
                limit=limit,
            )
            if payload["events"] or wait_ms == 0 or limit == 0:
                return JSONResponse(payload)

            deadline = asyncio.get_running_loop().time() + wait_ms / 1000
            while True:
                remaining = deadline - asyncio.get_running_loop().time()
                if remaining <= 0:
                    return JSONResponse(payload)
                try:
                    await asyncio.wait_for(queue.get(), timeout=remaining)
                except asyncio.TimeoutError:
                    return JSONResponse(payload)
                payload = debug_events_payload(
                    hub,
                    after_id=after_id,
                    tags=parsed_tags,
                    limit=limit,
                )
                if payload["events"]:
                    return JSONResponse(payload)
        finally:
            hub.unsubscribe(queue)

    @app.get("/debug/events/{event_id}")
    async def debug_event(event_id: int) -> JSONResponse:
        event = hub.get_event(event_id)
        if event is None:
            raise HTTPException(status_code=404, detail="event not found")
        return JSONResponse({"runtime_id": hub.runtime_id, "event": event})

    @app.post("/clear")
    async def clear() -> JSONResponse:
        hub.clear()
        return JSONResponse({"ok": True})

    return app
