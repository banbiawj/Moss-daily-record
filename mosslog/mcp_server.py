from __future__ import annotations

import json
import os
from typing import Any
from urllib.error import HTTPError, URLError
from urllib.parse import urlencode
from urllib.request import Request, urlopen

DEFAULT_MOSSLOG_URL = "http://127.0.0.1:8791"
MAX_MCP_RESPONSE_BYTES = 100_000


class MossLogClient:
    def __init__(self, base_url: str | None = None) -> None:
        self.base_url = (base_url or os.getenv("MOSSLOG_URL") or DEFAULT_MOSSLOG_URL).rstrip("/")

    def get_status(self) -> dict[str, Any]:
        status, payload = self._request("/debug/events", {"limit": 0})
        if status != 200:
            return self._unavailable(status, payload)
        return {
            "available": True,
            "url": self.base_url,
            "runtime_id": payload["runtime_id"],
            "event_count": payload["event_count"],
            "last_id": payload["last_id"],
        }

    def list_events(
        self,
        *,
        after_id: int = 0,
        tags: list[str] | None = None,
        limit: int = 100,
        runtime_id: str | None = None,
    ) -> dict[str, Any]:
        params: dict[str, Any] = {
            "after_id": max(0, after_id),
            "limit": min(max(0, limit), 1000),
        }
        if tags:
            params["tags"] = ",".join(tags)
        if runtime_id:
            params["runtime_id"] = runtime_id
        status, payload = self._request("/debug/events", params)
        if status != 200:
            return self._unavailable(status, payload)
        return {"available": True, **payload}

    def get_event(self, event_id: int) -> dict[str, Any]:
        status, payload = self._request(f"/debug/events/{event_id}")
        if status == 404:
            return {
                "available": True,
                "found": False,
                "event_id": event_id,
                "error": "event not found",
            }
        if status != 200:
            return self._unavailable(status, payload)
        result = {"available": True, "found": True, **payload}
        return self._limit_event_result(result)

    def watch_events(
        self,
        *,
        after_id: int,
        tags: list[str] | None = None,
        timeout_ms: int = 30_000,
        runtime_id: str | None = None,
    ) -> dict[str, Any]:
        bounded_timeout = min(max(0, timeout_ms), 30_000)
        params: dict[str, Any] = {
            "after_id": max(0, after_id),
            "limit": 1000,
            "wait_ms": bounded_timeout,
        }
        if tags:
            params["tags"] = ",".join(tags)
        if runtime_id:
            params["runtime_id"] = runtime_id
        status, payload = self._request(
            "/debug/events",
            params,
            timeout_seconds=bounded_timeout / 1000 + 5,
        )
        if status != 200:
            return self._unavailable(status, payload)
        return {
            "available": True,
            "timed_out": not payload["events"] and not payload["reset"],
            **payload,
        }

    def _request(
        self,
        path: str,
        params: dict[str, Any] | None = None,
        *,
        timeout_seconds: float = 5,
    ) -> tuple[int, dict[str, Any]]:
        query = f"?{urlencode(params)}" if params else ""
        request = Request(f"{self.base_url}{path}{query}", method="GET")
        try:
            with urlopen(request, timeout=timeout_seconds) as response:
                return response.status, json.loads(response.read().decode("utf-8"))
        except HTTPError as exc:
            try:
                payload = json.loads(exc.read().decode("utf-8"))
            except (json.JSONDecodeError, UnicodeDecodeError):
                payload = {"detail": str(exc)}
            return exc.code, payload
        except (URLError, OSError, TimeoutError) as exc:
            return 0, {"detail": str(exc)}

    def _unavailable(self, status: int, payload: dict[str, Any]) -> dict[str, Any]:
        return {
            "available": False,
            "url": self.base_url,
            "status": status,
            "error": str(payload.get("detail") or "MossLog is unavailable"),
        }

    @staticmethod
    def _limit_event_result(result: dict[str, Any]) -> dict[str, Any]:
        encoded = json.dumps(result, ensure_ascii=False).encode("utf-8")
        if len(encoded) <= MAX_MCP_RESPONSE_BYTES:
            return result

        event = result.get("event") or {}
        fields = json.dumps(event.get("fields", {}), ensure_ascii=False)
        return {
            "available": True,
            "found": True,
            "runtime_id": result.get("runtime_id"),
            "event": {
                "id": event.get("id"),
                "time": event.get("time"),
                "tag": event.get("tag"),
                "message": event.get("message"),
                "fields_preview": fields[:80_000],
            },
            "truncated": True,
            "original_bytes": len(encoded),
        }


def create_mcp_server(client: MossLogClient | None = None):
    try:
        from mcp.server.fastmcp import FastMCP
    except ImportError as exc:
        raise RuntimeError('MCP support is not installed; use pip install -e ".[mcp]"') from exc

    mosslog_client = client or MossLogClient()
    server = FastMCP("MossLog")

    @server.tool()
    def mosslog_get_status() -> dict[str, Any]:
        """Check whether the local MossLog viewer is available."""
        return mosslog_client.get_status()

    @server.tool()
    def mosslog_list_events(
        after_id: int = 0,
        tags: list[str] | None = None,
        limit: int = 100,
        runtime_id: str | None = None,
    ) -> dict[str, Any]:
        """List compact MossLog events from the current in-memory buffer."""
        return mosslog_client.list_events(
            after_id=after_id,
            tags=tags,
            limit=limit,
            runtime_id=runtime_id,
        )

    @server.tool()
    def mosslog_get_event(event_id: int) -> dict[str, Any]:
        """Get one MossLog event including its full fields payload."""
        return mosslog_client.get_event(event_id)

    @server.tool()
    def mosslog_watch_events(
        after_id: int,
        tags: list[str] | None = None,
        timeout_ms: int = 30_000,
        runtime_id: str | None = None,
    ) -> dict[str, Any]:
        """Wait briefly for new MossLog events after an event ID."""
        return mosslog_client.watch_events(
            after_id=after_id,
            tags=tags,
            timeout_ms=timeout_ms,
            runtime_id=runtime_id,
        )

    return server


def main() -> None:
    try:
        server = create_mcp_server()
    except RuntimeError as exc:
        raise SystemExit(str(exc)) from exc
    server.run(transport="stdio")


if __name__ == "__main__":
    main()
