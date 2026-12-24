"""Native openEHR REST driver: in-process calls on the service's own ASGI app.

The run exercises exactly the HTTP surface a customer uses, with the request
headers that select the environment, the activation slot and the data store.
No URL is built by a suite; scenarios name a method and a path relative to the
openEHR base path.
"""
from __future__ import annotations

import json
import time
from typing import Any, Dict, Optional

import httpx

from .base import DriverAnswer

DEFAULT_BASE_PATH = "/api/domains/openehr"
JSON_TYPES = ("application/json", "application/openehr.wt+json", "application/openehr.wt.flat+json")


class OpenEhrRestDriver:
    id = "openehr_rest"

    def __init__(
        self,
        app,
        *,
        env_id: str,
        slot: str,
        data_store: str,
        api_key: Optional[str] = None,
        base_path: str = DEFAULT_BASE_PATH,
        timeout: float = 120.0,
    ):
        self._app = app
        self._base_path = base_path.rstrip("/")
        self._headers = {
            "x-kehrnel-env": env_id,
            "x-kehrnel-strategy": slot,
            "x-kehrnel-data-store": data_store,
            "accept": "application/json",
        }
        if api_key:
            self._headers["x-api-key"] = api_key
        self._timeout = timeout
        self._client: Optional[httpx.AsyncClient] = None

    async def __aenter__(self) -> "OpenEhrRestDriver":
        self._client = httpx.AsyncClient(
            transport=httpx.ASGITransport(app=self._app), base_url="http://acceptance.local", timeout=self._timeout
        )
        return self

    async def __aexit__(self, *exc) -> None:
        if self._client is not None:
            await self._client.aclose()
            self._client = None

    async def call(self, request: Dict[str, Any]) -> DriverAnswer:
        if self._client is None:
            raise RuntimeError("driver used outside its context")
        method = str(request.get("method") or "GET").upper()
        path = str(request.get("path") or "/")
        if not path.startswith("/"):
            path = "/" + path
        headers = {**self._headers, **{str(k).lower(): str(v) for k, v in (request.get("headers") or {}).items()}}
        content: Optional[bytes] = None
        json_body = None
        if "json" in request and request["json"] is not None:
            json_body = request["json"]
        elif request.get("body_text") is not None:
            content = str(request["body_text"]).encode("utf-8")
            headers.setdefault("content-type", str(request.get("content_type") or "text/plain"))
        started = time.perf_counter()
        try:
            response = await self._client.request(
                method,
                self._base_path + path,
                params=request.get("query") or None,
                headers=headers,
                json=json_body,
                content=content,
            )
        except Exception as exc:  # transport failure, not a conformance failure
            elapsed = (time.perf_counter() - started) * 1000.0
            return DriverAnswer(status=0, body=None, elapsed_ms=round(elapsed, 3), bytes=0, error=f"{type(exc).__name__}: {exc}")
        elapsed = (time.perf_counter() - started) * 1000.0
        raw = response.content or b""
        body: Any = None
        if raw:
            content_type = response.headers.get("content-type", "")
            if any(content_type.startswith(t) for t in JSON_TYPES) or content_type.endswith("+json"):
                try:
                    body = json.loads(raw.decode("utf-8"))
                except ValueError:
                    body = raw.decode("utf-8", errors="replace")
            else:
                body = raw.decode("utf-8", errors="replace")
        return DriverAnswer(
            status=response.status_code,
            body=body,
            headers={k.lower(): v for k, v in response.headers.items()},
            elapsed_ms=round(elapsed, 3),
            bytes=len(raw),
        )
