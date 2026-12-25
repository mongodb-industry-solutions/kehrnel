"""Strategy operation driver for compiled and hybrid contracts (operation packs).

A scenario names an operation and its payload; the driver dispatches it on the
activation and data store of the run through the runtime, exactly as the
``/op`` API does. The answer body is the operation's result.
"""
from __future__ import annotations

import json
import time
from typing import Any, Dict, Optional

from ...errors import KehrnelError
from .base import DriverAnswer


def _is_rejection(exc: Exception) -> bool:
    if isinstance(exc, ValueError):
        return True
    return type(exc).__name__ == "ValidationError" and type(exc).__module__.startswith("jsonschema")


class StrategyOpDriver:
    id = "strategy_op"

    def __init__(self, runtime, *, env_id: str, slot: str, data_store: str):
        self._runtime = runtime
        self._env_id = env_id
        self._slot = slot
        self._data_store = data_store

    async def __aenter__(self) -> "StrategyOpDriver":
        return self

    async def __aexit__(self, *exc) -> None:
        return None

    async def call(self, request: Dict[str, Any]) -> DriverAnswer:
        op = str(request.get("op") or "").strip()
        if not op:
            return DriverAnswer(status=0, error="scenario request names no operation")
        payload = {
            "domain": self._slot,
            "op": op,
            "payload": request.get("payload") or {},
            "data_store": self._data_store,
        }
        started = time.perf_counter()
        try:
            result = await self._runtime.dispatch(self._env_id, "op", payload)
        except KehrnelError as exc:
            elapsed = (time.perf_counter() - started) * 1000.0
            body = {"error": {"code": exc.code, "message": str(exc), "details": getattr(exc, "details", None) or {}}}
            return DriverAnswer(status=int(getattr(exc, "status", 500) or 500), body=body, elapsed_ms=round(elapsed, 3), bytes=len(json.dumps(body, default=str)))
        except Exception as exc:
            if _is_rejection(exc):
                # The HTTP ``/op`` route answers a strategy's ValueError or a payload
                # schema violation with 400; the driver keeps that contract.
                elapsed = (time.perf_counter() - started) * 1000.0
                body = {"error": {"code": "OP_REJECTED", "message": str(exc)[:500]}}
                return DriverAnswer(status=400, body=body, elapsed_ms=round(elapsed, 3), bytes=len(json.dumps(body, default=str)))
            elapsed = (time.perf_counter() - started) * 1000.0
            return DriverAnswer(status=0, elapsed_ms=round(elapsed, 3), error=f"{type(exc).__name__}: {exc}")
        elapsed = (time.perf_counter() - started) * 1000.0
        text = json.dumps(result, default=str)
        return DriverAnswer(status=200, body=json.loads(text), elapsed_ms=round(elapsed, 3), bytes=len(text.encode("utf-8")))
