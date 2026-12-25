"""Common answer shape for every driver."""
from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, Dict, Optional, Protocol


@dataclass
class DriverAnswer:
    """What the strategy answered, plus the facts measured around the call."""

    status: int
    body: Any = None                     # parsed JSON when the answer was JSON, else text
    headers: Dict[str, str] = field(default_factory=dict)
    elapsed_ms: float = 0.0
    bytes: int = 0
    error: Optional[str] = None          # transport failure: the scenario is blocked, not failed

    def row_count(self) -> Optional[int]:
        body = self.body
        if isinstance(body, dict) and isinstance(body.get("rows"), list):
            return len(body["rows"])
        if isinstance(body, dict) and isinstance(body.get("items"), list):
            # REVISION_HISTORY and FOLDER carry their entries as ``items``.
            return len(body["items"])
        if isinstance(body, list):
            return len(body)
        return None

    def error_code(self) -> Optional[str]:
        body = self.body
        if isinstance(body, dict):
            error = body.get("error")
            if isinstance(error, dict) and error.get("code"):
                return str(error["code"])
            if isinstance(body.get("code"), str):
                return body["code"]
        return None

    def error_message(self) -> Optional[str]:
        body = self.body
        if isinstance(body, dict):
            error = body.get("error")
            if isinstance(error, dict) and error.get("message"):
                return str(error["message"])
            if body.get("detail"):
                return str(body["detail"])
            if body.get("message"):
                return str(body["message"])
        if isinstance(body, str) and body:
            return body[:300]
        return None


class Driver(Protocol):
    id: str

    async def call(self, request: Dict[str, Any]) -> DriverAnswer: ...
