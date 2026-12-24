"""Strategy acceptance (docs/strategy-acceptance.md): suites, plans, runs, reports, comparison.

Slot-scoped routes live under the activation; comparison is environment-wide
because the two runs may belong to different activations of the same domain.
"""
from __future__ import annotations

from typing import Any, Dict, Optional

from fastapi import APIRouter, Body, Query, Request
from fastapi.responses import JSONResponse

from kehrnel.engine.core.errors import KehrnelError

from .routes import _error_response, _json_safe, _require_admin_access, _require_env_access

router = APIRouter()
TAGS = ["Strategy acceptance"]


def _service(request: Request):
    service = getattr(request.app.state, "acceptance", None)
    if service is None:
        raise KehrnelError(code="ACCEPTANCE_UNAVAILABLE", status=503, message="Strategy acceptance is not initialised on this runtime.")
    return service


def _api_key(request: Request) -> Optional[str]:
    return (request.headers.get("x-api-key") or "").strip() or None


@router.get("/environments/{env_id}/activations/{slot}/acceptance/suites", tags=TAGS)
async def acceptance_suites(env_id: str, slot: str, request: Request):
    try:
        _require_admin_access(request)
        _require_env_access(request, env_id)
        return _json_safe(_service(request).list_suites(env_id, slot))
    except Exception as exc:
        return _error_response(exc)


@router.post("/environments/{env_id}/activations/{slot}/acceptance/plan", tags=TAGS)
async def acceptance_plan(env_id: str, slot: str, request: Request, body: Dict[str, Any] = Body(default_factory=dict)):
    """Plan a run: `{suite_id, data_store, suite_version?, corpus?: {seed}}`."""
    try:
        _require_admin_access(request)
        _require_env_access(request, env_id)
        return _json_safe(await _service(request).plan(env_id, slot, body or {}, api_key=_api_key(request)))
    except Exception as exc:
        return _error_response(exc)


@router.post("/environments/{env_id}/activations/{slot}/acceptance/runs", tags=TAGS, status_code=202)
async def acceptance_start(env_id: str, slot: str, request: Request, body: Dict[str, Any] = Body(default_factory=dict)):
    """Start a planned run: `{plan_id}`. Answers 202 with the queued run."""
    try:
        _require_admin_access(request)
        _require_env_access(request, env_id)
        payload = await _service(request).start(env_id, slot, str((body or {}).get("plan_id") or ""), api_key=_api_key(request))
        return JSONResponse(status_code=202, content=_json_safe(payload))
    except Exception as exc:
        return _error_response(exc)


@router.get("/environments/{env_id}/activations/{slot}/acceptance/runs", tags=TAGS)
async def acceptance_runs(env_id: str, slot: str, request: Request, limit: int = Query(50, ge=1, le=200), suite_id: Optional[str] = Query(None)):
    try:
        _require_admin_access(request)
        _require_env_access(request, env_id)
        return _json_safe(await _service(request).list_runs(env_id, slot, limit=limit, suite_id=suite_id))
    except Exception as exc:
        return _error_response(exc)


@router.get("/environments/{env_id}/activations/{slot}/acceptance/runs/{run_id}", tags=TAGS)
async def acceptance_run(env_id: str, slot: str, run_id: str, request: Request):
    try:
        _require_admin_access(request)
        _require_env_access(request, env_id)
        return _json_safe(await _service(request).get_run(env_id, slot, run_id))
    except Exception as exc:
        return _error_response(exc)


@router.post("/environments/{env_id}/activations/{slot}/acceptance/runs/{run_id}/cancel", tags=TAGS)
async def acceptance_cancel(env_id: str, slot: str, run_id: str, request: Request):
    try:
        _require_admin_access(request)
        _require_env_access(request, env_id)
        return _json_safe(await _service(request).cancel(env_id, slot, run_id))
    except Exception as exc:
        return _error_response(exc)


@router.get("/environments/{env_id}/activations/{slot}/acceptance/runs/{run_id}/report", tags=TAGS)
async def acceptance_report(env_id: str, slot: str, run_id: str, request: Request, format: str = Query("json", pattern="^(json|markdown)$")):
    """The report as a JSON envelope `{format, content, filename}` so clients can download either format."""
    try:
        _require_admin_access(request)
        _require_env_access(request, env_id)
        return _json_safe(await _service(request).report(env_id, slot, run_id, format))
    except Exception as exc:
        return _error_response(exc)


@router.get("/environments/{env_id}/acceptance/compare", tags=TAGS)
async def acceptance_compare(env_id: str, request: Request, runs: str = Query(..., description="Two run ids, comma separated")):
    try:
        _require_admin_access(request)
        _require_env_access(request, env_id)
        return _json_safe(await _service(request).compare(env_id, [part.strip() for part in runs.split(",")]))
    except Exception as exc:
        return _error_response(exc)
