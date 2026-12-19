"""Strategy-scoped API for dicom.tiered_store, mirroring openEHR RPS dual.

DICOM-standard access (DICOMweb) lives under ``/api/domains/dicom``. These routes
expose this strategy's own MongoDB design: ingestion, its query contract, rule
profiles and metadata summaries, and synthetic data. Each route dispatches the
manifest operation of the same name, which validates its published input schema.
"""
from __future__ import annotations

import json
import os
from functools import lru_cache
from pathlib import Path
from typing import Any

from fastapi import APIRouter, Body, HTTPException, Request

from kehrnel.api.bridge.app.core.database import (
    _default_env_id,
    _extract_env_id,
    _get_activation,
    _is_env_access_allowed,
)
from kehrnel.api.core.admin.routes import _error_response, _json_safe
from kehrnel.engine.core.errors import KehrnelError
from kehrnel.engine.strategies.dicom import tiered_store

STRATEGY_ID = "dicom.tiered_store"
DOMAIN = "dicom"

router = APIRouter(prefix="/api/strategies/dicom/tiered_store")
ingest_router = APIRouter(prefix="/ingest", tags=["DICOM ingest"])
query_router = APIRouter(prefix="/query", tags=["DICOM query"])
rules_router = APIRouter(prefix="/rules", tags=["DICOM rules"])
metadata_router = APIRouter(prefix="/metadata", tags=["DICOM metadata summaries"])
synthetic_router = APIRouter(prefix="/synthetic", tags=["DICOM synthetic"])


def _auth_enabled() -> bool:
    # Secure by default, like the rest of the API; opt out explicitly.
    return os.getenv("KEHRNEL_AUTH_ENABLED", "true").lower() in ("1", "true", "yes")


async def run(request: Request, op: str, payload: dict[str, Any] | None = None):
    try:
        env_id = _extract_env_id(request) or _default_env_id()
        if not env_id:
            raise HTTPException(status_code=400, detail="Missing active environment. Provide x-active-env (or env_id).")
        if _auth_enabled() and not _is_env_access_allowed(request, env_id):
            raise HTTPException(status_code=403, detail=f"Access to env_id={env_id} is not permitted for this API key.")
        runtime, activation = _get_activation(request, env_id, DOMAIN)
        if (getattr(activation, "strategy_id", "") or "") != STRATEGY_ID:
            raise HTTPException(status_code=409, detail=f"The active DICOM activation is not {STRATEGY_ID}.")
        return _json_safe(await runtime.dispatch(env_id, "op", {"domain": DOMAIN, "op": op, "payload": payload or {}}))
    except HTTPException:
        raise
    except KehrnelError as exc:
        return _error_response(exc)


@router.get("/capabilities", tags=["DICOM strategy"], name="dicom_capabilities")
async def capabilities(request: Request):
    return await run(request, "dicom_capabilities")


# Body operations -------------------------------------------------------------
#
# Each POST route dispatches one manifest operation. Its OpenAPI request body is
# that operation's published input_schema, so the generated API description and
# the runtime validation come from the same source.

@lru_cache(maxsize=1)
def _manifest_ops() -> dict[str, dict]:
    manifest = json.loads((Path(tiered_store.__file__).parent / "manifest.json").read_text(encoding="utf-8"))
    return {op["name"]: op for op in manifest["ops"]}


def _body_route(target: APIRouter, path: str, op: str, *, required: bool = True) -> None:
    spec = _manifest_ops()[op]
    schema = spec.get("input_schema") or {"type": "object"}

    async def endpoint(request: Request, payload: dict = Body(... if required else None)):
        return await run(request, op, payload or {})

    endpoint.__name__ = op
    target.add_api_route(
        path, endpoint, methods=["POST"], name=op, summary=spec.get("summary") or op,
        description=spec.get("description") or spec.get("summary"),
        openapi_extra={"requestBody": {"required": required,
                                        "content": {"application/json": {"schema": schema}}}})


BODY_ROUTES = (
    (ingest_router, "", "dicom_ingest"),
    (ingest_router, "/receive", "dicom_rule_receive"),
    (ingest_router, "/process", "dicom_rule_process"),
    (ingest_router, "/projections/rebuild", "dicom_rebuild_projections"),
    (ingest_router, "/series-summary/refresh", "dicom_refresh_series_summary"),
    (query_router, "", "dicom_query"),
    (query_router, "/headers", "dicom_get_headers"),
    (rules_router, "/preview", "dicom_rule_preview"),
    (rules_router, "/compile", "dicom_rule_compile_query"),
    (rules_router, "/query", "dicom_rule_query"),
    (rules_router, "/indexes", "dicom_rule_apply_indexes"),
    (rules_router, "/backfill-plan", "dicom_rule_plan_backfill"),
    (metadata_router, "/preview", "dicom_metadata_preview"),
    (metadata_router, "/source", "dicom_metadata_source"),
    (metadata_router, "/publish", "dicom_metadata_publish"),
    (metadata_router, "/search-plan", "dicom_metadata_search_plan"),
    (metadata_router, "/apply-search", "dicom_metadata_apply_search"),
    (metadata_router, "/query", "dicom_metadata_query"),
    (metadata_router, "/rebuild-series", "dicom_metadata_rebuild_series"),
    (synthetic_router, "/samples/import", "dicom_sample_import"),
)
OPTIONAL_BODY_ROUTES = ((synthetic_router, "", "dicom_generate_synthetic"),)

for _target, _path, _op in BODY_ROUTES:
    _body_route(_target, _path, _op)
for _target, _path, _op in OPTIONAL_BODY_ROUTES:
    _body_route(_target, _path, _op, required=False)


# Read operations ---------------------------------------------------------------

@query_router.get("/catalog", name="dicom_query_catalog")
async def query_catalog(request: Request):
    return await run(request, "dicom_query_catalog")


@query_router.get("/headers/{sop_uid}", name="dicom_get_header")
async def header(request: Request, sop_uid: str):
    return await run(request, "dicom_get_header", {"sopUid": sop_uid})


@rules_router.get("/catalog", name="dicom_rule_catalog")
async def rule_catalog(request: Request):
    return await run(request, "dicom_rule_catalog")


@metadata_router.get("/catalog", name="dicom_metadata_catalog")
async def metadata_catalog(request: Request):
    return await run(request, "dicom_metadata_catalog")


@metadata_router.get("/rules", name="dicom_metadata_rules")
async def metadata_rules(request: Request, centerId: str | None = None, ruleId: str | None = None):
    payload = {key: value for key, value in {"centerId": centerId, "ruleId": ruleId}.items() if value}
    return await run(request, "dicom_metadata_rules", payload)


# Synthetic -------------------------------------------------------------------

@synthetic_router.get("/samples", name="dicom_sample_catalog")
async def sample_catalog(request: Request):
    return await run(request, "dicom_sample_catalog")


for child in (ingest_router, query_router, rules_router, metadata_router, synthetic_router):
    router.include_router(child)
