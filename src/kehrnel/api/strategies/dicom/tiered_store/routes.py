"""Strategy-scoped API for dicom.tiered_store, mirroring openEHR RPS dual.

DICOM-standard access (DICOMweb) lives under ``/api/domains/dicom``. These routes
expose this strategy's own MongoDB design: ingestion, its query contract, rule
profiles and metadata summaries, and synthetic data. Each route dispatches the
manifest operation of the same name, which validates its published input schema.
"""
from __future__ import annotations

import os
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


@router.get("/capabilities", tags=["DICOM strategy"])
async def capabilities(request: Request):
    return await run(request, "dicom_capabilities")


# Ingest ----------------------------------------------------------------------

@ingest_router.post("")
async def ingest(request: Request, payload: dict = Body(...)):
    """Import customer-shaped studies (with embedded se[]) and/or instance headers."""
    return await run(request, "dicom_ingest", payload)


@ingest_router.post("/receive")
async def receive(request: Request, payload: dict = Body(...)):
    """Durable bounded reception batch for a rule profile."""
    return await run(request, "dicom_rule_receive", payload)


@ingest_router.post("/process")
async def process(request: Request, payload: dict = Body(...)):
    return await run(request, "dicom_rule_process", payload)


@ingest_router.post("/projections/rebuild")
async def rebuild_projections(request: Request, payload: dict = Body(...)):
    return await run(request, "dicom_rebuild_projections", payload)


@ingest_router.post("/series-summary/refresh")
async def refresh_series_summary(request: Request, payload: dict = Body(...)):
    return await run(request, "dicom_refresh_series_summary", payload)


# Query -----------------------------------------------------------------------

@query_router.post("")
async def query(request: Request, payload: dict = Body(...)):
    """Native dicom-query/v1 over studies, series, instances or research projections."""
    return await run(request, "dicom_query", payload)


@query_router.get("/catalog")
async def query_catalog(request: Request):
    return await run(request, "dicom_query_catalog")


@query_router.get("/headers/{sop_uid}")
async def header(request: Request, sop_uid: str):
    return await run(request, "dicom_get_header", {"sopUid": sop_uid})


@query_router.post("/headers")
async def headers(request: Request, payload: dict = Body(...)):
    return await run(request, "dicom_get_headers", payload)


# Rule profiles ---------------------------------------------------------------

@rules_router.get("/catalog")
async def rule_catalog(request: Request):
    return await run(request, "dicom_rule_catalog")


@rules_router.post("/preview")
async def rule_preview(request: Request, payload: dict = Body(...)):
    return await run(request, "dicom_rule_preview", payload)


@rules_router.post("/compile")
async def rule_compile(request: Request, payload: dict = Body(...)):
    return await run(request, "dicom_rule_compile_query", payload)


@rules_router.post("/query")
async def rule_query(request: Request, payload: dict = Body(...)):
    return await run(request, "dicom_rule_query", payload)


@rules_router.post("/indexes")
async def rule_indexes(request: Request, payload: dict = Body(...)):
    return await run(request, "dicom_rule_apply_indexes", payload)


@rules_router.post("/backfill-plan")
async def rule_backfill_plan(request: Request, payload: dict = Body(...)):
    return await run(request, "dicom_rule_plan_backfill", payload)


# Metadata summaries ----------------------------------------------------------

@metadata_router.get("/catalog")
async def metadata_catalog(request: Request):
    return await run(request, "dicom_metadata_catalog")


@metadata_router.get("/rules")
async def metadata_rules(request: Request, centerId: str | None = None, ruleId: str | None = None):
    payload = {key: value for key, value in {"centerId": centerId, "ruleId": ruleId}.items() if value}
    return await run(request, "dicom_metadata_rules", payload)


@metadata_router.post("/{action}")
async def metadata_action(request: Request, action: str, payload: dict = Body(default_factory=dict)):
    ops = {"preview": "dicom_metadata_preview", "source": "dicom_metadata_source",
           "publish": "dicom_metadata_publish", "search-plan": "dicom_metadata_search_plan",
           "apply-search": "dicom_metadata_apply_search", "query": "dicom_metadata_query",
           "rebuild-series": "dicom_metadata_rebuild_series"}
    if action not in ops:
        raise HTTPException(status_code=404, detail="Unknown metadata action. Use one of: " + ", ".join(ops) + ".")
    return await run(request, ops[action], payload)


# Synthetic -------------------------------------------------------------------

@synthetic_router.post("")
async def generate(request: Request, payload: dict = Body(default_factory=dict)):
    """Per-modality synthetic studies and headers (no pixels). Set persist=true to ingest them."""
    return await run(request, "dicom_generate_synthetic", payload)


@synthetic_router.get("/samples")
async def sample_catalog(request: Request):
    return await run(request, "dicom_sample_catalog")


@synthetic_router.post("/samples/import")
async def sample_import(request: Request, payload: dict = Body(...)):
    return await run(request, "dicom_sample_import", payload)


for child in (ingest_router, query_router, rules_router, metadata_router, synthetic_router):
    router.include_router(child)
