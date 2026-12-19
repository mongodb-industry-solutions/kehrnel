"""DICOMweb routes (QIDO-RS, WADO-RS; STOW-RS disabled) for the active DICOM activation.

The base URL for DICOMweb clients is ``/api/domains/dicom/dicomweb`` (also under
``/v1``). The environment comes from ``x-active-env`` or ``env_id``.
"""
from __future__ import annotations

import json
import os
import re
import uuid
from urllib.parse import parse_qs

from fastapi import APIRouter, HTTPException, Request
from fastapi.responses import JSONResponse, Response

from kehrnel.api.bridge.app.core.database import (
    _default_env_id,
    _extract_env_id,
    _get_activation,
    _is_env_access_allowed,
)
from kehrnel.engine.core.errors import KehrnelError

from . import contract, frames, qido
from .qido import DicomWebError

router = APIRouter(prefix=contract.BASE, tags=["DICOMweb"])

DICOM_DOMAIN = "dicom"
DICOM_JSON = contract.DICOM_JSON


def _auth_enabled() -> bool:
    # Secure by default, like the rest of the API; opt out explicitly.
    return os.getenv("KEHRNEL_AUTH_ENABLED", "true").lower() in ("1", "true", "yes")


def _error(status: int, message: str) -> JSONResponse:
    return JSONResponse(status_code=status, content={"error": message})


def _accepts(request: Request, media: str) -> bool:
    accept = request.headers.get("accept") or "*/*"
    for item in accept.split(","):
        kind = item.split(";", 1)[0].strip().lower()
        quality = re.search(r";\s*q\s*=\s*([0-9.]+)", item, re.I)
        if quality and float(quality.group(1)) == 0:
            continue
        if kind in ("*/*", media, "application/*" if media.startswith("application/") else ""):
            return True
        if kind == "multipart/related":
            declared = re.search(r';\s*type\s*=\s*(?:"([^"]+)"|([^; ]+))', item, re.I)
            if declared is None or (declared.group(1) or declared.group(2)).lower() == media:
                return True
    return False


def _require(request: Request, media: str) -> None:
    if not _accepts(request, media):
        raise DicomWebError(406, f"This resource is available as {media}.")


async def _dispatch(request: Request, op: str, payload: dict) -> dict:
    env_id = _extract_env_id(request) or _default_env_id()
    if not env_id:
        raise HTTPException(status_code=400, detail="Missing active environment. Provide x-active-env (or env_id).")
    if _auth_enabled() and not _is_env_access_allowed(request, env_id):
        raise HTTPException(status_code=403, detail=f"Access to env_id={env_id} is not permitted for this API key.")
    runtime, _ = _get_activation(request, env_id, DICOM_DOMAIN)
    return await runtime.dispatch(env_id, "op", {"domain": DICOM_DOMAIN, "op": op, "payload": payload})


def _dicom_json(data) -> Response:
    body = json.dumps(data, ensure_ascii=False, default=str).encode()
    if len(body) > contract.LIMITS["responseBytes"]:
        raise DicomWebError(413, "The response exceeds the 16 MiB budget; narrow the scope.")
    return Response(content=body, media_type=DICOM_JSON)


def _multipart(parts: list[bytes], media: str) -> Response:
    boundary = "kehrnel-" + uuid.uuid4().hex
    body = b"".join(
        b"--" + boundary.encode() + b"\r\nContent-Type: " + media.encode() + b"\r\n\r\n" + part + b"\r\n"
        for part in parts
    ) + b"--" + boundary.encode() + b"--\r\n"
    if len(body) > contract.LIMITS["responseBytes"]:
        raise DicomWebError(413, "The multipart response exceeds the 16 MiB budget; narrow the scope.")
    return Response(content=body, media_type=f'multipart/related; type="{media}"; boundary="{boundary}"')


async def _handle(call):
    try:
        return await call()
    except DicomWebError as exc:
        return _error(exc.status, str(exc))
    except KehrnelError as exc:
        return _error(int(getattr(exc, "status", 500) or 500), getattr(exc, "message", None) or str(exc))
    except HTTPException:
        raise


def _query(request: Request) -> dict[str, list[str]]:
    query = parse_qs(request.url.query, keep_blank_values=False)
    query.pop("env_id", None)  # environment selector, not a QIDO attribute
    return query


async def _search(request: Request, level: str, path: dict) -> Response:
    _require(request, DICOM_JSON)
    parsed = qido.parse(level, _query(request), path)
    result = await _dispatch(request, "dicomweb_search", parsed["payload"])
    rows = [qido.dataset(level, record, parsed["includeAll"], parsed["includeTags"]) for record in result["records"]]
    response = _dicom_json(rows)
    if result.get("more"):
        response.headers["Warning"] = '299 kehrnel "There are additional results that can be requested"'
    return response


def _selection(path: dict) -> dict:
    selection = {}
    for key, name in (("study", "studyUid"), ("series", "seriesUid"), ("instance", "sopUid")):
        if path.get(key):
            selection[name] = qido._uid(name, path[key])
    return selection


async def _metadata(request: Request, path: dict) -> Response:
    _require(request, DICOM_JSON)
    if _query(request):
        raise DicomWebError(400, "WADO-RS metadata takes no query parameters.")
    result = await _dispatch(request, "dicomweb_metadata",
                             {**_selection(path), "limit": contract.LIMITS["metadataInstances"]})
    return _dicom_json(result["headers"])


async def _objects(request: Request, path: dict) -> Response:
    _require(request, "application/dicom")
    result = await _dispatch(request, "dicomweb_binaries",
                             {**_selection(path), "limit": contract.LIMITS["binaryInstances"]})
    return _multipart([item["content"] for item in result["objects"]], "application/dicom")


# Service description ---------------------------------------------------------

@router.get("/capabilities")
async def capabilities(request: Request):
    return JSONResponse(contract.capabilities("dicom.tiered_store"))


@router.get("/openapi.json")
async def openapi_document(request: Request):
    return JSONResponse(contract.openapi())


# QIDO-RS ---------------------------------------------------------------------

@router.get("/studies")
async def search_studies(request: Request):
    return await _handle(lambda: _search(request, "studies", {}))


@router.get("/series")
async def search_series(request: Request):
    return await _handle(lambda: _search(request, "series", {}))


@router.get("/instances")
async def search_instances(request: Request):
    return await _handle(lambda: _search(request, "instances", {}))


@router.get("/studies/{study}/series")
async def search_study_series(request: Request, study: str):
    return await _handle(lambda: _search(request, "series", {"study": study}))


@router.get("/studies/{study}/instances")
async def search_study_instances(request: Request, study: str):
    return await _handle(lambda: _search(request, "instances", {"study": study}))


@router.get("/studies/{study}/series/{series}/instances")
async def search_series_instances(request: Request, study: str, series: str):
    return await _handle(lambda: _search(request, "instances", {"study": study, "series": series}))


# WADO-RS metadata ------------------------------------------------------------

@router.get("/studies/{study}/metadata")
async def study_metadata(request: Request, study: str):
    return await _handle(lambda: _metadata(request, {"study": study}))


@router.get("/studies/{study}/series/{series}/metadata")
async def series_metadata(request: Request, study: str, series: str):
    return await _handle(lambda: _metadata(request, {"study": study, "series": series}))


@router.get("/studies/{study}/series/{series}/instances/{instance}/metadata")
async def instance_metadata(request: Request, study: str, series: str, instance: str):
    return await _handle(lambda: _metadata(request, {"study": study, "series": series, "instance": instance}))


# WADO-RS objects and frames --------------------------------------------------

@router.get("/studies/{study}")
async def study_objects(request: Request, study: str):
    return await _handle(lambda: _objects(request, {"study": study}))


@router.get("/studies/{study}/series/{series}")
async def series_objects(request: Request, study: str, series: str):
    return await _handle(lambda: _objects(request, {"study": study, "series": series}))


@router.get("/studies/{study}/series/{series}/instances/{instance}")
async def instance_object(request: Request, study: str, series: str, instance: str):
    return await _handle(lambda: _objects(request, {"study": study, "series": series, "instance": instance}))


@router.get("/studies/{study}/series/{series}/instances/{instance}/frames/{frame_list}")
async def instance_frames(request: Request, study: str, series: str, instance: str, frame_list: str):
    async def call():
        _require(request, "application/octet-stream")
        numbers = frames.requested(frame_list, contract.LIMITS["frameCount"])
        result = await _dispatch(request, "dicomweb_binaries",
                                 {**_selection({"study": study, "series": series, "instance": instance}), "limit": 1})
        parts = frames.extract(result["objects"][0]["content"], numbers, contract.LIMITS["responseBytes"])
        return _multipart(parts, "application/octet-stream")
    return await _handle(call)


# STOW-RS ---------------------------------------------------------------------

@router.post("/studies")
@router.post("/studies/{study}")
async def store_instances(request: Request, study: str | None = None):
    return JSONResponse(status_code=405, headers={"Allow": "GET"},
                        content={"error": contract.DISABLED[0]["reason"]})
