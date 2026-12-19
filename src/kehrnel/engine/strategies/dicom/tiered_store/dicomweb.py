"""Read access for the DICOMweb domain API over the tiered store collections.

The domain router (``api/domains/dicom``) parses DICOMweb requests and builds
DICOM JSON. These operations only answer in this strategy's terms: keyed
records from the study/series/instance catalogs, retained headers, and binary
references. Every read is tenant- and center-scoped.
"""
from __future__ import annotations

import hashlib

from bson import BSON

from kehrnel.engine.domains.dicom import matching

from .common import artifacts, config, fail, storage
from .headers import original
from .model import description
from .query import scoped

LEVELS = ("studies", "series", "instances")
MAX_PAGE = 100
MAX_OFFSET = 10_000


def _pattern(value: str) -> dict:
    """DICOM wildcard matching (``*``, ``?``) on the normalized description field.

    A trailing-``*`` pattern becomes an anchored prefix, which the description indexes serve.
    """
    return {"$regex": matching.wildcard_regex(description(value)).removesuffix(".*$")}


def _uids(value):
    """One UID, or a UID list (PS3.4 C.2.2.2.2 list of UID matching)."""
    return {"$in": value} if isinstance(value, list) else value


def _day_range(criteria: dict) -> dict | None:
    start, end = criteria.get("dateFrom"), criteria.get("dateTo")
    if not start and not end:
        return None
    bounds = {}
    if start:
        bounds["$gte"] = start
    if end:
        bounds["$lte"] = end
    return bounds


async def _page(ctx, collection, match, sort, limit, offset):
    rows = await storage(ctx).aggregate(collection, [
        {"$match": match}, {"$sort": sort}, {"$skip": offset}, {"$limit": limit + 1},
    ], allow_disk_use=False)
    return rows[:limit], len(rows) > limit


async def search(ctx, payload):
    cfg = config(ctx)
    level, criteria = payload["level"], payload.get("criteria") or {}
    limit, offset = payload.get("limit", 25), payload.get("offset", 0)
    if level not in LEVELS or not 1 <= limit <= MAX_PAGE or not 0 <= offset <= MAX_OFFSET:
        fail("DICOMWEB_QUERY_INVALID", "Use a level of studies, series or instances, limit 1..100 and offset 0..10000.")
    match = scoped(ctx, cfg)
    days = _day_range(criteria)
    if days:
        match["_kehrnel.day"] = days
    if criteria.get("patientId"):
        match["_kehrnel.patientId"] = criteria["patientId"]

    if level == "studies":
        if criteria.get("studyUid"):
            match["_id"] = _uids(criteria["studyUid"])
        if criteria.get("modality"):
            match["_kehrnel.seriesFacets.modality"] = criteria["modality"]
        if criteria.get("studyDescription"):
            match["_kehrnel.description"] = _pattern(criteria["studyDescription"])
        docs, more = await _page(ctx, cfg["collections"]["studies"], match, {"_kehrnel.day": 1, "_id": 1}, limit, offset)
        records = []
        for doc in docs:
            meta, series = doc["_kehrnel"], [s for s in doc.get("se", []) if isinstance(s, dict)]
            counts = [s.get("ni") for s in series if isinstance(s.get("ni"), int)]
            records.append({
                "studyUid": doc["_id"], "patientId": meta.get("patientId"), "studyDate": matching.da(meta.get("studyDate")),
                "studyDescription": doc.get("de"), "modalities": meta.get("modalities", []),
                "seriesCount": meta.get("seriesCount", len(series)),
                "instanceCount": sum(counts) if len(counts) == len(series) else None,
            })
        return {"ok": True, "level": level, "records": records, "more": more}

    if criteria.get("studyUid"):
        match["_kehrnel.studyUid"] = _uids(criteria["studyUid"])
    if criteria.get("modality"):
        match["_kehrnel.modality"] = criteria["modality"]

    if level == "series":
        if criteria.get("seriesUid"):
            match["_id"] = _uids(criteria["seriesUid"])
        if criteria.get("seriesDescription"):
            match["_kehrnel.description"] = _pattern(criteria["seriesDescription"])
        docs, more = await _page(ctx, cfg["collections"]["series"], match, {"_kehrnel.day": 1, "_id": 1}, limit, offset)
        records = [{
            "studyUid": doc["_kehrnel"]["studyUid"], "seriesUid": doc["_id"],
            "patientId": doc["_kehrnel"].get("patientId"), "studyDate": matching.da(doc["_kehrnel"].get("studyDate")),
            "modality": doc["_kehrnel"].get("modality"), "seriesDescription": (doc.get("source") or {}).get("de"),
            "seriesNumber": (doc.get("source") or {}).get("sn"),
            "instanceCount": doc["_kehrnel"].get("sourceReportedCount"),
        } for doc in docs]
        return {"ok": True, "level": level, "records": records, "more": more}

    if criteria.get("seriesUid"):
        match["_kehrnel.seriesUid"] = _uids(criteria["seriesUid"])
    if criteria.get("sopUid"):
        match["_id"] = _uids(criteria["sopUid"])
    if criteria.get("sopClassUid"):
        match["_kehrnel.sopClassUid"] = _uids(criteria["sopClassUid"])
    if criteria.get("instanceNumber") is not None:
        match["_kehrnel.instanceNumber"] = criteria["instanceNumber"]
    sort = {"_kehrnel.seriesUid": 1, "_kehrnel.orderMissing": 1, "_kehrnel.instanceNumber": 1, "_id": 1}
    docs, more = await _page(ctx, cfg["collections"]["instances"], match, sort, limit, offset)
    records = []
    cache = {}
    for doc in docs:
        meta = doc["_kehrnel"]
        record = {
            "studyUid": meta.get("studyUid"), "seriesUid": meta.get("seriesUid"), "sopUid": doc["_id"],
            "sopClassUid": meta.get("sopClassUid"), "instanceNumber": meta.get("instanceNumber"),
            "modality": meta.get("modality"), "patientId": meta.get("patientId"),
            "studyDate": matching.da(meta.get("studyDate")),
        }
        if payload.get("includeHeaders"):
            record["header"] = (await original(ctx, cfg, doc, cache)).get("header", {})
        records.append(record)
    return {"ok": True, "level": level, "records": records, "more": more}


async def _instances(ctx, cfg, payload, limit):
    match = {**scoped(ctx, cfg), "_kehrnel.studyUid": payload["studyUid"]}
    if payload.get("seriesUid"):
        match["_kehrnel.seriesUid"] = payload["seriesUid"]
    if payload.get("sopUid"):
        match["_id"] = payload["sopUid"]
    sort = {"_kehrnel.seriesUid": 1, "_kehrnel.orderMissing": 1, "_kehrnel.instanceNumber": 1, "_id": 1}
    rows = await storage(ctx).aggregate(cfg["collections"]["instances"], [
        {"$match": match}, {"$sort": sort}, {"$limit": limit + 1}], allow_disk_use=False)
    if not rows:
        fail("DICOMWEB_NOT_FOUND", "The study, series or instance is not in the authorized catalog.", 404)
    if len(rows) > limit:
        fail("DICOMWEB_SCOPE_TOO_LARGE", f"The selection exceeds {limit} instances; select a series or instance.", 413)
    return rows


async def metadata(ctx, payload):
    """Retained DICOM JSON headers for a study, series or instance (WADO-RS metadata)."""
    cfg = config(ctx)
    rows = await _instances(ctx, cfg, payload, payload.get("limit", MAX_PAGE))
    cache, headers, size = {}, [], 0
    for row in rows:
        header = (await original(ctx, cfg, row, cache)).get("header", {})
        size += len(BSON.encode(header))
        if size > cfg["headers"]["max_response_bytes"]:
            fail("DICOMWEB_RESPONSE_TOO_LARGE", "The selected headers exceed the response budget; narrow the scope.", 413)
        headers.append(header)
    return {"ok": True, "headers": headers}


async def binaries(ctx, payload):
    """Original DICOM objects for a selection, read through the artifact adapter.

    The tiered store keeps binaries outside MongoDB. Instances only have one when
    ingestion recorded ``_kehrnel.binaryRef`` (key, sha256, bytes, transferSyntaxUid).
    """
    cfg = config(ctx)
    rows = await _instances(ctx, cfg, payload, payload.get("limit", MAX_PAGE))
    missing = [row["_id"] for row in rows if not (row["_kehrnel"].get("binaryRef") or {}).get("key")]
    if missing:
        fail("DICOMWEB_BINARY_NOT_RETAINED",
             "This catalog holds metadata only for the selected instances; no original DICOM object is retained.", 404)
    budget, size, objects = cfg["headers"]["max_response_bytes"] * 4, 0, []
    for row in rows:
        ref = row["_kehrnel"]["binaryRef"]
        size += int(ref.get("bytes") or 0)
        if size > budget:
            fail("DICOMWEB_RESPONSE_TOO_LARGE", "The selected objects exceed the response budget; narrow the scope.", 413)
        try:
            content = await artifacts(ctx).get(ref["key"])
        except FileNotFoundError:
            fail("DICOMWEB_BINARY_MISSING", "A retained DICOM object is unavailable at its locator.", 503)
        if ref.get("sha256") and hashlib.sha256(content).hexdigest() != ref["sha256"]:
            fail("DICOMWEB_BINARY_INTEGRITY_FAILED", "A retained DICOM object failed checksum verification.", 502)
        objects.append({"sopUid": row["_id"], "transferSyntaxUid": ref.get("transferSyntaxUid"), "content": content})
    return {"ok": True, "objects": objects}


async def dispatch(ctx, op, payload):
    handlers = {"dicomweb_search": search, "dicomweb_metadata": metadata, "dicomweb_binaries": binaries}
    return await handlers[op](ctx, payload)
