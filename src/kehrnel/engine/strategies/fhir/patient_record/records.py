"""Patient-centric record model for ``fhir.patient_record``.

Every patient gets one record document (split into buckets when it grows past
``patient_record.bucket_size`` resources) holding that patient's complete FHIR graph,
grouped by resource type. Resources that belong to no patient (Organization,
Practitioner, Medication…) stay in their shared resource-type collections and are
returned by ``$everything`` when the patient's resources reference them.

The record documents are maintained from the canonical resource-type collections,
which also serve FHIR search, so a patient read is one indexed lookup while search,
validation, import and generation keep the full Resource Store contract.
"""
from __future__ import annotations

from datetime import UTC, datetime
from typing import Any, Dict, Iterable, List, Optional

from kehrnel.engine.core.errors import KehrnelError
from kehrnel.engine.core.types import StrategyContext
from kehrnel.engine.strategies.fhir.resource_store.scripts import bridge
from kehrnel.engine.strategies.fhir.resource_store.scripts.storage_adapter import MongoFHIRStorageAdapter

DEFAULT_COLLECTION = "patient_records"
DEFAULT_BUCKET_SIZE = 1000
_SERIALIZER = MongoFHIRStorageAdapter(db=None)


def record_settings(ctx: StrategyContext) -> Dict[str, Any]:
    cfg = bridge.resolve_strategy_config(ctx)
    section = cfg.get("patient_record") if isinstance(cfg.get("patient_record"), dict) else {}
    size = section.get("bucket_size", DEFAULT_BUCKET_SIZE)
    try:
        size = max(10, min(int(size), 50000))
    except (TypeError, ValueError):
        size = DEFAULT_BUCKET_SIZE
    return {"collection": str(section.get("collection") or DEFAULT_COLLECTION), "bucket_size": size}


def _database(ctx: StrategyContext):
    uri, database, prefix = bridge.resolve_mongo(ctx)
    return bridge.get_mongo_client(uri)[database], prefix


def _type_collections(db: Any, prefix: str, records_collection: str) -> List[tuple[str, str]]:
    """(resource type, collection name) for every stored FHIR resource-type collection."""
    out = []
    for name in db.list_collection_names():
        if name.startswith("_") or name.startswith("system.") or name == records_collection:
            continue
        resource_type = name[len(prefix):] if prefix and name.startswith(prefix) else name
        if resource_type[:1].isupper():
            out.append((resource_type, name))
    return sorted(out)


def _patient_ids_of(doc: Dict[str, Any]) -> List[str]:
    ids = (doc.get("_compartments") or {}).get("Patient") or []
    return [str(item) for item in ids if item]


def _references(node: Any) -> Iterable[str]:
    if isinstance(node, dict):
        for key, value in node.items():
            if key == "reference" and isinstance(value, str):
                yield value
            else:
                yield from _references(value)
    elif isinstance(node, list):
        for item in node:
            yield from _references(item)


def _write_patient(db: Any, settings: Dict[str, Any], patient_id: str, by_type: Dict[str, List[Dict[str, Any]]]) -> int:
    coll = db[settings["collection"]]
    coll.delete_many({"patient_id": patient_id})
    flat = [(rt, res) for rt in sorted(by_type) for res in by_type[rt]]
    if not flat:
        return 0
    size = settings["bucket_size"]
    now = datetime.now(UTC).isoformat()
    docs = []
    for bucket, start in enumerate(range(0, len(flat), size)):
        chunk = flat[start:start + size]
        grouped: Dict[str, List[Dict[str, Any]]] = {}
        for rt, res in chunk:
            grouped.setdefault(rt, []).append(res)
        docs.append({
            "_id": f"{patient_id}:{bucket}",
            "patient_id": patient_id,
            "bucket": bucket,
            "resources": grouped,
            "counts": {rt: len(items) for rt, items in grouped.items()},
            "resource_total": len(chunk),
            "updated_at": now,
        })
    coll.insert_many(docs)
    return len(docs)


def ensure_record_indexes(db: Any, settings: Dict[str, Any]) -> None:
    coll = db[settings["collection"]]
    coll.create_index([("patient_id", 1), ("bucket", 1)], name="patient_bucket")


def rebuild_records(ctx: StrategyContext, patient_ids: Optional[List[str]] = None) -> Dict[str, Any]:
    """Rebuild record documents for the given patients (all patients when ``None``)."""
    settings = record_settings(ctx)
    db, prefix = _database(ctx)
    ensure_record_indexes(db, settings)
    wanted = {str(pid) for pid in patient_ids} if patient_ids else None
    graphs: Dict[str, Dict[str, List[Dict[str, Any]]]] = {}
    for resource_type, name in _type_collections(db, prefix, settings["collection"]):
        query = {"$or": [{"_compartments.Patient": {"$in": sorted(wanted)}}, {"id": {"$in": sorted(wanted)}}]} if wanted else {"$or": [{"_compartments.Patient.0": {"$exists": True}}, {"resourceType": "Patient"}]}
        for doc in db[name].find(query):
            canonical = _SERIALIZER.serialize(doc)
            # A Patient resource belongs only to its own record (a linked Patient lists
            # the other patient in its compartment but is not owned by it).
            owners = [str(doc.get("id"))] if resource_type == "Patient" else _patient_ids_of(doc)
            for pid in owners:
                if wanted is None or pid in wanted:
                    graphs.setdefault(pid, {}).setdefault(resource_type, []).append(canonical)
    if wanted is None:
        db[settings["collection"]].delete_many({})
    buckets = 0
    for pid in sorted(graphs):
        buckets += _write_patient(db, settings, pid, graphs[pid])
    for pid in (wanted or set()) - set(graphs):
        db[settings["collection"]].delete_many({"patient_id": pid})
    return {"ok": True, "patients": len(graphs), "buckets": buckets, "collection": settings["collection"], "bucket_size": settings["bucket_size"], "scope": "all" if wanted is None else "patients"}


def get_record(ctx: StrategyContext, patient_id: str) -> Dict[str, Any]:
    if not patient_id:
        raise KehrnelError(code="INVALID_INPUT", status=400, message="patient_id is required")
    settings = record_settings(ctx)
    db, _prefix = _database(ctx)
    buckets = list(db[settings["collection"]].find({"patient_id": str(patient_id)}).sort("bucket", 1))
    if not buckets:
        raise KehrnelError(code="NOT_FOUND", status=404, message=f"No patient record for Patient/{patient_id}")
    merged: Dict[str, List[Dict[str, Any]]] = {}
    for bucket in buckets:
        for rt, items in (bucket.get("resources") or {}).items():
            merged.setdefault(rt, []).extend(items)
    return {"patient_id": str(patient_id), "buckets": len(buckets), "resources": merged,
            "counts": {rt: len(items) for rt, items in merged.items()}, "updated_at": buckets[-1].get("updated_at")}


def everything(ctx: StrategyContext, patient_id: str, include_shared: bool = True) -> Dict[str, Any]:
    """FHIR Patient/$everything: the patient's record plus referenced shared resources."""
    record = get_record(ctx, patient_id)
    resources = [res for items in record["resources"].values() for res in items]
    seen = {f"{res.get('resourceType')}/{res.get('id')}" for res in resources}
    if include_shared:
        db, prefix = _database(ctx)
        wanted: Dict[str, set] = {}
        for res in resources:
            for ref in _references(res):
                parts = ref.split("/")
                if len(parts) >= 2 and parts[-2][:1].isupper() and f"{parts[-2]}/{parts[-1]}" not in seen:
                    wanted.setdefault(parts[-2], set()).add(parts[-1])
        for rt, ids in wanted.items():
            # Only shared resources (in no patient compartment) are added: resources of
            # other patients referenced from this record are never returned.
            query = {"id": {"$in": sorted(ids)}, "_compartments.Patient.0": {"$exists": False}}
            if rt == "Patient":
                continue
            for doc in db[bridge.collection_name(prefix, rt)].find(query):
                canonical = _SERIALIZER.serialize(doc)
                key = f"{rt}/{canonical.get('id')}"
                if key not in seen:
                    seen.add(key)
                    resources.append(canonical)
    patient_first = sorted(resources, key=lambda r: (r.get("resourceType") != "Patient", r.get("resourceType") or "", r.get("id") or ""))
    return {
        "resourceType": "Bundle",
        "type": "searchset",
        "total": len(patient_first),
        "entry": [{"fullUrl": f"{r.get('resourceType')}/{r.get('id')}", "resource": r, "search": {"mode": "match" if r.get("resourceType") == "Patient" and r.get("id") == str(patient_id) else "include"}} for r in patient_first],
    }


def record_stats(ctx: StrategyContext) -> Dict[str, Any]:
    settings = record_settings(ctx)
    db, _prefix = _database(ctx)
    coll = db[settings["collection"]]
    pipeline = [{"$group": {"_id": None, "buckets": {"$sum": 1}, "patients": {"$addToSet": "$patient_id"}, "resources": {"$sum": "$resource_total"}, "largest": {"$max": "$resource_total"}}}]
    row = next(iter(coll.aggregate(pipeline)), None) or {}
    patients = len(row.get("patients") or [])
    return {"collection": settings["collection"], "bucket_size": settings["bucket_size"], "patients": patients,
            "buckets": row.get("buckets", 0), "resources": row.get("resources", 0), "largest_bucket": row.get("largest", 0),
            "average_resources_per_patient": round((row.get("resources", 0) / patients), 1) if patients else 0}
