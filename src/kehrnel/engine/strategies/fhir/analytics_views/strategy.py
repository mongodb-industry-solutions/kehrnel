"""``fhir.analytics_views`` — FHIR store with SQL-on-FHIR analytics views.

Canonical FHIR resources are stored, validated, searched and generated exactly as in the
FHIR Resource Store. In addition, ViewDefinitions flatten resources into row collections
(``<view_prefix><view name>``) that serve cohort counts, dashboards and BI-style
aggregation through ``view_query``. Views are refreshed after every write.
"""
from __future__ import annotations

import json
from pathlib import Path
from typing import Any, Dict, List, Optional

from kehrnel.engine.core.errors import KehrnelError
from kehrnel.engine.core.manifest import StrategyManifest
from kehrnel.engine.core.types import ApplyPlan, ApplyResult, StrategyContext
from kehrnel.engine.strategies.fhir.analytics_views import views as engine
from kehrnel.engine.strategies.fhir.resource_store.scripts import bridge
from kehrnel.engine.strategies.fhir.resource_store.scripts.storage_adapter import MongoFHIRStorageAdapter
from kehrnel.engine.strategies.fhir.resource_store.scripts.strategy import FHIRResourceStoreStrategy

SPEC_DIR = Path(__file__).resolve().parent / "specification"
MANIFEST = StrategyManifest(**json.loads((SPEC_DIR / "manifest.json").read_text(encoding="utf-8")))
BUNDLED_VIEWS: List[Dict[str, Any]] = json.loads((SPEC_DIR / "views.json").read_text(encoding="utf-8"))
DEFINITIONS_COLLECTION = "_kehrnel_fhir_view_definitions"
VIEW_OPS = {"view_list", "view_get", "view_upsert", "view_delete", "view_materialize", "view_query"}
WRITE_OPS = {"fhir_import_resources", "fhir_migration_import_chunk", "synthetic_generate_batch", "fhir_map_tabular"}
_SERIALIZER = MongoFHIRStorageAdapter(db=None)


def _settings(ctx: StrategyContext) -> Dict[str, Any]:
    cfg = bridge.resolve_strategy_config(ctx)
    section = cfg.get("analytics") if isinstance(cfg.get("analytics"), dict) else {}
    return {"prefix": str(section.get("view_collection_prefix") or "view_"), "auto": section.get("auto_materialize", True) is not False,
            "bundled": section.get("bundled_views", True) is not False}


def _db(ctx: StrategyContext):
    uri, database, prefix = bridge.resolve_mongo(ctx)
    return bridge.get_mongo_client(uri)[database], prefix


def list_views(ctx: StrategyContext) -> List[Dict[str, Any]]:
    db, _ = _db(ctx)
    stored = {d["name"]: {k: v for k, v in d.items() if k != "_id"} for d in db[DEFINITIONS_COLLECTION].find({})}
    out: Dict[str, Dict[str, Any]] = {}
    if _settings(ctx)["bundled"]:
        for view in BUNDLED_VIEWS:
            out[view["name"]] = {**view, "origin": "bundled"}
    for name, view in stored.items():
        if view.get("deleted"):
            out.pop(name, None)
        elif (view.get("origin") or "custom") == "custom":
            # Stored records of bundled views only carry materialization metadata
            # (rows, materialized_at); the definition comes from views.json.
            out[name] = {**view, "origin": "custom"}
    return [out[k] for k in sorted(out)]


def get_view(ctx: StrategyContext, name: str) -> Dict[str, Any]:
    for view in list_views(ctx):
        if view["name"] == name:
            return view
    raise KehrnelError(code="NOT_FOUND", status=404, message=f"No analytics view {name!r}")


def materialize(ctx: StrategyContext, names: Optional[List[str]] = None, resource_types: Optional[set] = None) -> Dict[str, Any]:
    settings = _settings(ctx)
    db, prefix = _db(ctx)
    report = {}
    for view in list_views(ctx):
        if names and view["name"] not in names:
            continue
        if resource_types is not None and view["resource"] not in resource_types:
            continue
        coll = db[f"{settings['prefix']}{view['name']}"]
        coll.delete_many({})
        rows, batch = 0, []
        for doc in db[bridge.collection_name(prefix, view["resource"])].find({}):
            for row in engine.rows_for(view, _SERIALIZER.serialize(doc)):
                batch.append({**row, "_view": view["name"]})
                if len(batch) >= 1000:
                    coll.insert_many(batch)
                    rows += len(batch)
                    batch = []
        if batch:
            coll.insert_many(batch)
            rows += len(batch)
        for column in ("patient", "code"):
            if any(c.get("name") == column for s in view.get("select") or [] for c in s.get("column") or []):
                coll.create_index([(column, 1)], name=f"{column}_1")
        db[DEFINITIONS_COLLECTION].update_one({"name": view["name"]}, {"$set": {"name": view["name"], "materialized_at": engine.now_iso(), "rows": rows}, "$setOnInsert": {"origin": view.get("origin", "bundled"), "resource": view["resource"], "select": view.get("select"), "where": view.get("where"), "title": view.get("title")}}, upsert=True)
        report[view["name"]] = rows
    return {"ok": True, "views": report, "collection_prefix": settings["prefix"]}


def query(ctx: StrategyContext, payload: Dict[str, Any]) -> Dict[str, Any]:
    view = get_view(ctx, str(payload.get("view") or ""))
    pipeline = engine.build_pipeline(view, payload)
    db, _ = _db(ctx)
    rows = list(db[f"{_settings(ctx)['prefix']}{view['name']}"].aggregate(pipeline))
    columns = sorted({k for r in rows for k in r}) if rows else []
    return {"view": view["name"], "rows": rows, "row_count": len(rows), "columns": columns, "pipeline": pipeline}


def run_view_op(ctx: StrategyContext, op: str, payload: Dict[str, Any]) -> Dict[str, Any]:
    """Analytics view operations (used by every FHIR strategy with analytics enabled)."""
    payload = payload or {}
    if op == "view_list":
        db, _ = _db(ctx)
        meta = {d["name"]: d for d in db[DEFINITIONS_COLLECTION].find({}, {"name": 1, "rows": 1, "materialized_at": 1})}
        return {"views": [{"name": v["name"], "title": v.get("title") or v["name"], "resource": v["resource"], "origin": v.get("origin"),
                           "columns": [c["name"] for s in v.get("select") or [] for c in s.get("column") or []],
                           "rows": meta.get(v["name"], {}).get("rows"), "materialized_at": meta.get(v["name"], {}).get("materialized_at")} for v in list_views(ctx)]}
    if op == "view_get":
        return get_view(ctx, str(payload.get("name") or payload.get("view") or ""))
    if op == "view_upsert":
        view = engine.validate_view(payload.get("view") or payload)
        db, _ = _db(ctx)
        clean = {k: view[k] for k in ("name", "title", "resource", "select", "where", "description") if k in view}
        db[DEFINITIONS_COLLECTION].replace_one({"name": clean["name"]}, {**clean, "origin": "custom", "updated_at": engine.now_iso()}, upsert=True)
        return {"ok": True, "view": clean["name"], "materialized": materialize(ctx, [clean["name"]])["views"]}
    if op == "view_delete":
        name = str(payload.get("name") or "")
        view = get_view(ctx, name)
        db, _ = _db(ctx)
        db[f"{_settings(ctx)['prefix']}{name}"].drop()
        if view.get("origin") == "bundled":
            db[DEFINITIONS_COLLECTION].update_one({"name": name}, {"$set": {"name": name, "deleted": True}}, upsert=True)
        else:
            db[DEFINITIONS_COLLECTION].delete_one({"name": name})
            # A custom view that replaced a bundled one: the bundled view comes back, built.
            if _settings(ctx)["bundled"] and any(b["name"] == name for b in BUNDLED_VIEWS):
                return {"ok": True, "deleted": name, "restored_bundled": materialize(ctx, [name])["views"]}
        return {"ok": True, "deleted": name}
    if op == "view_materialize":
        names = payload.get("views")
        return materialize(ctx, names if isinstance(names, list) and names else None)
    if op == "view_query":
        return query(ctx, payload)
    raise KehrnelError(code="NOT_FOUND", status=404, message=f"Unknown analytics operation {op!r}")


class FHIRAnalyticsViewsStrategy(FHIRResourceStoreStrategy):
    """Template preset: the FHIR strategy with analytics views enabled (see fhir/features.py)."""

    PRESET = {"analytics": True}

    def __init__(self, manifest: StrategyManifest = MANIFEST):
        super().__init__(manifest)
