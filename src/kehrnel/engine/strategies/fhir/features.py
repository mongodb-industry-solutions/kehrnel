"""Optional features shared by every FHIR strategy.

A FHIR strategy is the Resource Store contract plus optional features:

* ``patient_record`` — bucketed patient record documents, ``Patient/$everything`` and the
  ``patient_record_*`` operations, rebuilt after writes;
* ``analytics`` — SQL-on-FHIR style analytics views and the ``view_*`` operations,
  refreshed after writes.

Each feature is switched on by ``<section>.enabled`` in the strategy configuration. The
strategy templates (``fhir.resource_store``, ``fhir.patient_record``,
``fhir.analytics_views``) are presets: they share one configuration schema and only differ
in which features their defaults enable. A user may enable any combination.
"""
from __future__ import annotations

import copy
import json
from pathlib import Path
from typing import Any, Dict, Optional

from kehrnel.engine.core.errors import KehrnelError

_FHIR_DIR = Path(__file__).resolve().parent
FEATURES = ("patient_record", "analytics")
_SECTION_SPECS = {
    "patient_record": _FHIR_DIR / "patient_record" / "specification",
    "analytics": _FHIR_DIR / "analytics_views" / "specification",
}
RECORD_OPS = {"fhir_everything", "patient_record_get", "patient_record_rebuild", "patient_record_stats"}
VIEW_OPS = {"view_list", "view_get", "view_upsert", "view_delete", "view_materialize", "view_query"}
# fhir_map_tabular writes only with persist=true (CSV / HL7 v2 / C-CDA imports).
WRITE_OPS = {"fhir_import_resources", "fhir_migration_import_chunk", "synthetic_generate_batch", "fhir_map_tabular"}
_ENABLED_TITLES = {"patient_record": "Patient records", "analytics": "Analytics views"}
_ENABLED_HELP = {
    "patient_record": "Keep one (bucketed) record document per patient for Patient/$everything and patient reads.",
    "analytics": "Flatten resources into SQL-on-FHIR style analytics views for cohort counts and dashboards.",
}


def _load(path: Path) -> Dict[str, Any]:
    return json.loads(path.read_text(encoding="utf-8")) if path.exists() else {}


def feature_sections() -> Dict[str, Dict[str, Any]]:
    """Schema of each feature section, with its ``enabled`` switch first."""
    sections = {}
    for feature, spec_dir in _SECTION_SPECS.items():
        section = copy.deepcopy(_load(spec_dir / "schema.json").get("properties", {}).get(feature) or {"type": "object", "properties": {}})
        properties = section.get("properties") or {}
        section["properties"] = {
            "enabled": {"type": "boolean", "default": False, "title": _ENABLED_TITLES[feature], "description": _ENABLED_HELP[feature]},
            **{key: value for key, value in properties.items() if key != "enabled"},
        }
        sections[feature] = section
    return sections


def unified_schema(base_schema: Dict[str, Any]) -> Dict[str, Any]:
    """Resource Store schema plus every feature section (same schema for every template)."""
    schema = copy.deepcopy(base_schema or {})
    schema.setdefault("properties", {}).update(feature_sections())
    return schema


def preset_defaults(base_defaults: Dict[str, Any], preset: Dict[str, bool]) -> Dict[str, Any]:
    """Resource Store defaults plus each feature's defaults, enabled per the template preset."""
    defaults = copy.deepcopy(base_defaults or {})
    for feature, spec_dir in _SECTION_SPECS.items():
        section = dict(_load(spec_dir / "defaults.json").get(feature) or {})
        section["enabled"] = bool(preset.get(feature, False))
        defaults[feature] = section
    return defaults


def enabled(ctx, feature: str, preset: Optional[Dict[str, bool]] = None) -> bool:
    """Whether ``feature`` is on for this activation (activations made before the switch
    existed fall back to the template preset)."""
    section = (getattr(ctx, "config", None) or {}).get(feature)
    if isinstance(section, dict) and isinstance(section.get("enabled"), bool):
        return section["enabled"]
    return bool((preset or {}).get(feature, False))


def _disabled(feature: str, op: str) -> KehrnelError:
    title = _ENABLED_TITLES[feature].lower()
    return KehrnelError(
        code="FHIR_FEATURE_DISABLED",
        status=400,
        message=f"Operation '{op}' needs {title}; enable '{feature}.enabled' in this strategy's configuration.",
        details={"feature": feature, "op": op},
    )


def feature_op(ctx, op: str, payload: Dict[str, Any], preset: Dict[str, bool]):
    """Result of a feature operation, or ``None`` when ``op`` belongs to the Resource Store."""
    if op in RECORD_OPS:
        if not enabled(ctx, "patient_record", preset):
            raise _disabled("patient_record", op)
        from kehrnel.engine.strategies.fhir.patient_record import records
        if op == "fhir_everything":
            return records.everything(ctx, str(payload.get("patient_id") or payload.get("id") or ""), payload.get("include_shared", True) is not False)
        if op == "patient_record_get":
            return records.get_record(ctx, str(payload.get("patient_id") or ""))
        if op == "patient_record_rebuild":
            ids = payload.get("patient_ids")
            return records.rebuild_records(ctx, [str(i) for i in ids] if isinstance(ids, list) and ids else None)
        return records.record_stats(ctx)
    if op in VIEW_OPS:
        if not enabled(ctx, "analytics", preset):
            raise _disabled("analytics", op)
        from kehrnel.engine.strategies.fhir.analytics_views import strategy as analytics
        return analytics.run_view_op(ctx, op, payload)
    return None


def _affected_patients(payload: Dict[str, Any]):
    from kehrnel.engine.strategies.fhir.patient_record.strategy import _affected_patients as affected
    return affected(payload)


def after_op(ctx, op: str, payload: Dict[str, Any], result: Any, preset: Dict[str, bool], strategy_id: str) -> Any:
    """Report features in capabilities and keep records / views current after writes."""
    if not isinstance(result, dict):
        return result
    record_on = enabled(ctx, "patient_record", preset)
    views_on = enabled(ctx, "analytics", preset)
    if op == "fhir_capabilities":
        features = ["fhir-search"]
        if record_on:
            features += ["patient-record", "$everything", "bucketing"]
        if views_on:
            features += ["analytics-views", "view-query"]
        storage = "patient-record" if record_on else "analytics-views" if views_on else "resource-store"
        strategy = result.setdefault("strategy", {})
        if isinstance(strategy, dict):
            strategy.update({"id": strategy_id, "storage_model": storage, "features": features,
                             "enabled_features": [f for f, on in (("patient_record", record_on), ("analytics", views_on)) if on]})
        return result
    writes = op in WRITE_OPS and (op != "fhir_map_tabular" or payload.get("persist") is True)
    if not writes or payload.get("dry_run") or (payload.get("payload") or {}).get("dry_run") or result.get("committed", True) is False:
        return result
    if record_on:
        section = (ctx.config or {}).get("patient_record")
        if not isinstance(section, dict) or section.get("auto_rebuild", True) is not False:
            from kehrnel.engine.strategies.fhir.patient_record import records
            ids = _affected_patients(payload) if op not in ("synthetic_generate_batch", "fhir_map_tabular") else None
            result["patient_records"] = records.rebuild_records(ctx, ids)
    if views_on:
        from kehrnel.engine.strategies.fhir.analytics_views import strategy as analytics
        if analytics._settings(ctx)["auto"]:
            touched = set((result.get("inserted") or {}).keys()) | set((result.get("resource_counts") or {}).keys()) | set(((result.get("write") or {}).get("by_resource_type") or {}).keys())
            result["analytics_views"] = analytics.materialize(ctx, None, touched or None)
    return result


def after_apply(ctx, preset: Dict[str, bool]) -> None:
    """Prepare feature collections on activation (best effort)."""
    if enabled(ctx, "patient_record", preset):
        try:
            from kehrnel.engine.strategies.fhir.patient_record import records
            db, _prefix = records._database(ctx)
            records.ensure_record_indexes(db, records.record_settings(ctx))
        except Exception:
            pass
