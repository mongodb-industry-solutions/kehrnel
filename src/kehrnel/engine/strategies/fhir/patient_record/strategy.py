"""``fhir.patient_record`` — patient-centric FHIR strategy.

Reuses the FHIR Resource Store pipelines (validation, projection, import, search,
terminology, profiles, generation, cohorts, synthetic sources) and adds patient record
documents: one bucketed document per patient that serves ``Patient/$everything`` and
patient-level reads with a single indexed lookup. Records are rebuilt after every write.
"""
from __future__ import annotations

import json
from pathlib import Path
from typing import Any, Dict, List

from kehrnel.engine.core.manifest import StrategyManifest
from kehrnel.engine.core.types import ApplyPlan, ApplyResult, StrategyContext
from kehrnel.engine.strategies.fhir.patient_record import records
from kehrnel.engine.strategies.fhir.resource_store.scripts.strategy import FHIRResourceStoreStrategy

SPEC_DIR = Path(__file__).resolve().parent / "specification"
MANIFEST_PATH = SPEC_DIR / "manifest.json"
SCHEMA_PATH = SPEC_DIR / "schema.json"
DEFAULTS_PATH = SPEC_DIR / "defaults.json"


def _load_json(path: Path) -> Dict[str, Any]:
    return json.loads(path.read_text(encoding="utf-8"))


MANIFEST = StrategyManifest(**_load_json(MANIFEST_PATH))

RECORD_OPS = {"fhir_everything", "patient_record_get", "patient_record_rebuild", "patient_record_stats"}
# Writes after which patient records are rebuilt.
# fhir_map_tabular writes only when persist=true (CSV / HL7 v2 / C-CDA imports).
WRITE_OPS = {"fhir_import_resources", "fhir_migration_import_chunk", "synthetic_generate_batch", "fhir_map_tabular"}


def _resources_of(payload: Dict[str, Any]) -> List[Dict[str, Any]]:
    if isinstance(payload.get("resource"), dict):
        return [payload["resource"]]
    if isinstance(payload.get("bundle"), dict):
        return [e.get("resource") for e in payload["bundle"].get("entry") or [] if isinstance(e, dict) and isinstance(e.get("resource"), dict)]
    if isinstance(payload.get("resources"), list):
        return [r for r in payload["resources"] if isinstance(r, dict)]
    if isinstance(payload.get("ndjson"), str):
        out = []
        for line in payload["ndjson"].splitlines():
            line = line.strip()
            if line:
                try:
                    out.append(json.loads(line))
                except ValueError:
                    pass
        return out
    return []


def _affected_patients(payload: Dict[str, Any]) -> List[str] | None:
    """Patient ids touched by an import payload; None when they cannot be bounded."""
    resources = _resources_of(payload)
    if not resources:
        return None
    ids = set()
    for res in resources:
        if res.get("resourceType") == "Patient" and res.get("id"):
            ids.add(str(res["id"]))
        for ref in records._references(res):
            parts = ref.split("/")
            if len(parts) >= 2 and parts[-2] == "Patient":
                ids.add(parts[-1])
            elif ref.startswith("urn:uuid:"):
                return None
    return sorted(ids) or None


class FHIRPatientRecordStrategy(FHIRResourceStoreStrategy):
    """Template preset: the FHIR strategy with patient records enabled (see fhir/features.py)."""

    PRESET = {"patient_record": True}

    def __init__(self, manifest: StrategyManifest = MANIFEST):
        super().__init__(manifest)
