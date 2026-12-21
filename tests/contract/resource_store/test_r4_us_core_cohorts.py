"""R4 + US Core patient cohorts (audit Add-2 / F2): every bundled blueprint plans and
generates valid FHIR R4 with US Core profiles stamped."""

from __future__ import annotations

import asyncio
import os

import pytest

from kehrnel.engine.core.types import StrategyContext
from kehrnel.engine.strategies.fhir.resource_store.scripts import cohort_blueprints as cb
from kehrnel.engine.strategies.fhir.resource_store.scripts import validation as V
from kehrnel.engine.strategies.fhir.resource_store.scripts.capabilities import (
    R4_GENERATION_UNSUPPORTED,
    resolve_resource_capabilities,
)
from kehrnel.engine.strategies.fhir.resource_store.strategy import MANIFEST

US_CORE_PATIENT = "http://hl7.org/fhir/us/core/StructureDefinition/us-core-patient"
MONGO_URI = os.getenv("FHIR_TEST_MONGODB_URI") or "mongodb://127.0.0.1:27017"
TEST_DB = os.getenv("FHIR_TEST_DB") or "kehrnel_fhir_it"


def _ctx(release: str = "R4") -> StrategyContext:
    return StrategyContext(
        environment_id="r4-cohort-test",
        config={"database": TEST_DB, "schema_version": release},
        bindings={"db": {"provider": "mongodb", "uri": MONGO_URI, "database": TEST_DB}},
        manifest=MANIFEST,
    )


def test_r4_capabilities_report_generation_coverage():
    from kehrnel.engine.strategies.fhir.resource_store.scripts.query import build_search_converter

    caps = resolve_resource_capabilities({"schema_version": "R4"}, build_search_converter(_ctx()).config_loader)
    assert len(caps.generatable) > 100, "R4 must no longer report an empty generation set"
    assert {"Patient", "Encounter", "Condition", "Observation", "Claim"} <= set(caps.generatable)
    assert not (R4_GENERATION_UNSUPPORTED & caps.generatable)
    assert caps.synthetic_writable, "R4 has generate-and-store types"


def test_catalog_lists_blueprints_for_r4():
    catalog = cb.fhir_cohort_catalog(_ctx(), {})
    assert catalog["release"] == "R4"
    assert {asset["id"] for asset in catalog["assets"]} == {
        "cardiometabolic-monitoring", "oncology-care-pathway", "payer-claims-journey",
    }


@pytest.mark.parametrize("blueprint_id", ["cardiometabolic-monitoring", "oncology-care-pathway", "payer-claims-journey"])
def test_r4_us_core_cohort_generates_valid_profiled_resources(blueprint_id):
    from kehrnel.engine.strategies.fhir.resource_store.generation import synthetic_generate_batch

    plan = cb.compile_cohort_plan(_ctx(), {"cohort": {"blueprint_id": blueprint_id, "patients": 3, "seed": 7}})
    assert plan["release"] == "R4"
    result = asyncio.run(synthetic_generate_batch(_ctx(), {
        "cohort": {"blueprint_id": blueprint_id, "patients": 3, "seed": 7},
        "profile_pack": "us_core", "dry_run": True, "include_sample": True, "sample_limit": 100,
    }))
    sample = result["sample_resources"]
    assert result["schema_version"] == "R4" and result["generated"]["Patient"] == 3
    invalid = []
    for index, resource in enumerate(sample):
        _, findings = V.validate_resource(resource, index=index, level="base", release="R4")
        invalid += [(resource["resourceType"], f["message"][:120]) for f in findings if f.get("severity") == "error"]
    assert invalid == [], invalid[:5]
    patients = [r for r in sample if r["resourceType"] == "Patient"]
    assert patients and all(US_CORE_PATIENT in (p.get("meta") or {}).get("profile", []) for p in patients)
