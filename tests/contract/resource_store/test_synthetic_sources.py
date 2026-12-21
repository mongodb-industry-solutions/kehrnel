"""Source-driven synthetic FHIR generation (generation_mode=from_source)."""

from __future__ import annotations

import asyncio
import json
import os
import uuid
from datetime import date

import pytest

from kehrnel.engine.core.errors import KehrnelError
from kehrnel.engine.strategies.fhir.resource_store.scripts.synthetic_sources import (
    SYNTHETIC_TAG,
    generate_from_source,
    summarize_source,
)

ORG = {"resourceType": "Organization", "id": "org-1", "name": "General Hospital"}
SOURCE = [
    ORG,
    {
        "resourceType": "Patient",
        "id": "pat-a",
        "gender": "female",
        "birthDate": "1970-03-04",
        "name": [{"family": "Realname", "given": ["Alice"]}],
        "identifier": [{"system": "http://hospital.example/mrn", "value": "MRN-REAL-1"}],
        "photo": [{"contentType": "image/png", "data": "AAAA"}],
        "managingOrganization": {"reference": "Organization/org-1"},
    },
    {
        "resourceType": "Patient",
        "id": "pat-b",
        "gender": "male",
        "birthDate": "1985-07-20",
        "name": [{"family": "Other", "given": ["Bob"]}],
    },
    {
        "resourceType": "Encounter",
        "id": "enc-a",
        "status": "completed",
        "class": [{"coding": [{"system": "http://terminology.hl7.org/CodeSystem/v3-ActCode", "code": "AMB"}]}],
        "subject": {"reference": "Patient/pat-a"},
        "actualPeriod": {"start": "2024-01-10T09:00:00Z", "end": "2024-01-10T09:30:00Z"},
        "serviceProvider": {"reference": "Organization/org-1"},
    },
    {
        "resourceType": "Condition",
        "id": "cond-a",
        "clinicalStatus": {"coding": [{"system": "http://terminology.hl7.org/CodeSystem/condition-clinical", "code": "active"}]},
        "subject": {"reference": "urn:uuid:pat-a"},
        "encounter": {"reference": "Encounter/enc-a"},
        "code": {"coding": [{"system": "http://snomed.info/sct", "code": "44054006"}]},
        "onsetDateTime": "2020-05-01",
    },
    {
        "resourceType": "Observation",
        "id": "obs-b",
        "status": "final",
        "subject": {"reference": "Patient/pat-b"},
        "code": {"coding": [{"system": "http://loinc.org", "code": "4548-4"}]},
        "effectiveDateTime": "2023-11-02T08:00:00Z",
    },
]


def _by_type(docs, resource_type):
    return [d for d in docs if d["resourceType"] == resource_type]


def test_summary_groups_resources_by_patient():
    summary = summarize_source(SOURCE)
    assert summary["patients"] == 2
    assert summary["shared_resources"] == 1  # Organization
    assert summary["by_resource_type"]["Patient"] == 2
    assert summary["resources_per_patient"] == 2.5  # (pat-a: 3, pat-b: 2) / 2


def test_clones_patient_graphs_with_new_ids_and_rewritten_references():
    docs, evidence = generate_from_source(SOURCE, 5, seed=7, today=date(2026, 12, 1))
    patients = _by_type(docs, "Patient")
    assert len(patients) == 5
    assert evidence["patients_generated"] == 5 and evidence["source_patients"] == 2
    source_ids = {r["id"] for r in SOURCE}
    assert not ({d["id"] for d in docs} & source_ids), "no source id may survive cloning"
    assert len({(d["resourceType"], d["id"]) for d in docs}) == len(docs)

    by_key = {f"{d['resourceType']}/{d['id']}" for d in docs}
    refs = []

    def walk(node):
        if isinstance(node, dict):
            for key, value in node.items():
                if key == "reference":
                    refs.append(value)
                else:
                    walk(value)
        elif isinstance(node, list):
            for item in node:
                walk(item)

    walk(docs)
    assert refs and all(ref in by_key for ref in refs), "every reference resolves inside the generated set"
    # The single shared Organization is cloned once and referenced by every clone.
    assert len(_by_type(docs, "Organization")) == 1


def test_patients_are_reidentified_and_tagged():
    docs, _ = generate_from_source(SOURCE, 4, seed=3, today=date(2026, 12, 1))
    serialized = json.dumps(docs)
    for leaked in ("Realname", "Alice", "MRN-REAL-1", '"photo"'):
        assert leaked not in serialized
    for doc in docs:
        assert SYNTHETIC_TAG in doc["meta"]["tag"]
        assert "versionId" not in doc["meta"] and "lastUpdated" not in doc["meta"]
    for patient in _by_type(docs, "Patient"):
        assert patient["identifier"][0]["value"].startswith("SYN-")
        assert patient["name"][0]["family"] and patient["address"]


def test_dates_shift_consistently_and_never_into_the_future():
    today = date(2024, 2, 1)
    docs, _ = generate_from_source(SOURCE, 20, seed=11, today=today)
    for enc in _by_type(docs, "Encounter"):
        start, end = enc["actualPeriod"]["start"], enc["actualPeriod"]["end"]
        assert start[:10] == end[:10] and start[10:] == "T09:00:00Z" and end[10:] == "T09:30:00Z"
        assert date.fromisoformat(start[:10]) <= today


def test_generation_is_deterministic_for_a_seed():
    first, _ = generate_from_source(SOURCE, 3, seed=99, today=date(2026, 12, 1))
    second, _ = generate_from_source(SOURCE, 3, seed=99, today=date(2026, 12, 1))
    third, _ = generate_from_source(SOURCE, 3, seed=100, today=date(2026, 12, 1))
    assert first == second
    assert first != third


@pytest.mark.parametrize("count", [0, -1, 10001, True, "3"])
def test_patient_count_is_bounded(count):
    with pytest.raises(KehrnelError) as exc:
        generate_from_source(SOURCE, count, seed=1)
    assert exc.value.code == "INVALID_INPUT"


def test_source_without_patients_is_rejected():
    with pytest.raises(KehrnelError) as exc:
        generate_from_source([ORG], 1, seed=1)
    assert exc.value.code == "FHIR_SOURCE_HAS_NO_PATIENTS"


# ── end-to-end against MongoDB ─────────────────────────────────────────────

MONGO_URI = os.getenv("FHIR_TEST_MONGODB_URI")
TEST_DB = os.getenv("FHIR_TEST_DB")
mongo = pytest.mark.skipif(
    not (MONGO_URI and TEST_DB),
    reason="Set FHIR_TEST_MONGODB_URI and FHIR_TEST_DB to run the source-generation E2E",
)


@mongo
def test_stage_generate_search_and_delete_source_set():
    pymongo = pytest.importorskip("pymongo")
    from kehrnel.engine.core.types import StrategyContext
    from kehrnel.engine.strategies.fhir.resource_store import query as fhir_query
    from kehrnel.engine.strategies.fhir.resource_store.generation import synthetic_generate_batch
    from kehrnel.engine.strategies.fhir.resource_store.scripts import synthetic_sources as ss
    from kehrnel.engine.strategies.fhir.resource_store.strategy import MANIFEST

    prefix = f"srcgen_{uuid.uuid4().hex}_"
    env_id = f"srcgen-{uuid.uuid4().hex[:8]}"
    ctx = StrategyContext(
        environment_id=env_id,
        config={"database": TEST_DB, "schema_version": "R5", "collection_prefix": prefix},
        bindings={"db": {"provider": "mongodb", "uri": MONGO_URI, "database": TEST_DB}},
        manifest=MANIFEST,
    )
    db = pymongo.MongoClient(MONGO_URI, serverSelectionTimeoutMS=6000)[TEST_DB]
    try:
        staged = asyncio.run(ss.fhir_synthetic_source_stage(ctx, {
            "source_id": "unit-test-set", "label": "Unit test", "kind": "import", "resources": SOURCE,
        }))
        assert staged["source_set"]["summary"]["patients"] == 2
        listed = asyncio.run(ss.fhir_synthetic_source_list(ctx, {}))
        assert [item["source_id"] for item in listed["items"]] == ["unit-test-set"]

        preview = asyncio.run(synthetic_generate_batch(ctx, {
            "generation_mode": "from_source", "source_id": "unit-test-set",
            "patient_count": 4, "seed": 5, "dry_run": True,
        }))
        assert preview["generated"]["Patient"] == 4 and preview["inserted"] == {}
        assert preview["validation"]["valid"] == preview["total_documents"]

        result = asyncio.run(synthetic_generate_batch(ctx, {
            "generation_mode": "from_source", "source_id": "unit-test-set", "patient_count": 6, "seed": 5,
        }))
        assert result["inserted"]["Patient"] == 6
        assert result["source_set"]["source_id"] == "unit-test-set"
        stored = db[f"{prefix}Patient"].count_documents({"meta.tag.code": "from-source"})
        assert stored == 6

        search = asyncio.run(fhir_query.fhir_search(ctx, {"fhir_search": "Patient?_count=50"}))
        assert search["total"] == 6

        asyncio.run(ss.fhir_synthetic_source_delete(ctx, {"source_id": "unit-test-set"}))
        assert asyncio.run(ss.fhir_synthetic_source_list(ctx, {}))["items"] == []
        with pytest.raises(KehrnelError) as exc:
            asyncio.run(synthetic_generate_batch(ctx, {
                "generation_mode": "from_source", "source_id": "unit-test-set", "patient_count": 1,
            }))
        assert exc.value.code == "FHIR_SOURCE_NOT_FOUND"
    finally:
        for name in db.list_collection_names():
            if name.startswith(prefix):
                db.drop_collection(name)
        db[ss.SOURCES_COLLECTION].delete_many({"environment_id": env_id})
        db[ss.SOURCE_SETS_COLLECTION].delete_many({"environment_id": env_id})


@mongo
def test_profile_pack_applies_to_cohort_generation():
    from kehrnel.engine.core.types import StrategyContext
    from kehrnel.engine.strategies.fhir.resource_store.generation import synthetic_generate_batch
    from kehrnel.engine.strategies.fhir.resource_store.strategy import MANIFEST
    from kehrnel.engine.strategies.fhir.resource_store.scripts import cohort_blueprints

    ctx = StrategyContext(
        environment_id="cohort-uscore",
        config={"database": TEST_DB, "schema_version": "R4"},
        bindings={"db": {"provider": "mongodb", "uri": MONGO_URI, "database": TEST_DB}},
        manifest=MANIFEST,
    )
    catalog = cohort_blueprints.fhir_cohort_catalog(ctx, {})
    assets = catalog.get("assets") or []
    if not assets:
        pytest.skip("no R4 cohort blueprint available")
    result = asyncio.run(synthetic_generate_batch(ctx, {
        "cohort": {"blueprint_id": assets[0]["id"], "patients": 2, "seed": 4},
        "profile_pack": "us_core", "dry_run": True, "include_sample": True, "sample_limit": 50,
    }))
    patients = [r for r in result.get("sample_resources") or [] if r.get("resourceType") == "Patient"]
    assert patients, result.keys()
    assert all(
        "http://hl7.org/fhir/us/core/StructureDefinition/us-core-patient" in (p.get("meta") or {}).get("profile", [])
        for p in patients
    )
