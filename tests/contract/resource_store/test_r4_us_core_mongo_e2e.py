"""R4 + US Core end-to-end against a real MongoDB.

generate (fhir-gen, R4 schema + us_core profile pack) -> base-schema validation ->
search projection (fhir-mql r4 + r4-us-core configs) -> persist -> FHIR search.

Every search result is checked against the canonical documents actually stored, so
the assertions are exact rather than "returned something".

SAFETY: runs only when FHIR_TEST_MONGODB_URI and FHIR_TEST_DB are set explicitly.
All collections use a unique uuid prefix and only those collections are dropped.
"""

from __future__ import annotations

import asyncio
import os
import uuid

import pytest

pytest.importorskip("fhir_gen")
pytest.importorskip("fhir_search_to_mql")
pymongo = pytest.importorskip("pymongo")

from kehrnel.engine.core.errors import KehrnelError
from kehrnel.engine.core.types import StrategyContext
from kehrnel.engine.strategies.fhir.resource_store import query as fhir_query
from kehrnel.engine.strategies.fhir.resource_store.generation import synthetic_generate_batch
from kehrnel.engine.strategies.fhir.resource_store.strategy import MANIFEST

MONGO_URI = os.getenv("FHIR_TEST_MONGODB_URI")
TEST_DB = os.getenv("FHIR_TEST_DB")
pytestmark = pytest.mark.skipif(
    not (MONGO_URI and TEST_DB),
    reason="Set FHIR_TEST_MONGODB_URI and FHIR_TEST_DB to run the R4 Mongo E2E",
)

PREFIX = f"r4uscore_{uuid.uuid4().hex}_"
US_CORE = "http://hl7.org/fhir/us/core/StructureDefinition"
RESOURCES = {
    "Patient": 8,
    "Encounter": 8,
    "Condition": 8,
    "Observation": 6,
    "Procedure": 4,
    "AllergyIntolerance": 4,
    "MedicationRequest": 3,
    "Immunization": 3,
    "Coverage": 2,
}


def _ctx() -> StrategyContext:
    return StrategyContext(
        environment_id="fhir-r4-us-core-e2e",
        config={"database": TEST_DB, "schema_version": "R4", "collection_prefix": PREFIX},
        bindings={"db": {"provider": "mongodb", "uri": MONGO_URI, "database": TEST_DB}},
        manifest=MANIFEST,
    )


@pytest.fixture(scope="module")
def stored():
    client = pymongo.MongoClient(MONGO_URI, serverSelectionTimeoutMS=6000)
    client.admin.command("ping")
    db = client[TEST_DB]
    try:
        report = asyncio.run(
            synthetic_generate_batch(
                _ctx(),
                {"resources": RESOURCES, "seed": 20261202, "profile_pack": "us_core"},
            )
        )
        docs = {
            name[len(PREFIX):]: list(db[name].find({}, {"_id": 0}))
            for name in db.list_collection_names()
            if name.startswith(PREFIX)
        }
        yield report, docs
    finally:
        for name in db.list_collection_names():
            if name.startswith(PREFIX):
                db.drop_collection(name)
        client.close()


def _search(query: str) -> dict:
    return asyncio.run(fhir_query.fhir_search(_ctx(), {"fhir_search": query, "_count": 100}))


def _ids(result: dict) -> set[str]:
    return {row["id"] for row in result["rows"]}


def test_generation_persists_r4_us_core(stored):
    report, docs = stored
    assert report["ok"] is True
    assert report["schema_version"] == "R4"
    assert report["generation_conformance"]["passed"] is True
    for resource_type, count in RESOURCES.items():
        assert len(docs[resource_type]) == count, resource_type


def test_stored_documents_are_canonical_r4_with_us_core_profiles(stored):
    _, docs = stored
    for resource_type in ("Patient", "Encounter", "Condition", "Coverage", "Procedure"):
        for doc in docs[resource_type]:
            assert any(p.startswith(US_CORE) for p in doc["meta"]["profile"]), doc["id"]
            assert "_search" in doc
    for encounter in docs["Encounter"]:
        assert isinstance(encounter["class"], dict)  # R4: single Coding
        assert "actualPeriod" not in encounter
    for coverage in docs["Coverage"]:
        assert coverage["payor"]
    for procedure in docs["Procedure"]:
        assert "performedDateTime" in procedure
    ext_urls = {
        ext["url"] for patient in docs["Patient"] for ext in patient.get("extension", [])
    }
    assert f"{US_CORE}/us-core-race" in ext_urls


def test_profile_search_returns_every_us_core_patient(stored):
    _, docs = stored
    result = _search(f"Patient?_profile={US_CORE}/us-core-patient")
    assert _ids(result) == {p["id"] for p in docs["Patient"]}


def test_token_searches_match_stored_values(stored):
    _, docs = stored
    for gender in {p["gender"] for p in docs["Patient"] if "gender" in p}:
        expected = {p["id"] for p in docs["Patient"] if p.get("gender") == gender}
        assert _ids(_search(f"Patient?gender={gender}")) == expected
    status = docs["Encounter"][0]["status"]
    expected = {e["id"] for e in docs["Encounter"] if e["status"] == status}
    assert _ids(_search(f"Encounter?status={status}")) == expected
    enc_class = docs["Encounter"][0]["class"]["code"]
    expected = {e["id"] for e in docs["Encounter"] if e["class"]["code"] == enc_class}
    assert _ids(_search(f"Encounter?class={enc_class}")) == expected


def test_reference_search_matches_stored_subjects(stored):
    _, docs = stored
    patient_id = docs["Condition"][0]["subject"]["reference"].split("/", 1)[1]
    expected = {
        c["id"] for c in docs["Condition"]
        if c["subject"]["reference"] == f"Patient/{patient_id}"
    }
    assert _ids(_search(f"Condition?patient={patient_id}")) == expected


def test_date_search_on_r4_choice_element(stored):
    _, docs = stored
    years = sorted(int(c["onsetDateTime"][:4]) for c in docs["Condition"])
    pivot = years[len(years) // 2]
    expected = {
        c["id"] for c in docs["Condition"] if int(c["onsetDateTime"][:4]) >= pivot
    }
    assert _ids(_search(f"Condition?onset-date=ge{pivot}-01-01")) == expected


def test_unsupported_parameter_fails_closed(stored):
    with pytest.raises(KehrnelError):
        _search("Patient?not-a-real-param=1")
