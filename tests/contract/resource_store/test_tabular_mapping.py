"""CSV / tabular → FHIR mapping (fhir_map_tabular)."""

from __future__ import annotations

import asyncio
import os
import uuid

import pytest

from kehrnel.engine.core.errors import KehrnelError
from kehrnel.engine.strategies.fhir.resource_store.scripts.tabular_mapping import map_rows, parse_rows

CSV = """mrn,first_name,last_name,sex,dob,hba1c,visit_date
A-1,Ana,Lopez,F,1970-03-04,7.9,2025-02-14
B 2,Ben,Okafor,M,23/09/1971,,2025-05-03
"""

MAPPING = {
    "resources": [
        {
            "resourceType": "Patient",
            "id": "{mrn}",
            "fields": {
                "gender": "{sex|gender}",
                "birthDate": "{dob|date}",
                "name.0.family": "{last_name}",
                "name.0.given.0": "{first_name}",
                "identifier.0.system": "urn:example:mrn",
                "identifier.0.value": "{mrn}",
            },
        },
        {
            "resourceType": "Observation",
            "id": "{mrn}-hba1c",
            "when": "hba1c",
            "fields": {
                "status": "final",
                "code.coding.0.system": "http://loinc.org",
                "code.coding.0.code": "4548-4",
                "subject.reference": "Patient/{mrn}",
                "effectiveDateTime": "{visit_date|date}",
                "valueQuantity.value": "{hba1c|number}",
                "valueQuantity.unit": "%",
            },
        },
    ]
}


def _mapped():
    return map_rows(parse_rows({"csv": CSV}), MAPPING)


def test_rows_become_typed_fhir_resources():
    resources, findings = _mapped()
    assert findings == []
    patients = [r for r in resources if r["resourceType"] == "Patient"]
    assert [p["id"] for p in patients] == ["A-1", "B-2"]  # unsafe id characters normalised
    assert patients[0]["name"] == [{"family": "Lopez", "given": ["Ana"]}]
    assert patients[1]["birthDate"] == "1971-09-23"  # dd/mm/yyyy recognised
    obs = [r for r in resources if r["resourceType"] == "Observation"]
    assert len(obs) == 1, "the 'when' column skips rows without an HbA1c value"
    assert obs[0]["valueQuantity"]["value"] == 7.9 and isinstance(obs[0]["valueQuantity"]["value"], float)
    assert obs[0]["subject"] == {"reference": "Patient/A-1"}


def test_empty_values_drop_fields_instead_of_emitting_blanks():
    resources, _ = map_rows(parse_rows({"rows": [{"mrn": "X", "sex": ""}]}), {"resources": [MAPPING["resources"][0]]})
    assert "gender" not in resources[0] and "birthDate" not in resources[0]


def test_bad_values_are_reported_per_row():
    resources, findings = map_rows(parse_rows({"rows": [{"mrn": "X", "hba1c": "high"}]}), {"resources": [MAPPING["resources"][1]]})
    assert resources == []
    assert findings[0]["row"] == 1 and "not a number" in findings[0]["message"]


@pytest.mark.parametrize(
    "mapping",
    [{}, {"resources": []}, {"resources": [{"resourceType": "patient", "id": "{x}"}]}, {"resources": [{"resourceType": "Patient"}]}],
)
def test_invalid_mappings_are_rejected(mapping):
    with pytest.raises(KehrnelError) as exc:
        map_rows([{"x": "1"}], mapping)
    assert exc.value.code == "FHIR_MAPPING_INVALID"


def test_input_is_bounded():
    with pytest.raises(KehrnelError):
        parse_rows({})
    with pytest.raises(KehrnelError) as exc:
        parse_rows({"rows": [{"a": i} for i in range(5001)]})
    assert exc.value.code == "FHIR_MAPPING_TOO_LARGE"


MONGO_URI = os.getenv("FHIR_TEST_MONGODB_URI")
TEST_DB = os.getenv("FHIR_TEST_DB")


@pytest.mark.skipif(not (MONGO_URI and TEST_DB), reason="Set FHIR_TEST_MONGODB_URI and FHIR_TEST_DB")
def test_validate_then_persist_against_mongodb():
    pymongo = pytest.importorskip("pymongo")
    from kehrnel.engine.core.types import StrategyContext
    from kehrnel.engine.strategies.fhir.resource_store.scripts.tabular_mapping import fhir_map_tabular
    from kehrnel.engine.strategies.fhir.resource_store.strategy import MANIFEST

    prefix = f"map_{uuid.uuid4().hex}_"
    ctx = StrategyContext(
        environment_id="mapping-test",
        config={"database": TEST_DB, "schema_version": "R5", "collection_prefix": prefix},
        bindings={"db": {"provider": "mongodb", "uri": MONGO_URI, "database": TEST_DB}},
        manifest=MANIFEST,
    )
    db = pymongo.MongoClient(MONGO_URI, serverSelectionTimeoutMS=6000)[TEST_DB]
    try:
        preview = asyncio.run(fhir_map_tabular(ctx, {"csv": CSV, "mapping": MAPPING}))
        assert preview["ok"] and preview["committed"] is False and preview["resources"] == 3
        assert db[f"{prefix}Patient"].count_documents({}) == 0
        stored = asyncio.run(fhir_map_tabular(ctx, {"csv": CSV, "mapping": MAPPING, "persist": True}))
        assert stored["committed"] is True
        assert db[f"{prefix}Patient"].count_documents({}) == 2
        assert db[f"{prefix}Observation"].count_documents({}) == 1
    finally:
        for name in db.list_collection_names():
            if name.startswith(prefix):
                db.drop_collection(name)


def test_gender_filter_maps_source_codes_to_fhir_and_rejects_unknown_values():
    resources, findings = map_rows(parse_rows({"rows": [{"id": "a", "sex": "F"}, {"id": "b", "sex": "m"}, {"id": "c", "sex": "U"}]}),
                                   {"resources": [{"resourceType": "Patient", "id": "{id}", "fields": {"gender": "{sex|gender}"}}]})
    assert [r["gender"] for r in resources] == ["female", "male", "unknown"] and findings == []
    _, bad = map_rows(parse_rows({"rows": [{"id": "z", "sex": "Q"}]}),
                      {"resources": [{"resourceType": "Patient", "id": "{id}", "fields": {"gender": "{sex|gender}"}}]})
    assert "administrative gender" in bad[0]["message"]
