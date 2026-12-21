"""FHIR search semantics across every supported release (R4, R5, R6) against MongoDB.

The same release-neutral dataset is imported per release into a uniquely prefixed set of
collections, then each search capability is checked against the expected resource ids.
"""

from __future__ import annotations

import os
import uuid

import pytest

from kehrnel.engine.core.errors import KehrnelError
from kehrnel.engine.core.types import StrategyContext
from kehrnel.engine.strategies.fhir.resource_store.scripts import query as fhir_query
from kehrnel.engine.strategies.fhir.resource_store.scripts.import_resources import fhir_import_resources
from kehrnel.engine.strategies.fhir.resource_store.strategy import MANIFEST

MONGO_URI = os.getenv("FHIR_TEST_MONGODB_URI")
TENANT_DB = os.getenv("FHIR_TEST_DB") or "kehrnel_fhir_it"
pytestmark = pytest.mark.skipif(not MONGO_URI, reason="FHIR_TEST_MONGODB_URI not set")


def _patient(pid, family, given, gender, birth, second_family=None):
    names = [{"family": family, "given": [given]}]
    if second_family:
        names.append({"family": second_family, "given": [given]})
    return {"resourceType": "Patient", "id": pid, "gender": gender, "birthDate": birth, "name": names,
            "identifier": [{"system": "urn:test:mrn", "value": f"MRN-{pid}"}]}


def _obs(oid, patient, status, code, value, when):
    return {"resourceType": "Observation", "id": oid, "status": status,
            "code": {"coding": [{"system": "http://loinc.org", "code": code}]},
            "subject": {"reference": f"Patient/{patient}"}, "effectiveDateTime": when,
            "valueQuantity": {"value": value, "unit": "%", "system": "http://unitsofmeasure.org", "code": "%"}}


DATASET = [
    _patient("p1", "Esparza", "Ana", "female", "1996", second_family="Madden"),  # year precision, two families
    _patient("p2", "Luna", "Ben", "male", "1996-11-14"),
    _patient("p3", "Lucero", "Cara", "female", "1970-03-04"),
    _patient("p4", "Mann", "Dan", "male", "1985-07-01"),
    {"resourceType": "Patient", "id": "p5", "gender": "unknown", "name": [{"family": "Nobirth"}]},
    _obs("o1", "p1", "final", "4548-4", 7.9, "2025-02-14"),
    _obs("o2", "p2", "final", "4548-4", 6.1, "2025-03-01"),
    _obs("o3", "p3", "preliminary", "2339-0", 162, "2025-03-02"),
]


@pytest.fixture(params=["R4", "R5", "R6"])
def release_ctx(request):
    release = request.param
    prefix = f"srch_{release.lower()}_{uuid.uuid4().hex[:6]}_"
    ctx = StrategyContext(
        environment_id=f"search-matrix-{release}",
        config={"database": TENANT_DB, "schema_version": release, "collection_prefix": prefix},
        bindings={"db": {"provider": "mongodb", "uri": MONGO_URI, "database": TENANT_DB}},
        manifest=MANIFEST,
    )
    yield release, ctx, prefix
    import pymongo

    client = pymongo.MongoClient(MONGO_URI)
    db = client[TENANT_DB]
    for name in db.list_collection_names():
        if name.startswith(prefix):
            db.drop_collection(name)
    client.close()


async def _ids(ctx, fhir_search, **extra):
    result = await fhir_query.fhir_search(ctx, {"fhir_search": fhir_search, **extra})
    return [row["id"] for row in result["rows"]], result


@pytest.mark.asyncio
async def test_search_semantics_per_release(release_ctx):
    release, ctx, _ = release_ctx
    report = await fhir_import_resources(ctx, {"resources": DATASET, "validation_level": "base"})
    assert report["validation"]["invalid"] == 0, report["validation"]["findings"][:3]

    # string prefix, per array element (Esparza/Madden must NOT match "lu")
    ids, _ = await _ids(ctx, "Patient?family=lu")
    assert sorted(ids) == ["p2", "p3"], (release, ids)
    ids, _ = await _ids(ctx, "Patient?family:exact=Luna")
    assert ids == ["p2"]
    ids, _ = await _ids(ctx, "Patient?name:contains=adde")
    assert ids == ["p1"]

    # token, comma-OR, :not
    ids, _ = await _ids(ctx, "Patient?gender=male,female")
    assert sorted(ids) == ["p1", "p2", "p3", "p4"]
    ids, _ = await _ids(ctx, "Patient?gender:not=female")
    assert sorted(ids) == ["p2", "p4", "p5"]
    ids, _ = await _ids(ctx, "Patient?identifier=urn:test:mrn|MRN-p3")
    assert ids == ["p3"]

    # date prefixes with implicit ranges: a year-precision birthDate is not "eq" a day
    ids, _ = await _ids(ctx, "Patient?birthdate=1996-11-14")
    assert ids == ["p2"], (release, ids)
    ids, _ = await _ids(ctx, "Patient?birthdate=1996")
    assert sorted(ids) == ["p1", "p2"]
    ids, _ = await _ids(ctx, "Patient?birthdate=lt1980")
    assert ids == ["p3"]
    ids, _ = await _ids(ctx, "Patient?birthdate=ge1980&birthdate=lt1990")
    assert ids == ["p4"]
    ids, _ = await _ids(ctx, "Patient?birthdate:missing=true")
    assert ids == ["p5"]

    # quantity with precision, reference, typed reference
    ids, _ = await _ids(ctx, "Observation?value-quantity=ge7")
    assert sorted(ids) == ["o1", "o3"], (release, ids)
    ids, _ = await _ids(ctx, "Observation?subject=Patient/p1")
    assert ids == ["o1"]
    ids, _ = await _ids(ctx, "Observation?subject:Patient=p2")
    assert ids == ["o2"]

    # sort + paging
    ids, _ = await _ids(ctx, "Patient?_sort=-birthdate&birthdate:missing=false&_count=2")
    assert ids[0] in {"p1", "p2"} and len(ids) == 2
    page1, _ = await _ids(ctx, "Patient?_sort=_id&_count=2")
    page2, _ = await _ids(ctx, "Patient?_sort=_id&_count=2&_offset=2")
    assert page1 == ["p1", "p2"] and page2 == ["p3", "p4"]

    # chaining, reverse chaining (enabled for every release)
    ids, _ = await _ids(ctx, "Observation?subject:Patient.gender=female")
    assert sorted(ids) == ["o1", "o3"], (release, ids)
    ids, _ = await _ids(ctx, "Patient?_has:Observation:subject:status=final")
    assert sorted(ids) == ["p1", "p2"], (release, ids)

    # lenient: unsupported result control ignored and reported; strict rejects it
    with pytest.raises(KehrnelError):
        await _ids(ctx, "Patient?gender=female&_include=Observation:subject")
    ids, result = await _ids(ctx, "Patient?gender=female&_include=Observation:subject", handling="lenient")
    assert sorted(ids) == ["p1", "p3"]
    assert any(item["name"] == "_include" for item in (result.get("explain") or {}).get("ignored_parameters", []))
