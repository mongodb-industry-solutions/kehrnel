"""Several FHIR activations in one environment (activation slots).

Slots: "fhir" (default, R5), "fhir:r4-us-core" (R4 + US Core) and "fhir:r5-research"
(a second R5 activation with its own database). Requests select a slot with
``X-Kehrnel-Variant`` (or ``?variant=``); data, releases and capabilities stay isolated.
"""

from __future__ import annotations

import os
import uuid

import pytest

from kehrnel.engine.core.activation import activation_slot, parse_slot

from .contract_helpers import activation_payload, make_test_client

MONGO_URI = os.getenv("MONGODB_URI") or os.getenv("FHIR_TEST_MONGODB_URI")
pytestmark = pytest.mark.skipif(not MONGO_URI, reason="MONGODB_URI / FHIR_TEST_MONGODB_URI not set")


def test_slot_helpers():
    assert activation_slot("FHIR") == "fhir"
    assert activation_slot("fhir", "default") == "fhir"
    assert activation_slot("fhir", "R4-US-Core") == "fhir:r4-us-core"
    assert parse_slot("fhir:r4-us-core") == ("fhir", "r4-us-core")
    assert parse_slot("fhir") == ("fhir", None)
    for bad in ("x y", "a/b", "-x", "a" * 41):
        with pytest.raises(ValueError):
            activation_slot("fhir", bad)


@pytest.fixture
def env(tmp_path, monkeypatch):
    os.environ.setdefault("MONGODB_URI", MONGO_URI)
    client = make_test_client(tmp_path, monkeypatch)
    env_id = f"multi-{uuid.uuid4().hex[:8]}"
    dbs = {
        "fhir": f"kehrnel_slot_default_{uuid.uuid4().hex[:6]}",
        "fhir:r4-us-core": f"kehrnel_slot_r4_{uuid.uuid4().hex[:6]}",
        "fhir:r5-research": f"kehrnel_slot_research_{uuid.uuid4().hex[:6]}",
    }
    releases = {"fhir": "R5", "fhir:r4-us-core": "R4", "fhir:r5-research": "R5"}
    for slot, database in dbs.items():
        body = activation_payload(database=database, release=releases[slot])
        body["domain"] = slot
        response = client.post(f"/environments/{env_id}/activate", json=body)
        assert response.status_code in (200, 201), (slot, response.text[:400])
    yield client, env_id, dbs
    import pymongo

    mongo = pymongo.MongoClient(MONGO_URI)
    for database in dbs.values():
        mongo.drop_database(database)
    mongo.close()


def _h(env_id, variant=None):
    headers = {"x-active-env": env_id}
    if variant:
        headers["X-Kehrnel-Variant"] = variant
    return headers


def _patient(pid, family):
    return {"resourceType": "Patient", "id": pid, "gender": "female", "name": [{"family": family}]}


def test_three_fhir_activations_are_listed_and_independent(env):
    client, env_id, dbs = env
    listing = client.get(f"/environments/{env_id}/activations").json()
    text = str(listing)
    for slot in dbs:
        assert slot in text, (slot, text[:500])

    caps = {
        variant: client.get("/api/domains/fhir/capabilities", headers=_h(env_id, variant)).json()
        for variant in (None, "r4-us-core", "r5-research")
    }
    assert caps[None]["fhir_version"] == "R5"
    assert caps["r4-us-core"]["fhir_version"] == "R4"
    assert caps["r5-research"]["fhir_version"] == "R5"
    assert any(p["id"] == "us_core" for p in caps["r4-us-core"].get("profile_packs") or [])


def test_data_is_isolated_per_activation(env):
    client, env_id, dbs = env
    for variant, family in ((None, "Default"), ("r4-us-core", "Uscore"), ("r5-research", "Research")):
        response = client.post(
            "/api/domains/fhir/import",
            headers=_h(env_id, variant),
            json={"resources": [_patient(f"p-{family.lower()}", family)], "validation_level": "base"},
        )
        assert response.status_code == 200, response.text[:400]

    def families(variant):
        bundle = client.post("/api/domains/fhir/search", headers=_h(env_id, variant), json={"fhir_search": "Patient?_count=50"}).json()
        return sorted(entry["resource"]["name"][0]["family"] for entry in bundle.get("entry", []))

    assert families(None) == ["Default"]
    assert families("r4-us-core") == ["Uscore"]
    assert families("r5-research") == ["Research"]

    # ?variant= query form is equivalent to the header
    bundle = client.post(f"/api/domains/fhir/search?variant=r4-us-core", headers=_h(env_id), json={"fhir_search": "Patient?_count=0"}).json()
    assert bundle["total"] == 1

    import pymongo

    mongo = pymongo.MongoClient(MONGO_URI)
    try:
        for slot, database in dbs.items():
            assert mongo[database]["Patient"].count_documents({}) == 1, slot
    finally:
        mongo.close()


def test_unknown_variant_never_falls_back(env):
    client, env_id, _ = env
    response = client.get("/api/domains/fhir/capabilities", headers=_h(env_id, "does-not-exist"))
    assert response.status_code == 404
    response = client.get("/api/domains/fhir/capabilities", headers=_h(env_id, "Bad Variant!"))
    assert response.status_code == 400


def test_slot_must_match_strategy_domain(env):
    client, env_id, _ = env
    body = activation_payload(database="kehrnel_slot_wrong")
    body["domain"] = "openehr:r5"
    response = client.post(f"/environments/{env_id}/activate", json=body)
    assert response.status_code == 400 and "ACTIVATION_DOMAIN_MISMATCH" in response.text


def test_synthetic_job_runs_in_the_requested_slot(env):
    client, env_id, dbs = env
    response = client.post(
        f"/environments/{env_id}/synthetic/jobs",
        json={"domain": "fhir:r4-us-core", "op": "synthetic_generate_batch", "payload": {"resources": {"Patient": 2}, "profile_pack": "us_core", "seed": 3}},
    )
    assert response.status_code in (200, 201, 202), response.text[:400]
    job = response.json().get("job") or response.json()
    assert job.get("domain") == "fhir:r4-us-core", job  # the job is bound to the requested slot
    # Do not leave a background generation running past the test (it outlives TestClient).
    client.post(f"/environments/{env_id}/synthetic/jobs/{job.get('job_id') or job.get('id')}/cancel")
    run = client.post(
        f"/environments/{env_id}/run",
        json={"domain": "fhir:r4-us-core", "op": "synthetic_generate_batch", "payload": {"resources": {"Patient": 2}, "profile_pack": "us_core", "seed": 3}},
    )
    assert run.status_code == 200, run.text[:400]
    import pymongo

    mongo = pymongo.MongoClient(MONGO_URI)
    try:
        assert mongo[dbs["fhir:r4-us-core"]]["Patient"].count_documents({}) >= 2
        assert mongo[dbs["fhir"]]["Patient"].count_documents({}) == 0
    finally:
        mongo.close()
