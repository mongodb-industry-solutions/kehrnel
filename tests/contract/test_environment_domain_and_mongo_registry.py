"""Domain-scoped environments and the MongoDB-backed activation registry."""

from __future__ import annotations

import json
import os
import uuid

import pytest

from kehrnel.engine.core.environment import EnvironmentRecord

MONGO_URI = os.getenv("FHIR_TEST_MONGODB_URI") or os.getenv("MONGODB_URI")


def test_environment_domain_rules():
    open_env = EnvironmentRecord(env_id="a")
    assert open_env.allows_domain("openehr") and open_env.allows_domain("fhir")
    fhir_env = EnvironmentRecord(env_id="b", domain="fhir")
    assert fhir_env.allows_domain("fhir") and fhir_env.allows_domain("fhir:r4-us-core")
    assert fhir_env.allows_domain("snomedct")  # supporting terminology by default
    assert not fhir_env.allows_domain("openehr")
    strict = EnvironmentRecord(env_id="c", domain="fhir", supporting_domains=["none"])
    assert not strict.allows_domain("snomedct")


@pytest.mark.skipif(not MONGO_URI, reason="FHIR_TEST_MONGODB_URI not set")
def test_mongo_registry_round_trip_and_file_import(tmp_path):
    import pymongo

    from kehrnel.engine.core.activation import EnvironmentActivation
    from kehrnel.persistence.registry_mongo import MongoActivationRegistry

    database = f"kehrnel_registry_test_{uuid.uuid4().hex[:6]}"
    legacy = tmp_path / "reg.json"
    legacy.write_text(json.dumps({
        "environments": {"env-old": {"env_id": "env-old", "name": "Old", "metadata": {}}},
        "activations": {"env-old": {"fhir": {"env_id": "env-old", "domain": "fhir", "strategy_id": "fhir.resource_store", "version": "1", "config": {"database": "x"}, "bindings": {}}}},
        "history": {},
    }), encoding="utf-8")
    client = pymongo.MongoClient(MONGO_URI)
    try:
        reg = MongoActivationRegistry(MONGO_URI, database, import_from=legacy)
        assert reg.get_activation("env-old", "fhir").strategy_id == "fhir.resource_store"
        assert client[database].activations.count_documents({}) == 1

        reg.upsert_environment(EnvironmentRecord(env_id="env-fhir", name="FHIR env", domain="fhir"))
        for slot in ("fhir", "fhir:r4-us-core"):
            reg.activate(EnvironmentActivation(env_id="env-fhir", domain=slot, strategy_id="fhir.resource_store", version="1", config={"database": slot.replace(":", "_")}, bindings={}))
        reg.deactivate("env-old", "fhir")

        reloaded = MongoActivationRegistry(MONGO_URI, database, import_from=legacy)  # no re-import: not empty
        assert reloaded.get_environment("env-fhir").domain == "fhir"
        assert set(reloaded.list_activations("env-fhir")) == {"fhir", "fhir:r4-us-core"}
        assert reloaded.get_activation("env-old", "fhir") is None
        assert client[database].activations.count_documents({"env_id": "env-fhir"}) == 2
        assert client[database].environments.find_one({"_id": "env-fhir"})["domain"] == "fhir"
    finally:
        client.drop_database(database)
        client.close()


@pytest.mark.skipif(not MONGO_URI, reason="FHIR_TEST_MONGODB_URI not set")
def test_activation_outside_environment_domain_is_refused(tmp_path, monkeypatch):
    os.environ.setdefault("MONGODB_URI", MONGO_URI)
    from tests.contract.resource_store.contract_helpers import activation_payload, make_test_client

    client = make_test_client(tmp_path, monkeypatch)
    created = client.post("/environments", json={"env_id": "env-openehr", "name": "openEHR", "domain": "openehr"})
    assert created.status_code in (200, 201), created.text[:300]
    assert created.json()["environment"]["domain"] == "openehr"
    response = client.post("/environments/env-openehr/activate", json=activation_payload(database="kehrnel_domain_guard"))
    assert response.status_code == 409 and "ENVIRONMENT_DOMAIN_MISMATCH" in response.text

    client.post("/environments", json={"env_id": "env-fhir", "name": "FHIR", "domain": "fhir"})
    ok = client.post("/environments/env-fhir/activate", json=activation_payload(database="kehrnel_domain_guard"))
    assert ok.status_code in (200, 201), ok.text[:300]
    pymongo = pytest.importorskip("pymongo")
    pymongo.MongoClient(MONGO_URI).drop_database("kehrnel_domain_guard")


def test_domain_workspaces_allow_listed_domains_only():
    env = EnvironmentRecord(env_id="dev", domains=["fhir", "snomedct"])
    assert env.allows_domain("fhir") and env.allows_domain("fhir:r4-us-core") and env.allows_domain("snomedct")
    assert not env.allows_domain("openehr")
    # the list replaces the former single-domain lock
    assert EnvironmentRecord(env_id="x", domain="fhir", domains=["openehr"]).allows_domain("openehr")


def test_terminology_slot_follows_fhir_workspace_link():
    from types import SimpleNamespace

    from kehrnel.api.domains.fhir.terminology_cohort import terminology_slot
    from kehrnel.engine.core.errors import KehrnelError

    def runtime(metadata):
        record = EnvironmentRecord(env_id="dev", metadata=metadata)
        return SimpleNamespace(registry=SimpleNamespace(get_environment=lambda env_id: record))

    assert terminology_slot(runtime({}), "dev") == "snomedct"  # historical default
    assert terminology_slot(runtime({"terminology": {"fhir": "snomedct:intl"}}), "dev") == "snomedct:intl"
    with pytest.raises(KehrnelError) as exc:
        terminology_slot(runtime({"terminology": {"fhir": ""}}), "dev")
    assert exc.value.code == "TERMINOLOGY_NOT_LINKED"


@pytest.mark.skipif(not MONGO_URI, reason="FHIR_TEST_MONGODB_URI not set")
def test_environment_domains_via_api(tmp_path, monkeypatch):
    os.environ.setdefault("MONGODB_URI", MONGO_URI)
    from tests.contract.resource_store.contract_helpers import activation_payload, make_test_client

    client = make_test_client(tmp_path, monkeypatch)
    created = client.post("/environments", json={"env_id": "env-dev", "name": "Dev", "domains": ["snomedct"]})
    assert created.json()["environment"]["domains"] == ["snomedct"]
    refused = client.post("/environments/env-dev/activate", json=activation_payload(database="kehrnel_ws_guard"))
    assert refused.status_code == 409 and "ENVIRONMENT_DOMAIN_MISMATCH" in refused.text
    client.patch("/environments/env-dev", json={"domains": ["snomedct", "fhir"]})
    ok = client.post("/environments/env-dev/activate", json=activation_payload(database="kehrnel_ws_guard"))
    assert ok.status_code in (200, 201), ok.text[:300]
    blocked = client.patch("/environments/env-dev", json={"domains": ["snomedct"]})
    assert blocked.status_code == 409 and "ENVIRONMENT_DOMAIN_CHANGE_BLOCKED" in blocked.text
    pytest.importorskip("pymongo").MongoClient(MONGO_URI).drop_database("kehrnel_ws_guard")
