"""DICOM configuration releases end to end: factory, release, pinned data store.

Opt-in: set KEHRNEL_DICOM_TEST_MONGODB_URI to a disposable localhost MongoDB.
"""
import os
import uuid
from urllib.parse import urlparse

import pytest
from fastapi.testclient import TestClient
from pymongo import MongoClient

from kehrnel.api.app import create_app

ENV = "dicom-release"
STRATEGY = "/api/strategies/dicom/tiered_store"
WEB = "/api/domains/dicom/dicomweb"
ADMIN = f"/v1/environments/{ENV}/activations/dicom"


@pytest.fixture
def setup(tmp_path):
    uri = os.environ.get("KEHRNEL_DICOM_TEST_MONGODB_URI")
    if not uri:
        pytest.skip("Set KEHRNEL_DICOM_TEST_MONGODB_URI to a disposable localhost MongoDB.")
    assert urlparse(uri).hostname in {"localhost", "127.0.0.1", "::1"}
    base = "kehrnel_dicom_rel_" + uuid.uuid4().hex[:12]
    names = {"store1": base, "factory": base + "_factory", "store2": base + "_s2"}
    mongo = MongoClient(uri)
    with TestClient(create_app(str(tmp_path / "registry.json"))) as client:

        def activate(config=None):
            response = client.post(f"/v1/environments/{ENV}/activate", json={
                "domain": "dicom", "strategy_id": "dicom.tiered_store", "version": "0.5.0",
                "config": {"database": names["store1"], **(config or {})},
                "bindings": {"db": {"provider": "mongodb", "uri": uri, "database": names["store1"]}},
                "allow_plaintext_bindings": True,
            })
            assert response.status_code == 200, response.text
            return response.json()["activation"]

        try:
            yield client, mongo, names, activate
        finally:
            # Exactly the databases this fixture named.
            for name in names.values():
                mongo.drop_database(name)
            mongo.close()


def _headers(store):
    return {"x-kehrnel-env": ENV, "x-kehrnel-data-store": store}


def test_release_pins_a_store_and_data_follows_the_selected_store(setup):
    client, mongo, names, activate = setup
    activation = activate()
    assert activation["factory_database"] == names["factory"]

    compiled = client.post(ADMIN + "/releases", json={"note": "first DICOM release"}).json()
    assert compiled["ok"] and compiled["created"], compiled
    v1 = compiled["release"]
    assert v1["version"] == 1
    assert v1["contributions"] == ["metadataProfile", "metadataRegistryDigest", "projectionVersion", "ruleProfiles"]
    stored = mongo[names["factory"]]["_kehrnel_config_releases"].find_one({"_id": v1["digest"]})
    assert "database" not in stored["config"]
    assert "dicom_studies" in stored["plan"]["indexes"]

    store = client.post(ADMIN + "/data-stores", json={"database": names["store2"], "id": "store-2"}).json()
    assert store["ok"], store
    pinned = client.post(ADMIN + "/data-stores/store-2/pin", json={"release": v1["digest"]}).json()
    assert pinned["ok"] and pinned["changed"] and pinned["manifestCurrent"], pinned
    pin = mongo[names["store2"]]["_kehrnel_release"].find_one({"_id": "pin"})
    assert pin["release"] == v1["digest"]

    generated = client.post(STRATEGY + "/synthetic", headers=_headers("store-2"),
                            json={"instances": 2, "modalities": ["CT"], "day": "2026-05-04"}).json()
    for batch in ({"studies": generated["studies"]}, {"instances": generated["instances"]}):
        response = client.post(STRATEGY + "/ingest", headers=_headers("store-2"), json=batch)
        assert response.status_code == 200, response.text
    on_store_2 = client.get(WEB + "/studies", headers=_headers("store-2"), params={"StudyDate": "20260504"})
    on_store_1 = client.get(WEB + "/studies", headers=_headers("store-1"), params={"StudyDate": "20260504"})
    assert on_store_2.status_code == 200 and len(on_store_2.json()) == 1, on_store_2.text
    assert on_store_1.status_code in (200, 204) and not (on_store_1.content and on_store_1.json())
    assert mongo[names["store2"]]["dicom_studies"].count_documents({}) == 1
    assert mongo[names["factory"]].list_collection_names() == ["_kehrnel_config_releases"], "the factory holds no data"

    # A changed configuration becomes release 2; store-2 stays on release 1 until it is pinned.
    activate({"query": {"default_limit": 25, "max_limit": 200}})
    v2 = client.post(ADMIN + "/releases", json={}).json()["release"]
    assert (v2["version"], v2["parent"]) == (2, v1["digest"])
    listed = client.get(ADMIN + "/releases").json()
    assert [(r["version"], r["pinnedBy"]) for r in listed["releases"]] == [(2, []), (1, ["store-2"])]
    detail = client.get(ADMIN + "/releases/" + v2["digest"]).json()["release"]
    assert detail["config"]["query"]["default_limit"] == 25
