"""Strategy-scoped HTTP API for dicom.tiered_store (no database required)."""
import pytest
from fastapi.testclient import TestClient

from kehrnel.api.app import create_app
from tests.helpers.ready_store import mark_fixture_store_ready

BASE = "/api/strategies/dicom/tiered_store"
HEADERS = {"x-active-env": "dicom-api"}


@pytest.fixture
def client(tmp_path):
    client = TestClient(create_app(str(tmp_path / "registry.json")))
    response = client.post("/v1/environments/dicom-api/activate", json={
        "domain": "dicom", "strategy_id": "dicom.tiered_store", "version": "0.5.0",
        "config": {"database": "dicom_api_contract"}, "bindings": {}, "allow_plaintext_bindings": True,
    })
    assert response.status_code == 200, response.text
    mark_fixture_store_ready(client.app.state.strategy_runtime, "dicom-api", "dicom")
    return client


def test_discovery_routes(client):
    assert client.get(BASE + "/capabilities", headers=HEADERS).status_code == 200
    catalog = client.get(BASE + "/rules/catalog", headers=HEADERS)
    assert catalog.status_code == 200 and len(catalog.json()["profiles"]) == 11
    assert client.get(BASE + "/query/catalog", headers=HEADERS).status_code == 200


def test_synthetic_route_uses_domain_headers(client):
    response = client.post(BASE + "/synthetic", headers=HEADERS,
                           json={"instances": 2, "modalities": ["PT", "SR"]})
    assert response.status_code == 200, response.text
    body = response.json()
    assert body["generatorVersion"] == "2.0.0" and len(body["instances"]) == 4
    pet = body["instances"][0]["header"]
    assert pet["00080016"]["Value"] == ["1.2.840.10008.5.1.4.1.1.128"] and "00540016" in pet


def test_invalid_payload_and_unknown_action(client):
    assert client.post(BASE + "/synthetic", headers=HEADERS, json={"instances": 1000}).status_code >= 400
    assert client.post(BASE + "/metadata/nope", headers=HEADERS, json={}).status_code == 404


def test_requires_an_environment(client):
    assert client.get(BASE + "/capabilities").status_code == 400


def test_routes_are_mounted_under_v1(client):
    assert client.get("/v1" + BASE + "/capabilities", headers=HEADERS).status_code == 200


def test_openapi_request_bodies_are_the_manifest_input_schemas(client):
    import json
    from pathlib import Path
    from kehrnel.engine.strategies.dicom import tiered_store
    ops = {op["name"]: op for op in json.loads(
        (Path(tiered_store.__file__).parent / "manifest.json").read_text())["ops"]}
    doc = client.get("/openapi/strategies/dicom/tiered_store.json").json()
    posts = {path: item["post"] for path, item in doc["paths"].items()
             if path.startswith(BASE) and "post" in item}
    assert len(posts) == 21
    for path, operation in posts.items():
        schema = operation["requestBody"]["content"]["application/json"]["schema"]
        name = operation["operationId"].split("_api_")[0]
        expected = ops[name]["input_schema"]
        assert {k: v for k, v in schema.items() if k != "title"} == expected, path


def test_metadata_actions_are_individual_routes(client):
    response = client.post(BASE + "/metadata/search-plan", headers=HEADERS, json={})
    assert response.status_code != 404
