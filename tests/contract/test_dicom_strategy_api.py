"""Strategy-scoped HTTP API for dicom.tiered_store (no database required)."""
import pytest
from fastapi.testclient import TestClient

from kehrnel.api.app import create_app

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
