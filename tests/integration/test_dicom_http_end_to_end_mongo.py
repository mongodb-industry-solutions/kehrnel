"""End to end over HTTP: activate, ingest synthetic data, read it back through DICOMweb.

Opt-in: set KEHRNEL_DICOM_TEST_MONGODB_URI to a disposable localhost MongoDB.
"""
import os
import uuid
from urllib.parse import urlparse

import pytest
from fastapi.testclient import TestClient
from pymongo import MongoClient

from kehrnel.api.app import create_app

STRATEGY = "/api/strategies/dicom/tiered_store"
WEB = "/api/domains/dicom/dicomweb"
HEADERS = {"x-active-env": "dicom-e2e"}


@pytest.fixture
def client(tmp_path):
    uri = os.environ.get("KEHRNEL_DICOM_TEST_MONGODB_URI")
    if not uri:
        pytest.skip("Set KEHRNEL_DICOM_TEST_MONGODB_URI to a disposable localhost MongoDB.")
    assert urlparse(uri).hostname in {"localhost", "127.0.0.1", "::1"}
    database = "kehrnel_dicom_e2e_" + uuid.uuid4().hex
    with TestClient(create_app(str(tmp_path / "registry.json"))) as client:
        response = client.post("/v1/environments/dicom-e2e/activate", json={
            "domain": "dicom", "strategy_id": "dicom.tiered_store", "version": "0.5.0",
            "config": {"database": database},
            "bindings": {"db": {"provider": "mongodb", "uri": uri, "database": database}},
            "allow_plaintext_bindings": True,
        })
        assert response.status_code == 200, response.text
        try:
            yield client
        finally:
            MongoClient(uri).drop_database(database)


def test_ingest_then_qido_and_wado(client):
    generated = client.post(STRATEGY + "/synthetic", headers=HEADERS,
                            json={"instances": 3, "modalities": ["CT", "MG"], "day": "2026-05-04"}).json()
    for batch in ({"studies": generated["studies"]}, {"instances": generated["instances"]}):
        response = client.post(STRATEGY + "/ingest", headers=HEADERS, json=batch)
        assert response.status_code == 200, response.text

    studies = client.get(WEB + "/studies", headers=HEADERS, params={"StudyDate": "20260504"})
    assert studies.status_code == 200, studies.text
    assert sorted(s["00080061"]["Value"][0] for s in studies.json()) == ["CT", "MG"]

    study = "2.25.1002"
    instances = client.get(f"{WEB}/studies/{study}/instances", headers=HEADERS,
                           params={"includefield": "ImageLaterality,ViewPosition"})
    assert instances.status_code == 200, instances.text
    first = instances.json()[0]
    assert first["00080016"]["Value"] == ["1.2.840.10008.5.1.4.1.1.1.2"]
    assert "00200062" in first and "00185101" in first

    metadata = client.get(f"{WEB}/studies/{study}/metadata", headers=HEADERS)
    assert metadata.status_code == 200 and len(metadata.json()) == 3

    objects = client.get(f"{WEB}/studies/{study}", headers=HEADERS)
    assert objects.status_code == 404 and "metadata only" in objects.json()["error"]
