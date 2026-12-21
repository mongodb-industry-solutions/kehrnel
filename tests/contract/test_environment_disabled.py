"""A disabled environment (metadata.status == "disabled") cannot be used until it is enabled."""
from fastapi.testclient import TestClient

from kehrnel.api.app import create_app


def test_disabled_environment_refuses_runtime_use_until_enabled(tmp_path):
    client = TestClient(create_app(str(tmp_path / "reg.json")))
    created = client.post("/environments", json={"env_id": "env-off", "name": "Off", "metadata": {"status": "disabled"}})
    assert created.status_code == 200, created.text

    run = client.post("/environments/env-off/run", json={"domain": "fhir", "op": "fhir_capabilities", "payload": {}})
    assert run.status_code == 423, run.text
    assert "ENVIRONMENT_DISABLED" in run.text

    fhir = client.get("/api/domains/fhir/capabilities?env_id=env-off")
    assert fhir.status_code == 423, fhir.text
    assert "disabled" in fhir.text

    activate = client.post("/environments/env-off/activate", json={"strategy_id": "fhir.resource_store", "domain": "fhir"})
    assert activate.status_code == 423, activate.text

    # Admin endpoints stay available so the environment can be enabled again (or deleted).
    assert client.get("/environments/env-off").status_code == 200
    enabled = client.patch("/environments/env-off", json={"metadata": {"status": "active"}})
    assert enabled.status_code == 200, enabled.text
    after = client.post("/environments/env-off/run", json={"domain": "fhir", "op": "fhir_capabilities", "payload": {}})
    assert after.status_code != 423, after.text
