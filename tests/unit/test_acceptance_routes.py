"""The admin acceptance routes produce the envelopes Healthcare Data Lab consumes."""
from __future__ import annotations

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

from kehrnel.api.core.admin.acceptance_routes import router
from kehrnel.engine.core.errors import KehrnelError

SUITE = {"id": "openehr.rest-aql", "version": "1.0.4", "name": "openEHR REST API · AQL", "kind": "conformance", "contract_ids": ["openehr.rest", "openehr.aql"], "contract_name": "openEHR REST API · AQL", "standard": "openEHR REST API 1.0.4 / AQL 1.1.0", "description": None, "scenarios": {"total": 44, "required": 30}}


class FakeService:
    def __init__(self):
        self.calls = []

    def list_suites(self, env_id, slot):
        self.calls.append(("suites", env_id, slot))
        return {"suites": [SUITE]}

    async def plan(self, env_id, slot, body, api_key=None):
        self.calls.append(("plan", env_id, slot, body, api_key))
        if body.get("data_store") == "store-1":
            raise KehrnelError(code="ACCEPTANCE_STORE_REFUSED", status=409, message="Acceptance runs need a test sandbox.", details={"data_store": "store-1"})
        return {"plan": {"plan_id": "plan-1", "suite_id": body["suite_id"], "data_store": {"id": body["data_store"], "database": "acceptance_db", "purpose": "test"}, "scenarios": {"total": 44, "required": 30, "optional": 14}, "will_not_run": []}}

    async def start(self, env_id, slot, plan_id, api_key=None):
        self.calls.append(("start", plan_id, api_key))
        if plan_id != "plan-1":
            raise KehrnelError(code="ACCEPTANCE_PLAN_EXPIRED", status=409, message="Plan the run again.")
        return {"run": {"run_id": "run-1", "status": "queued", "phases": []}}

    async def get_run(self, env_id, slot, run_id):
        if run_id != "run-1":
            raise KehrnelError(code="ACCEPTANCE_RUN_NOT_FOUND", status=404, message="no")
        return {"run": {"run_id": "run-1", "status": "completed", "outcomes": [], "summary": {}}}

    async def list_runs(self, env_id, slot, limit=50, suite_id=None):
        self.calls.append(("runs", limit, suite_id))
        return {"runs": []}

    async def cancel(self, env_id, slot, run_id):
        return {"run": {"run_id": run_id, "status": "running"}, "cancelled": True}

    async def report(self, env_id, slot, run_id, fmt="json"):
        return {"format": fmt, "content": "# Acceptance report", "filename": f"acceptance-{run_id}.{'md' if fmt == 'markdown' else 'json'}"}

    async def compare(self, env_id, run_ids):
        if "run-2" in run_ids:
            raise KehrnelError(code="RUNS_NOT_COMPARABLE", status=409, message="Runs differ in corpus_digest.", details={"differs": ["corpus_digest"]})
        return {"comparison": {"runs": run_ids, "changed": [], "unchanged": 44}}


@pytest.fixture
def client(monkeypatch):
    monkeypatch.setenv("KEHRNEL_AUTH_ENABLED", "false")
    monkeypatch.delenv("KEHRNEL_API_KEY_ENV_SCOPES", raising=False)
    app = FastAPI()
    app.include_router(router)
    app.state.acceptance = FakeService()
    return TestClient(app), app.state.acceptance


BASE = "/environments/env-1/activations/openehr:rps_dual/acceptance"


def test_suites_plan_and_start(client):
    http, service = client
    assert http.get(f"{BASE}/suites").json() == {"suites": [SUITE]}
    refused = http.post(f"{BASE}/plan", json={"suite_id": "openehr.rest-aql", "data_store": "store-1"})
    assert refused.status_code == 409 and refused.json()["error"]["code"] == "ACCEPTANCE_STORE_REFUSED"
    planned = http.post(f"{BASE}/plan", json={"suite_id": "openehr.rest-aql", "data_store": "store-2", "corpus": {"seed": 5}}, headers={"x-api-key": "k"})
    assert planned.status_code == 200 and planned.json()["plan"]["plan_id"] == "plan-1"
    assert service.calls[-1][3]["corpus"] == {"seed": 5} and service.calls[-1][4] == "k"
    started = http.post(f"{BASE}/runs", json={"plan_id": "plan-1"})
    assert started.status_code == 202 and started.json()["run"]["status"] == "queued"
    expired = http.post(f"{BASE}/runs", json={"plan_id": "old"})
    assert expired.status_code == 409 and expired.json()["error"]["code"] == "ACCEPTANCE_PLAN_EXPIRED"


def test_runs_report_cancel_and_compare(client):
    http, service = client
    assert http.get(f"{BASE}/runs?limit=5&suite_id=openehr.rest-aql").json() == {"runs": []}
    assert service.calls[-1] == ("runs", 5, "openehr.rest-aql")
    assert http.get(f"{BASE}/runs/run-1").json()["run"]["status"] == "completed"
    assert http.get(f"{BASE}/runs/run-9").status_code == 404
    assert http.post(f"{BASE}/runs/run-1/cancel").json()["cancelled"] is True
    report = http.get(f"{BASE}/runs/run-1/report?format=markdown").json()
    assert report == {"format": "markdown", "content": "# Acceptance report", "filename": "acceptance-run-1.md"}
    assert http.get(f"{BASE}/runs/run-1/report?format=pdf").status_code == 422
    assert http.get("/environments/env-1/acceptance/compare?runs=run-1,run-3").json()["comparison"]["unchanged"] == 44
    clash = http.get("/environments/env-1/acceptance/compare?runs=run-1,run-2")
    assert clash.status_code == 409 and clash.json()["error"]["details"] == {"differs": ["corpus_digest"]}


def test_health_advertises_the_capability():
    import asyncio

    from kehrnel.api.core.admin.routes import health

    payload = asyncio.run(health())
    assert "acceptance" in payload["capabilities"]
