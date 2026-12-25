"""Agents read acceptance suites, runs and reports through MCP; they never start a run."""
import json
from types import SimpleNamespace

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

from kehrnel.api.mcp.acceptance import acceptance_tools
from kehrnel.api.mcp.routes import router
from kehrnel.engine.core.errors import KehrnelError

SUITE = {"id": "openehr.rest-aql", "version": "1.0.4-2", "name": "openEHR REST API · AQL", "kind": "conformance", "contract_ids": ["openehr.rest", "openehr.aql"], "scenarios": {"total": 83, "required": 40}}
RUN = {
    "run_id": "run-1", "status": "completed", "plan_id": "plan-1", "started_at": "2026-12-25T11:38:02Z", "finished_at": "2026-12-25T11:38:07Z",
    "key": {"suite_id": "openehr.rest-aql", "suite_version": "1.0.4-2", "corpus_digest": "sha256:c", "strategy_id": "openehr.rps_dual", "strategy_name": "openEHR RPS Dual", "strategy_version": "1.4",
            "configuration_release_digest": "sha256:r", "configuration_release_version": 3, "data_store_id": "store-2", "environment_id": "tenant"},
    "summary": {"outcomes": {"passed": 67, "partial": 2, "failed": 10, "unsupported": 4, "blocked": 0, "not_run": 0, "not_applicable": 0}},
    "outcomes": [{"id": "aql-1", "outcome": "passed"}], "manifest": {"host": "secret-host", "database": "secret_db"}, "error": None,
}


class FakeService:
    def __init__(self):
        self.calls = []

    def list_suites(self, env_id, slot):
        self.calls.append(("suites", env_id, slot))
        if slot == "openehr:missing":
            raise KehrnelError(code="ACTIVATION_NOT_FOUND", status=404, message="No activation in that slot.")
        return {"suites": [SUITE]}

    async def list_runs(self, env_id, slot, limit=50, suite_id=None):
        self.calls.append(("runs", env_id, slot, limit, suite_id))
        return {"runs": [RUN]}

    async def report(self, env_id, slot, run_id, fmt="json"):
        self.calls.append(("report", env_id, slot, run_id, fmt))
        if run_id == "run-none":
            raise KehrnelError(code="ACCEPTANCE_RUN_NOT_FOUND", status=404, message="No acceptance run.")
        return {"format": fmt, "content": "# Acceptance report · openEHR REST API · AQL 1.0.4-2\n" if fmt == "markdown" else json.dumps({"run_id": run_id}), "filename": f"acceptance-{run_id}.md"}

    async def plan(self, *args, **kwargs):  # pragma: no cover - must never be reached from MCP
        raise AssertionError("MCP must not plan runs")

    async def start(self, *args, **kwargs):  # pragma: no cover
        raise AssertionError("MCP must not start runs")


@pytest.fixture
def service():
    return FakeService()


@pytest.fixture
def client(monkeypatch, service):
    monkeypatch.setenv("KEHRNEL_AUTH_ENABLED", "true")
    monkeypatch.setenv("KEHRNEL_API_KEY_ENV_SCOPES", json.dumps({"key": ["tenant"]}))
    monkeypatch.delenv("KEHRNEL_MCP_ALLOW_WRITES", raising=False)
    app = FastAPI()
    app.state.acceptance = service
    app.state.strategy_runtime = SimpleNamespace(registry=SimpleNamespace(list_activations=lambda env: {}, get_manifest=lambda _: None))
    app.include_router(router)
    return TestClient(app, headers={"x-api-key": "key", "x-kehrnel-env": "tenant"})


def rpc(client, method, params=None, headers=None):
    return client.post("/mcp", json={"jsonrpc": "2.0", "id": 1, "method": method, "params": params or {}}, headers=headers or {}).json()


def call(client, name, args, headers=None):
    return rpc(client, "tools/call", {"name": name, "arguments": args}, headers)["result"]


def test_the_three_read_only_tools_are_listed_with_read_only_annotations(client):
    tools = {t["name"]: t for t in rpc(client, "tools/list")["result"]["tools"]}
    names = {t["name"] for t in acceptance_tools()}
    assert names == {"acceptance_suites", "acceptance_runs", "acceptance_report"} <= set(tools)
    for name in names:
        assert tools[name]["annotations"] == {"readOnlyHint": True, "destructiveHint": False, "idempotentHint": True, "openWorldHint": False}
        assert "slot" in tools[name]["inputSchema"]["required"]
        assert tools[name]["inputSchema"]["additionalProperties"] is False
    assert "runId" in tools["acceptance_report"]["inputSchema"]["required"]
    assert tools["acceptance_runs"]["inputSchema"]["properties"]["limit"]["maximum"] == 20
    assert "acceptance_suites" in rpc(client, "initialize")["result"]["instructions"]


def test_suites_runs_and_reports_are_read_through_the_service(client, service):
    suites = call(client, "acceptance_suites", {"slot": "openehr"})
    assert suites["structuredContent"] == {"suites": [SUITE]} and suites["isError"] is False

    runs = call(client, "acceptance_runs", {"slot": "openehr", "limit": 5, "suiteId": "openehr.rest-aql"})["structuredContent"]
    assert service.calls[-1] == ("runs", "tenant", "openehr", 5, "openehr.rest-aql")
    row = runs["runs"][0]
    assert row["run_id"] == "run-1" and row["summary"]["outcomes"]["passed"] == 67
    assert "outcomes" not in row and "manifest" not in row, "runs are summaries, never the whole record"
    assert "environment_id" not in row["key"] and row["key"]["corpus_digest"] == "sha256:c"
    assert "never" in runs["startRuns"]

    report = call(client, "acceptance_report", {"slot": "openehr", "runId": "run-1"})["structuredContent"]
    assert report["format"] == "markdown" and report["content"].startswith("# Acceptance report")
    assert service.calls[-1] == ("report", "tenant", "openehr", "run-1", "markdown")
    as_json = call(client, "acceptance_report", {"slot": "openehr", "runId": "run-1", "format": "json"})["structuredContent"]
    assert json.loads(as_json["content"]) == {"run_id": "run-1"}


def test_errors_are_structured_and_scope_is_enforced(client):
    missing = call(client, "acceptance_suites", {"slot": "openehr:missing"})
    assert missing["isError"] is True and missing["structuredContent"]["error"] == "ACTIVATION_NOT_FOUND"
    none = call(client, "acceptance_report", {"slot": "openehr", "runId": "run-none"})
    assert none["structuredContent"]["error"] == "ACCEPTANCE_RUN_NOT_FOUND"
    # A connection pinned to one slot cannot read another slot's evidence.
    other = call(client, "acceptance_runs", {"slot": "openehr"}, headers={"x-kehrnel-strategy": "openehr:ibm"})
    assert other["structuredContent"]["error"] == "INVALID_TOOL_ARGUMENTS" and "slot" in other["structuredContent"]["message"]
    same = call(client, "acceptance_runs", {"slot": "openehr:ibm"}, headers={"x-kehrnel-strategy": "openehr:ibm"})
    assert same["isError"] is False
    bad = rpc(client, "tools/call", {"name": "acceptance_report", "arguments": {"slot": "openehr", "runId": "run 1"}})
    assert bad["error"]["code"] == -32602


def test_without_the_service_the_tools_answer_unavailable(monkeypatch):
    monkeypatch.setenv("KEHRNEL_AUTH_ENABLED", "true")
    monkeypatch.setenv("KEHRNEL_API_KEY_ENV_SCOPES", json.dumps({"key": ["tenant"]}))
    app = FastAPI()
    app.include_router(router)
    client = TestClient(app, headers={"x-api-key": "key", "x-kehrnel-env": "tenant"})
    result = call(client, "acceptance_suites", {"slot": "openehr"})
    assert result["structuredContent"]["error"] == "ACCEPTANCE_UNAVAILABLE"
