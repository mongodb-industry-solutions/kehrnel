import json
from types import SimpleNamespace
from concurrent.futures import ThreadPoolExecutor
import pytest
from fastapi import FastAPI, Request, HTTPException
from fastapi.testclient import TestClient
from kehrnel.api.mcp.routes import router
from kehrnel.api.mcp.execution import READ_OPS
from kehrnel.api.mcp.openehr import openehr_tools
from kehrnel.api.mcp.acceptance import acceptance_tools

@pytest.fixture
def client(monkeypatch):
    monkeypatch.setenv("KEHRNEL_AUTH_ENABLED", "true")
    monkeypatch.setenv("KEHRNEL_API_KEY_ENV_SCOPES", json.dumps({"key": ["tenant"]}))
    monkeypatch.setenv("KEHRNEL_MCP_ALLOW_WRITES", "true")
    activation = lambda strategy: SimpleNamespace(strategy_id=strategy, version="1", activation_id="a", manifest_digest="sha256:test", data_stores=[{"id": "store-1"}, {"id": "store-2"}])
    manifests = {
        "openehr.rps_dual": SimpleNamespace(version="1", ops=[], capabilities=["query"]),
        "openehr.analytics": SimpleNamespace(version="1", ops=[SimpleNamespace(name="analytics_query", input_schema={"type": "object", "properties": {"query": {"type": "object"}}, "additionalProperties": False}), SimpleNamespace(name="analytics_ingest", input_schema={"type": "object"})], capabilities=[]),
    }
    app = FastAPI()
    app.state.strategy_runtime = SimpleNamespace(registry=SimpleNamespace(
        list_activations=lambda env: {"openehr:rps": activation("openehr.rps_dual"), "openehr:analytics": activation("openehr.analytics")},
        get_manifest=lambda sid: manifests[sid]))
    @app.post("/environments/{env_id}/run", include_in_schema=False)
    async def run(env_id: str, request: Request):
        return {"env": env_id, "slot": request.headers.get("x-kehrnel-strategy"), "store": request.headers.get("x-kehrnel-data-store"), "body": await request.json(), "keyForwarded": request.headers.get("x-api-key") == "key"}
    @app.post("/environments/{env_id}/activations/{slot}/data-stores/{store_id}/setup")
    async def setup(env_id: str, slot: str, store_id: str, request: Request):
        return {"env": env_id, "slot": slot, "store": store_id, "body": await request.json()}
    @app.post("/environments/{env_id}/denied")
    async def denied(env_id: str):
        raise HTTPException(403, "API permission refused")
    @app.post("/api/raw")
    async def raw(request: Request):
        return {"body": (await request.body()).decode(), "contentType": request.headers.get("content-type"), "ifMatch": request.headers.get("if-match"), "principal": request.headers.get("x-hdl-principal")}
    @app.get("/environments/{env_id}/large")
    async def large(env_id: str): return {"text": "x" * 70000}
    app.include_router(router)
    return TestClient(app, headers={"x-api-key": "key", "x-kehrnel-env": "tenant"})

def rpc(client, method, params=None, headers=None):
    return client.post("/mcp", json={"jsonrpc": "2.0", "id": 1, "method": method, "params": params or {}}, headers=headers or {}).json()

def call(client, name, args, headers=None):
    return rpc(client, "tools/call", {"name": name, "arguments": args}, headers)

def test_read_queries_use_exact_slot_store_and_existing_api(client):
    result = call(client, "kehrnel_read_operation", {"slot": "openehr:analytics", "dataStore": "store-2", "operation": "analytics_query", "payload": {"query": {}}})["result"]
    assert not result["isError"]
    output = result["structuredContent"]
    assert output["result"]["slot"] == "openehr:analytics"
    assert output["result"]["store"] == "store-2"
    assert output["result"]["env"] == "tenant" and output["result"]["keyForwarded"]
    assert output["citation"]["strategyId"] == "openehr.analytics"
    result = call(client, "kehrnel_read_operation", {"slot": "openehr:rps", "dataStore": "store-1", "operation": "compile_query", "payload": {"aql": "SELECT e/ehr_id/value FROM EHR e"}})["result"]
    assert not result["isError"]

@pytest.mark.parametrize("change", [{"slot": "openehr:missing"}, {"dataStore": "store-9"}, {"operation": "analytics_ingest"}, {"payload": {"environment_id": "elsewhere"}}, {"payload": {"query": {}, "data_store": "store-2"}}, {"payload": {"unexpected": True}}])
def test_invalid_read_scope_operations_and_payloads_fail(client, change):
    args = {"slot": "openehr:analytics", "dataStore": "store-1", "operation": "analytics_query", "payload": {"query": {}}, **change}
    assert call(client, "kehrnel_read_operation", args)["result"]["isError"]

def test_header_context_cannot_be_overridden(client):
    args = {"slot": "openehr:analytics", "dataStore": "store-1", "operation": "analytics_query"}
    assert call(client, "kehrnel_read_operation", args, {"x-kehrnel-strategy": "openehr:rps"})["result"]["isError"]
    assert call(client, "kehrnel_read_operation", args, {"x-kehrnel-data-store": "store-2"})["result"]["isError"]

def test_hdl_cannot_list_or_call_write_tools_even_when_native_enabled(client):
    headers = {"x-hdl-access": "read-only"}
    tools = rpc(client, "tools/list", headers=headers)["result"]["tools"]
    assert all(tool["annotations"]["readOnlyHint"] for tool in tools)
    assert "error" in call(client, "kehrnel_run_operation", {"slot": "openehr:analytics", "dataStore": "store-1", "operation": "analytics_ingest"}, headers)
    assert "error" in call(client, "kehrnel_api_request", {"method": "DELETE", "path": "/environments/{env_id}"}, headers)

def test_native_api_bridge_covers_setup_without_reimplementing_it(client):
    args = {"method": "POST", "path": "/environments/{env_id}/activations/{slot}/data-stores/{store_id}/setup", "slot": "openehr:analytics", "dataStore": "store-1", "pathParameters": {"slot": "openehr:analytics", "store_id": "store-1"}, "body": {"step": "verify"}}
    result = call(client, "kehrnel_api_request", args)["result"]
    assert not result["isError"]
    assert result["structuredContent"]["result"]["body"] == {"step": "verify"}
    args["pathParameters"]["env_id"] = "another-tenant"
    assert call(client, "kehrnel_api_request", args)["result"]["isError"]

@pytest.mark.parametrize("args", [
    {"method": "POST", "path": "https://attacker.test/"},
    {"method": "POST", "path": "/mcp"},
    {"method": "POST", "path": "/environments/{env_id}/run", "query": {"environment": "other"}},
    {"method": "POST", "path": "/environments/{env_id}/run", "body": {"environment_id": "other"}},
    {"method": "POST", "path": "/environments/{env_id}/run", "requestHeaders": {"x-api-key": "replacement"}},
])
def test_api_bridge_rejects_url_recursion_cross_tenant_and_header_injection(client, args):
    result = call(client, "kehrnel_api_request", args)
    assert "error" in result or result["result"]["isError"]

def test_catalog_includes_hidden_runtime_routes_and_paginates(client):
    first = call(client, "kehrnel_api_catalog", {"limit": 1})["result"]["structuredContent"]
    assert first["nextOffset"] == 1
    exact = call(client, "kehrnel_api_catalog", {"path": "/environments/{env_id}/run"})["result"]["structuredContent"]
    assert exact["routes"][0]["methods"] == ["POST"]

def test_output_is_bounded(client):
    output = call(client, "kehrnel_api_request", {"method": "GET", "path": "/environments/{env_id}/large"})["result"]
    assert output["isError"] and output["structuredContent"]["error"] == "RESULT_TOO_LARGE"

def test_concurrent_requests_do_not_change_each_others_context(client):
    def invoke(store):
        return call(client, "kehrnel_read_operation", {"slot": "openehr:analytics", "dataStore": store, "operation": "analytics_query"})["result"]["structuredContent"]["result"]["store"]
    with ThreadPoolExecutor(max_workers=2) as pool:
        assert list(pool.map(invoke, ["store-1", "store-2"])) == ["store-1", "store-2"]

def test_every_reviewed_read_operation_exists_in_its_published_manifest():
    from pathlib import Path
    root = Path(__file__).resolve().parents[2] / "src/kehrnel/engine/strategies"
    manifests = {}
    for path in root.rglob("manifest.json"):
        manifest = json.loads(path.read_text())
        if manifest.get("id"): manifests[manifest["id"]] = manifest
    for strategy, operations in READ_OPS.items():
        assert operations <= {op["name"] for op in manifests[strategy]["ops"]}


def test_native_tools_require_explicit_server_enablement(client, monkeypatch):
    monkeypatch.delenv("KEHRNEL_MCP_ALLOW_WRITES")
    names = {tool["name"] for tool in rpc(client, "tools/list")["result"]["tools"]}
    assert names == {"kehrnel_list_activations", "kehrnel_describe_strategy", "kehrnel_api_catalog", "kehrnel_read_operation", "kehrnel_search_documentation", "kehrnel_read_documentation", "kehrnel_strategy_contract"} | {tool["name"] for tool in openehr_tools()} | {tool["name"] for tool in acceptance_tools()}
    assert "error" in call(client, "kehrnel_api_request", {"method": "POST", "path": "/environments/{env_id}/denied"})


def test_api_permission_failure_is_returned_as_a_tool_error(client):
    result = call(client, "kehrnel_api_request", {"method": "POST", "path": "/environments/{env_id}/denied"})["result"]
    assert result["isError"]
    assert result["structuredContent"]["status"] == 403
    assert result["structuredContent"]["result"]["detail"] == "API permission refused"


def test_native_bridge_preserves_raw_upload_conditional_header_and_identity(client):
    import base64
    args = {"method": "POST", "path": "/api/raw", "bodyBase64": base64.b64encode(b"<template/>").decode(), "contentType": "application/xml", "requestHeaders": {"if-match": '"v1"'}}
    result = call(client, "kehrnel_api_request", args, {"x-hdl-principal": "user-123"})["result"]
    assert not result["isError"]
    assert result["structuredContent"]["result"] == {"body": "<template/>", "contentType": "application/xml", "ifMatch": '"v1"', "principal": "user-123"}


def test_native_bridge_cannot_address_default_slot_under_named_slot_header(client):
    args = {"method": "POST", "path": "/environments/{env_id}/activations/{slot}/data-stores/{store_id}/setup", "slot": "openehr:analytics", "dataStore": "store-1", "pathParameters": {"slot": "openehr", "store_id": "store-1"}, "body": {"step": "verify"}}
    assert call(client, "kehrnel_api_request", args)["result"]["isError"]
