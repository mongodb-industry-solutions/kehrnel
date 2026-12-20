import importlib.util
import json
from pathlib import Path
import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient
from kehrnel.api.mcp.routes import router
from kehrnel.api.mcp.documentation import bundle, documentation_call, resources, STRATEGIES

ROOT = Path(__file__).resolve().parents[2]

@pytest.fixture
def client(monkeypatch):
    monkeypatch.setenv("KEHRNEL_AUTH_ENABLED", "true")
    monkeypatch.setenv("KEHRNEL_API_KEY_ENV_SCOPES", json.dumps({"docs-key": ["tenant"]}))
    app = FastAPI(); app.include_router(router)  # Deliberately no activation/runtime.
    return TestClient(app, headers={"x-api-key": "docs-key", "x-kehrnel-env": "tenant"})

def rpc(client, method, params=None, headers=None):
    return client.post("/mcp", json={"jsonrpc": "2.0", "id": 1, "method": method, "params": params or {}}, headers=headers or {})

def tool(client, name, args):
    return rpc(client, "tools/call", {"name": name, "arguments": args}).json()["result"]

def test_packaged_bundle_matches_current_docs_and_only_four_contracts():
    spec = importlib.util.spec_from_file_location("docs_generator", ROOT / "scripts/generate_mcp_documentation.py")
    module = importlib.util.module_from_spec(spec); spec.loader.exec_module(module)
    assert module.generate(check=True) == bundle()
    assert set(bundle()["contracts"]) == set(STRATEGIES)
    assert {doc["strategyId"] for doc in bundle()["documents"] if doc["strategyId"]} == set(STRATEGIES)
    for doc in bundle()["documents"]:
        assert doc["text"] == (ROOT / doc["source"]).read_text()

@pytest.mark.parametrize("strategy", STRATEGIES)
def test_entire_configuration_defaults_storage_and_operation_schemas_are_accessible(client, strategy):
    expected = bundle()["contracts"][strategy]
    for section in ("schema", "defaults", "spec"):
        result = tool(client, "kehrnel_strategy_contract", {"strategyId": strategy, "section": section})
        assert not result["isError"]
        assert result["structuredContent"]["value"] == expected[section]
    offset, names = 0, []
    while offset is not None:
        result = tool(client, "kehrnel_strategy_contract", {"strategyId": strategy, "section": "operations", "offset": offset, "limit": 3})["structuredContent"]["value"]
        names += [op["name"] for op in result["operations"]]; offset = result["nextOffset"]
    assert names == [op["name"] for op in expected["manifest"]["ops"]]
    for operation in expected["manifest"]["ops"]:
        result = tool(client, "kehrnel_strategy_contract", {"strategyId": strategy, "section": "operation", "operation": operation["name"]})
        assert not result["isError"]
        assert result["structuredContent"]["value"] == operation


def test_search_and_read_can_reconstruct_a_whole_guide_without_checkout_cwd(client, monkeypatch, tmp_path):
    monkeypatch.chdir(tmp_path)
    results = tool(client, "kehrnel_search_documentation", {"query": "configuration", "strategyId": "openehr.analytics"})["structuredContent"]["documents"]
    assert results and all(doc["strategyId"] == "openehr.analytics" for doc in results)
    uri = "kehrnel://documentation/getting-started/configuration"
    offset, chunks = 0, []
    while offset is not None:
        result = tool(client, "kehrnel_read_documentation", {"uri": uri, "offset": offset, "limit": 1000})["structuredContent"]
        chunks.append(result["text"]); offset = result["nextOffset"]
    assert "".join(chunks) == (ROOT / "docs/website/docs/getting-started/configuration.md").read_text()


def test_standard_resources_are_complete_bounded_and_readable_without_activation(client):
    init = rpc(client, "initialize").json()["result"]
    assert init["capabilities"]["resources"] == {"subscribe": False, "listChanged": False}
    cursor, listed = None, []
    while True:
        result = rpc(client, "resources/list", {"cursor": cursor} if cursor else {}).json()["result"]
        listed += result["resources"]
        cursor = result.get("nextCursor")
        if cursor is None: break
    assert len(listed) == len(resources())
    assert len({row["uri"] for row in listed}) == len(listed)
    for row in listed:
        response = rpc(client, "resources/read", {"uri": row["uri"]})
        assert len(response.content) < 65536
        assert response.json()["result"]["contents"][0]["text"]
    assert rpc(client, "resources/templates/list").json()["result"] == {"resourceTemplates": []}

@pytest.mark.parametrize("uri", ["file:///etc/passwd", "https://example.test", "kehrnel://documentation/../../secrets", "kehrnel://records/patient"])
def test_only_packaged_documentation_uris_can_be_read(client, uri):
    assert "error" in rpc(client, "resources/read", {"uri": uri}).json()
    assert tool(client, "kehrnel_read_documentation", {"uri": uri})["isError"]


def test_docs_keep_environment_authorization_and_schema_validation(client):
    assert rpc(client, "resources/list", headers={"x-kehrnel-env": "other"}).status_code == 403
    assert "error" in rpc(client, "resources/list", {"cursor": True}).json()
    assert "error" in rpc(client, "tools/call", {"name": "kehrnel_strategy_contract", "arguments": {"strategyId": "contextobjects.rps"}}).json()
    assert "error" in rpc(client, "tools/call", {"name": "kehrnel_read_documentation", "arguments": {"uri": "x", "limit": 9000}}).json()
    bad = tool(client, "kehrnel_strategy_contract", {"strategyId": "openehr.analytics", "section": "schema", "pointer": "/../../bindings"})
    assert bad["isError"]
    result = tool(client, "kehrnel_strategy_contract", {"strategyId": "openehr.analytics", "section": "schema", "pointer": "/properties"})
    assert result["structuredContent"]["value"] == bundle()["contracts"]["openehr.analytics"]["schema"]["properties"]
