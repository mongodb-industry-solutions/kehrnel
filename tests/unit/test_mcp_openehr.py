"""Specialized reads traverse real template handlers without connecting to MongoDB."""
import json
from copy import deepcopy
from datetime import datetime, timezone
from pathlib import Path
from types import SimpleNamespace
from concurrent.futures import ThreadPoolExecutor

import pytest
from fastapi import FastAPI, Request, Depends, HTTPException
from fastapi.testclient import TestClient

from kehrnel.api.mcp.routes import router
from kehrnel.api.mcp.openehr import openehr_tools
from kehrnel.api.domains.openehr.template.routes import router as template_router
from kehrnel.api.domains.openehr.composition import routes as composition_routes
from kehrnel.api.bridge.app.core.database import get_mongodb_ehr_db
from kehrnel.engine.core.manifest import StrategyManifest
from kehrnel.engine.core.store_setup import manifest_digest


class Cursor:
    def __init__(self, rows): self.rows = rows
    def sort(self, key, direction): self.rows.sort(key=lambda r: r[key]); return self
    def skip(self, offset): self.rows = self.rows[offset:]; return self
    def limit(self, limit): self.rows = self.rows[:limit]; return self
    async def to_list(self, length=None): return self.rows if length is None else self.rows[:length]


class Templates:
    def __init__(self, rows): self.rows = rows
    def find(self, query, projection=None):
        rows = [deepcopy(r) for r in self.rows if r['template_format'] == query['template_format']]
        if projection and projection.get('content') == 0:
            for row in rows: row.pop('content', None)
        return Cursor(rows)
    async def find_one(self, query):
        return next((deepcopy(r) for r in self.rows if all(r.get(k) == v for k, v in query.items())), None)


@pytest.fixture
def client(monkeypatch):
    monkeypatch.setenv('KEHRNEL_AUTH_ENABLED', 'true')
    monkeypatch.setenv('KEHRNEL_API_KEY_ENV_SCOPES', json.dumps({'key': ['tenant']}))
    monkeypatch.delenv('KEHRNEL_MCP_ALLOW_WRITES', raising=False)
    manifest = StrategyManifest.model_validate(json.loads((Path(__file__).resolve().parents[2] / 'src/kehrnel/engine/strategies/openehr/rps_dual/manifest.json').read_text()))
    digest = manifest_digest(manifest)
    activation = SimpleNamespace(strategy_id='openehr.rps_dual', domain='openehr:clinical', version='latest', config_hash='config', manifest_digest=digest, data_stores=[])
    activation.data_stores = [{'id': id, 'purpose': 'test', 'setup': {'status': 'ready', 'config_hash': 'config', 'manifest_digest': digest, 'release': None}} for id in ['store-1', 'store-2']]
    app = FastAPI()
    app.state.activation = activation
    app.state.calls = []
    app.state.strategy_runtime = SimpleNamespace(registry=SimpleNamespace(list_activations=lambda env: {'openehr:clinical': activation}, get_manifest=lambda _: manifest))
    async def db(request: Request):
        app.state.calls.append({'method': request.method, 'path': request.url.path, 'store': request.headers['x-kehrnel-data-store'], 'slot': request.headers['x-kehrnel-strategy'], 'env': request.headers['x-kehrnel-env'], 'key': request.headers['x-api-key'], 'hdl': request.headers.get('x-hdl-access')})
        if request.headers['x-kehrnel-data-store'] == 'store-2':
            return {'templates': Templates([])}
        return {'templates': Templates([{'_id': name, 'template_format': 'adl1.4', 'content': '<template>' + 'x' * 20000 + '</template>', 'created_timestamp': '2026-01-01T00:00:00Z'} for name in ['B', 'A']])}
    app.dependency_overrides[get_mongodb_ehr_db] = db
    app.include_router(template_router, prefix='/api/domains/openehr')
    app.include_router(composition_routes.router, prefix='/api/domains/openehr')
    app.dependency_overrides[composition_routes.get_composition_config] = lambda: SimpleNamespace()
    async def canonical(ehr_id, uid_based_id, db, config):
        return SimpleNamespace(data={'_type': 'COMPOSITION', 'uid': {'value': uid_based_id}, 'content': []}, time_created=datetime.now(timezone.utc), uid=uid_based_id, source_metadata={})
    monkeypatch.setattr(composition_routes, 'retrieve_composition', canonical)
    @app.get('/api/domains/openehr/ehr/{ehr_id}')
    async def ehr(ehr_id: str, request: Request, database=Depends(db)):
        if ehr_id == 'denied': raise HTTPException(403, 'Not permitted')
        return {'ehr_id': ehr_id, 'subject': {'id': 'subject-1'}}
    @app.get('/api/domains/openehr/ehr')
    async def subject(subject_id: str, subject_namespace: str, database=Depends(db)):
        return {'ehr_id': 'ehr-1', 'subject': {'id': subject_id, 'namespace': subject_namespace}}
    @app.post('/environments/{env_id}/run')
    async def run(env_id: str, request: Request):
        body = await request.json()
        app.state.calls.append({'method': 'POST', 'path': request.url.path, 'store': request.headers['x-kehrnel-data-store'], 'slot': request.headers['x-kehrnel-strategy'], 'env': env_id, 'body': body})
        return {'operation': body['operation'], 'payload': body['payload'], 'store': request.headers['x-kehrnel-data-store']}
    app.include_router(router)
    return TestClient(app, headers={'x-api-key': 'key', 'x-kehrnel-env': 'tenant', 'x-hdl-access': 'read-only'})


def rpc(client, method, params=None, headers=None):
    return client.post('/mcp', json={'jsonrpc': '2.0', 'id': 1, 'method': method, 'params': params or {}}, headers=headers or {})


def call(client, name, args=None, headers=None):
    scoped = {} if name == 'openehr_explain_workflow' else {'slot': 'openehr:clinical', 'dataStore': 'store-1'}
    return rpc(client, 'tools/call', {'name': name, 'arguments': {**scoped, **(args or {})}}, headers).json()


def test_all_specialized_tools_are_available_on_read_only_connections(client):
    tools = rpc(client, 'tools/list').json()['result']['tools']
    assert {t['name'] for t in openehr_tools()} <= {t['name'] for t in tools}
    assert all(t['annotations']['readOnlyHint'] for t in tools)
    assert len(json.dumps(tools).encode()) < 64 * 1024


@pytest.mark.parametrize('name,args,operation,payload', [
    ('openehr_compile_aql', {'aql': 'SELECT e/ehr_id/value FROM EHR e LIMIT 5', 'parameters': {'patient': 'p1'}}, 'compile_query', {'domain': 'openehr', 'aql': 'SELECT e/ehr_id/value FROM EHR e LIMIT 5', 'parameters': {'patient': 'p1'}}),
    ('openehr_execute_aql', {'aql': 'SELECT e/ehr_id/value FROM EHR e LIMIT 5'}, 'query', {'domain': 'openehr', 'aql': 'SELECT e/ehr_id/value FROM EHR e LIMIT 5', 'parameters': {}}),
    ('openehr_list_ehrs', {'limit': 3}, 'list_native_ehrs', {'limit': 3}),
    ('openehr_list_compositions', {'ehrId': 'ehr-1'}, 'list_native_compositions', {'ehr_id': 'ehr-1', 'limit': 25}),
    ('openehr_get_composition', {'ehrId': 'ehr-1', 'uid': 'uid-1'}, 'fetch_native_composition', {'ehr_id': 'ehr-1', 'uid': 'uid-1'}),
])
def test_named_read_calls_preserve_operation_schema_scope_and_latest_alias(client, name, args, operation, payload):
    result = call(client, name, args)['result']
    assert not result['isError'], result
    assert result['structuredContent']['result'] == {'operation': operation, 'payload': payload, 'store': 'store-1'}
    assert result['structuredContent']['citation']['slot'] == 'openehr:clinical'
    request = client.app.state.calls[-1]
    assert request['slot'] == 'openehr:clinical' and request['env'] == 'tenant'


def test_template_listing_uses_real_route_service_projection_and_stable_pages(client):
    first = call(client, 'openehr_list_templates', {'limit': 1})['result']['structuredContent']['result']
    second = call(client, 'openehr_list_templates', {'limit': 1, 'offset': first['nextOffset']})['result']['structuredContent']['result']
    last = call(client, 'openehr_list_templates', {'limit': 1, 'offset': second['nextOffset']})['result']['structuredContent']['result']
    assert first['templates'][0]['_id'] == 'A' and second['templates'][0]['_id'] == 'B'
    assert 'content' not in first['templates'][0]
    assert last == {'templates': [], 'nextOffset': None}
    assert client.app.state.calls[0] == {'method': 'GET', 'path': '/api/domains/openehr/definition/template/adl1.4', 'store': 'store-1', 'slot': 'openehr:clinical', 'env': 'tenant', 'key': 'key', 'hdl': 'read-only'}


def test_template_content_is_complete_paged_xml_with_version_evidence(client):
    offset, chunks, etags = 0, [], set()
    while offset is not None:
        result = call(client, 'openehr_get_template', {'templateId': 'A', 'offset': offset})['result']
        assert not result['isError'], result
        page = result['structuredContent']['result']; chunks.append(page['text']); etags.add(page['etag'])
        assert len(page['text']) <= 8000 and page['contentType'].startswith('application/xml')
        offset = page['nextOffset']
    assert ''.join(chunks) == '<template>' + 'x' * 20000 + '</template>'
    assert len(etags) == 1 and None not in etags
    assert call(client, 'openehr_get_template', {'templateId': 'missing'})['result']['structuredContent']['status'] == 404


def test_ehr_and_subject_lookup_delegate_to_authorized_domain_api(client):
    assert call(client, 'openehr_get_ehr', {'ehrId': 'ehr-1'})['result']['structuredContent']['result']['subject']['id'] == 'subject-1'
    assert call(client, 'openehr_find_ehr', {'subjectId': 'patient-2', 'subjectNamespace': 'hospital'})['result']['structuredContent']['result']['subject'] == {'id': 'patient-2', 'namespace': 'hospital'}
    denied = call(client, 'openehr_get_ehr', {'ehrId': 'denied'})['result']
    assert denied['isError'] and denied['structuredContent']['status'] == 403


@pytest.mark.parametrize('change', [{'dataStore': 'store-9'}, {'slot': 'openehr:other'}, {'env_id': 'other'}, {'limit': 101}, {'operation': 'ingest'}])
def test_invalid_scope_and_tool_parameters_never_reach_api(client, change):
    response = call(client, 'openehr_list_templates', change)
    assert 'error' in response or response['result']['isError']
    assert client.app.state.calls == []


@pytest.mark.parametrize('name,args', [('openehr_get_template', {'templateId': '../private'}), ('openehr_get_ehr', {'ehrId': 'x%2Fy'})])
def test_resource_path_traversal_is_rejected(client, name, args):
    assert call(client, name, args)['result']['isError']
    assert client.app.state.calls == []


def test_scope_headers_and_environment_permissions_cannot_be_overridden(client):
    assert call(client, 'openehr_list_templates', headers={'x-kehrnel-strategy': 'openehr:other'})['result']['isError']
    assert call(client, 'openehr_list_templates', headers={'x-kehrnel-data-store': 'store-2'})['result']['isError']
    assert rpc(client, 'tools/call', {'name': 'openehr_list_ehrs', 'arguments': {'slot': 'openehr:clinical', 'dataStore': 'store-1'}}, {'x-kehrnel-env': 'other'}).status_code == 403
    assert client.app.state.calls == []


@pytest.mark.parametrize('change', ['pending', 'config', 'release', 'manifest', 'strategy'])
def test_unready_changed_or_wrong_strategy_cannot_read(client, change):
    activation = client.app.state.activation
    if change == 'pending': activation.data_stores[0]['setup']['status'] = 'pending'
    elif change == 'config': activation.config_hash = 'changed'
    elif change == 'release': activation.data_stores[0]['release'] = 'new-release'
    elif change == 'manifest': activation.data_stores[0]['setup']['manifest_digest'] = 'old'
    else: activation.strategy_id = 'openehr.analytics'
    result = call(client, 'openehr_list_templates')['result']
    assert result['isError']
    if change != 'strategy': assert result['structuredContent']['error'] == 'DATA_STORE_NOT_READY'
    assert client.app.state.calls == []


def test_concurrent_template_reads_keep_stores_separate(client):
    def read(store): return call(client, 'openehr_list_templates', {'dataStore': store})['result']['structuredContent']['result']['templates']
    with ThreadPoolExecutor(max_workers=2) as pool:
        first, second = list(pool.map(read, ['store-1', 'store-2']))
    assert len(first) == 2 and second == []


@pytest.mark.parametrize('workflow', ['build_application', 'upload_template', 'generate_data', 'apply_mapping', 'ingest_composition'])
def test_write_guidance_is_non_executing_and_available_without_runtime(client, workflow):
    client.app.state.strategy_runtime = None
    result = call(client, 'openehr_explain_workflow', {'workflow': workflow})['result']
    assert not result['isError']
    assert result['structuredContent']['executed'] is False
    assert client.app.state.calls == []


def test_canonical_composition_uses_the_real_read_handler(client):
    result = call(client, 'openehr_get_composition', {'ehrId': 'ehr-1', 'uid': 'uid-1', 'representation': 'canonical'})['result']
    assert not result['isError'], result
    assert result['structuredContent']['result'] == {'_type': 'COMPOSITION', 'uid': {'value': 'uid-1'}, 'content': []}
    assert client.app.state.calls[-1]['method'] == 'GET'
    assert client.app.state.calls[-1]['path'] == '/api/domains/openehr/ehr/ehr-1/composition/uid-1'
