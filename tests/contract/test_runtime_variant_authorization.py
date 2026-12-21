"""Runtime authority must refer to the selected package and operation."""
import httpx
import pytest

from kehrnel.engine.core.activation import EnvironmentActivation
from kehrnel.engine.core.request_scope import current
from tests.contract.test_strategy_retrieval_authorization import KEY, OWNER, make_app


def install_activations(runtime, manifests, *, allowed_variant=False):
    default, variant = (manifests[1], manifests[0]) if allowed_variant else manifests
    runtime.registry.activations['runtime-a'] = {
        'openehr': EnvironmentActivation('runtime-a', 'openehr', default.id, default.version),
        'openehr:research': EnvironmentActivation('runtime-a', 'openehr:research', variant.id, variant.version),
    }


@pytest.mark.asyncio
@pytest.mark.parametrize('prefix', ['', '/v1'])
@pytest.mark.parametrize('selection', [
    {'x-kehrnel-variant': 'research'},
    {'x-kehrnel-strategy': 'openehr:research'},
])
@pytest.mark.parametrize('operation', ['query', 'compile_query', 'prepare_query'])
async def test_default_package_cannot_authorize_another_owners_variant(tmp_path, monkeypatch, prefix, selection, operation):
    app, manifests, _, _, _ = make_app(tmp_path, monkeypatch)
    runtime = app.state.strategy_runtime
    install_activations(runtime, manifests)
    calls = []

    async def dispatch(*args):
        calls.append(args)
        return {}

    monkeypatch.setattr(runtime, 'dispatch', dispatch)
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app), base_url='http://test', headers={'x-api-key': KEY}) as client:
        # This key can use the default package but cannot use the other owner's variant.
        response = await client.post(prefix + '/environments/runtime-a/run',
            json={'operation': operation, 'domain': 'openehr'}, headers=selection)
        assert response.status_code == 404, response.text
        assert not calls
        response = await client.post(prefix + '/environments/runtime-a/run',
            json={'operation': operation, 'domain': 'openehr'})
        assert response.status_code == 200, response.text
        assert len(calls) == 1


@pytest.mark.asyncio
@pytest.mark.parametrize('selection,domain', [
    ({'x-kehrnel-variant': 'research'}, 'openehr'),
    ({'x-kehrnel-strategy': 'openehr:research'}, 'openehr'),
    ({'x-kehrnel-variant': 'unrelated'}, 'openehr:research'),
])
async def test_selected_authorized_variant_does_not_require_default_package_access(tmp_path, monkeypatch, selection, domain):
    app, manifests, _, _, _ = make_app(tmp_path, monkeypatch)
    runtime = app.state.strategy_runtime
    install_activations(runtime, manifests, allowed_variant=True)
    slots = []

    async def dispatch(env_id, op, payload):
        requested = payload['domain']
        slots.append(requested if ':' in requested else current().slot_for(requested))
        return {'rows': []}

    monkeypatch.setattr(runtime, 'dispatch', dispatch)
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app), base_url='http://test', headers={'x-api-key': KEY}) as client:
        response = await client.post('/environments/runtime-a/query', json={'domain': domain}, headers=selection)
        assert response.status_code == 200, response.text
        assert slots == ['openehr:research']


@pytest.mark.asyncio
@pytest.mark.parametrize('prefix', ['', '/v1'])
async def test_prepare_query_requires_compile_grant_before_dispatch(tmp_path, monkeypatch, prefix):
    app, manifests, _, _, _ = make_app(tmp_path, monkeypatch)
    runtime = app.state.strategy_runtime
    install_activations(runtime, manifests)
    ceiling = next(value for value in app.state.api_key_authorities.values()
        if value['kind'] == 'installation' and value['scopes'] == [OWNER])
    ceiling['actions'] = ['strategy:read', 'runtime:query']
    calls = []

    async def dispatch(*args):
        calls.append(args)
        return {}

    monkeypatch.setattr(runtime, 'dispatch', dispatch)
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app), base_url='http://test', headers={'x-api-key': KEY}) as client:
        response = await client.post(prefix + '/environments/runtime-a/run',
            json={'operation': 'prepare_query', 'domain': 'openehr'})
        assert response.status_code == 403, response.text
        assert not calls
        ceiling['actions'].append('strategy:compile')
        response = await client.post(prefix + '/environments/runtime-a/run',
            json={'operation': 'prepare_query', 'domain': 'openehr'})
        assert response.status_code == 200, response.text
        assert len(calls) == 1
