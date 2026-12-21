import asyncio
from types import SimpleNamespace
from unittest.mock import AsyncMock
import pytest
from kehrnel.api.bridge.app.core import database as module

@pytest.mark.asyncio
async def test_interleaved_environments_keep_their_own_codec_and_database(monkeypatch):
    app = SimpleNamespace(state=SimpleNamespace())
    first = SimpleNamespace(app=app, state=SimpleNamespace())
    second = SimpleNamespace(app=app, state=SimpleNamespace())
    first_db = SimpleNamespace(client=object())
    second_db = SimpleNamespace(client=object())
    async def factory(**kwargs):
        await asyncio.sleep(0)
        return SimpleNamespace(db=kwargs['db'], config=kwargs['config'])
    monkeypatch.setattr(module.CompositionFlattener, 'create', factory)
    monkeypatch.setattr(module.CompositionUnflattener, 'from_flattener', lambda f: f)
    def activation(env, sep):
        return SimpleNamespace(env_id=env, domain='openehr', strategy_id='openehr.rps_dual', activation_id=env,
                               config_hash=sep, config={'paths':{'separator':sep}})
    a = activation('first', '.')
    b = activation('second', ':')
    async def warm(req, act, db):
        await module._ensure_legacy_openehr_ingestion_runtime(req, activation=act, target_db=db,
                                                             database_name='runtime', synced={})
    await asyncio.gather(warm(first,a,first_db),warm(second,b,second_db))
    assert first.state.openehr_ingestion.flattener.db is first_db
    assert second.state.openehr_ingestion.flattener.db is second_db
    assert first.state.openehr_ingestion.flattener.config['paths']['separator'] == '.'
    assert second.state.openehr_ingestion.flattener.config['paths']['separator'] == ':'
    old = first.state.openehr_ingestion
    await warm(first,a,first_db)
    assert first.state.openehr_ingestion is old
    a.config_hash = 'new'; a.config = {'paths':{'separator':':'}}
    await warm(first,a,first_db)
    assert first.state.openehr_ingestion is not old
    assert first.state.openehr_ingestion.flattener.config['paths']['separator'] == ':'


@pytest.mark.asyncio
async def test_pinned_release_changes_ingestion_codec_without_replacing_activation(monkeypatch):
    request = SimpleNamespace(app=SimpleNamespace(state=SimpleNamespace()), state=SimpleNamespace())
    target_db = SimpleNamespace(client=object())
    async def factory(**kwargs):
        return SimpleNamespace(config=kwargs['config'])
    monkeypatch.setattr(module.CompositionFlattener, 'create', factory)
    monkeypatch.setattr(module.CompositionUnflattener, 'from_flattener', lambda flattener: flattener)
    activation = SimpleNamespace(
        env_id='env-1', domain='openehr', strategy_id='openehr.rps_dual',
        activation_id='act-1', config_hash='dot-config', config={'paths': {'separator': '.'}},
    )

    await module._ensure_legacy_openehr_ingestion_runtime(
        request, activation=activation, target_db=target_db, database_name='tenant',
        synced={}, config={'paths': {'separator': ':'}}, store_release='sha256:colon',
    )

    colon_state = request.state.openehr_ingestion
    assert colon_state.flattener.config['paths']['separator'] == ':'
    assert colon_state.strategy_raw['paths']['separator'] == ':'
    assert activation.config['paths']['separator'] == '.'

    await module._ensure_legacy_openehr_ingestion_runtime(
        request, activation=activation, target_db=target_db, database_name='tenant',
        synced={}, config={'paths': {'separator': '/'}}, store_release='sha256:slash',
    )
    assert request.state.openehr_ingestion is not colon_state
    assert request.state.openehr_ingestion.flattener.config['paths']['separator'] == '/'


def test_resolving_request_collections_does_not_mutate_global_settings():
    before = module.settings.FLAT_COMPOSITIONS_COLL_NAME
    activation = SimpleNamespace(config={'collections':{'compositions':{'name':'selected_shadow'}}})
    resolved = module._sync_legacy_openehr_settings(activation, 'selected_database', update_global=False)
    assert resolved['flat_collection'] == 'selected_shadow'
    assert module.settings.FLAT_COMPOSITIONS_COLL_NAME == before


@pytest.mark.asyncio
async def test_database_dependency_carries_request_bindings(monkeypatch):
    from kehrnel.api.bridge.app.core.scoped_database import collection_name
    first = SimpleNamespace()
    second = SimpleNamespace()
    async def context(request, **_):
        return {'db':request, 'synced':{'flat_collection':'first' if request is first else 'second'}}
    monkeypatch.setattr(module,'resolve_active_openehr_context',context)
    a = await module._resolve_customer_db_from_activation(first)
    b = await module._resolve_customer_db_from_activation(second)
    assert collection_name(a,'flat_collection','fallback') == 'first'
    assert collection_name(b,'flat_collection','fallback') == 'second'


@pytest.mark.asyncio
async def test_pinned_store_resolves_its_release_config_for_api_requests(monkeypatch):
    activation = SimpleNamespace(
        env_id='env-1', domain='openehr', strategy_id='openehr.rps_dual',
        config={'database': 'hdl-team', 'paths': {'separator': '.'}},
        bindings_ref=None,
        bindings={'db': {'provider': 'mongodb', 'uri': 'mongodb://example', 'database': 'hdl-team'}},
    )
    store = {
        'id': 'store-3', 'database': 'openehr_isolated_store',
        'release': 'sha256:colon', 'release_kind': 'configuration-release',
    }
    pinned_config = {
        'database': store['database'], 'paths': {'separator': ':'},
        'collections': {'compositions': {'name': 'colon_compositions_rps'}},
    }
    manifest = object()
    runtime = SimpleNamespace(
        registry=SimpleNamespace(get_manifest=lambda _: manifest),
        _activation_data_stores=lambda *_: [store],
        _store_config=AsyncMock(return_value=(pinned_config, {'digest': store['release']})),
    )
    monkeypatch.setattr(module, '_extract_env_id', lambda _: 'env-1')
    monkeypatch.setattr(module, '_is_env_access_allowed', lambda *_: True)
    monkeypatch.setattr(module, '_get_activation', lambda *_: (runtime, activation))
    monkeypatch.setattr(module.request_context, 'current_scope', lambda: SimpleNamespace(data_store_for=lambda _: 'store-3'))
    target_db = object()
    monkeypatch.setattr(module, '_get_client_for_uri', lambda _: {'openehr_isolated_store': target_db})
    request = SimpleNamespace(state=SimpleNamespace())

    context = await module.resolve_active_openehr_context(request)

    runtime._store_config.assert_awaited_once_with('env-1', activation, manifest, store)
    assert context['db'] is target_db
    assert context['config']['paths']['separator'] == ':'
    assert context['synced']['flat_collection'] == 'colon_compositions_rps'
    assert context['store_release'] == store['release']
    assert activation.config['paths']['separator'] == '.'
