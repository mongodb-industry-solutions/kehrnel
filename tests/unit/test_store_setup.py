"""Offline verification of data-store setup, readiness and deletion failures."""
from copy import deepcopy
from types import SimpleNamespace

import pytest
from pymongo.errors import OperationFailure
from kehrnel.engine.core import store_setup
from kehrnel.engine.core.errors import KehrnelError
from test_data_store_runtime import runtime, _activate


@pytest.mark.asyncio
async def test_unverified_store_refuses_operations(runtime):
    await _activate(runtime)
    with pytest.raises(KehrnelError) as error:
        await runtime.dispatch('env-1', 'op', {'domain': 'test', 'op': 'probe', 'data_store': 'store-1'})
    assert error.value.code == 'DATA_STORE_NOT_READY'


@pytest.mark.asyncio
async def test_setup_runs_the_selected_store_and_only_marks_ready_after_verification(runtime, monkeypatch):
    activation = await _activate(runtime)
    runtime.create_data_store('env-1', 'test')
    calls = []
    async def dispatch(env, op, payload):
        calls.append((env, op, payload))
        assert store_setup._SETUP.get() == ('env-1', 'test', 'store-2')
        return {'artifacts': {'collections': ['records']}} if op == 'plan' else {'created': ['records']}
    async def verify(*args):
        assert args[4]['database'] == 'acme_store_2'
        assert runtime.list_data_stores('env-1', 'test')['data_stores'][1]['ready'] is False
    monkeypatch.setattr(runtime, 'dispatch', dispatch)
    monkeypatch.setattr(store_setup, 'verify_artifacts', verify)
    for step in store_setup.STEPS:
        result = await store_setup.setup_step(runtime, 'env-1', 'test', 'store-2', step)
        assert store_setup.is_ready(result['data_store'], activation, runtime.registry.get_manifest('test.stores')) is (step == 'verify')
    assert all(call[2]['data_store'] == 'store-2' for call in calls)
    assert runtime.list_data_stores('env-1', 'test')['data_stores'][0]['ready'] is False
    assert store_setup._SETUP.get() is None


@pytest.mark.asyncio
async def test_skipped_indexes_and_failed_verification_never_unlock_a_store(runtime, monkeypatch):
    await _activate(runtime)
    async def skipped(env, op, payload):
        return {'artifacts': {}} if op == 'plan' else {'skipped': [{'reason': 'missing adapter'}]}
    monkeypatch.setattr(runtime, 'dispatch', skipped)
    with pytest.raises(KehrnelError) as error:
        await store_setup.setup_step(runtime, 'env-1', 'test', 'store-1', 'storage')
    assert error.value.code == 'DATA_STORE_SETUP_INCOMPLETE'
    store = runtime.list_data_stores('env-1', 'test')['data_stores'][0]
    assert store['ready'] is False and store['setup']['status'] == 'blocked'
    with pytest.raises(KehrnelError) as error:
        await store_setup.setup_step(runtime, 'env-1', 'test', 'store-1', 'verify')
    assert error.value.code == 'DATA_STORE_SETUP_ORDER'


@pytest.mark.asyncio
async def test_readiness_receipt_is_invalidated_by_config_or_release_change(runtime):
    activation = await _activate(runtime)
    manifest = runtime.registry.get_manifest('test.stores')
    store = activation.data_stores[0]
    store['setup'] = {'status': 'ready', 'config_hash': activation.config_hash, 'manifest_digest': store_setup.manifest_digest(manifest), 'release': store['release']}
    assert store_setup.is_ready(store, activation, manifest)
    store['release'] = 'different'
    assert not store_setup.is_ready(store, activation, manifest)


@pytest.mark.asyncio
async def test_denied_drop_preserves_the_store_and_closes_the_client(runtime, monkeypatch):
    await _activate(runtime)
    runtime.create_data_store('env-1', 'test')
    before = deepcopy(runtime.list_data_stores('env-1', 'test')['data_stores'])
    closed = []
    async def denied(database):
        assert database == 'acme_store_2'
        raise OperationFailure('private server details', code=13)
    client = SimpleNamespace(drop_database=denied, close=lambda: closed.append(True))
    monkeypatch.setattr('kehrnel.engine.core.runtime._mongo_get_db', lambda _: SimpleNamespace(client=client))
    with pytest.raises(KehrnelError) as error:
        await runtime.drop_data_store('env-1', 'test', 'store-2')
    assert error.value.code == 'DATA_STORE_DROP_DENIED'
    assert 'private' not in str(error.value)
    assert runtime.list_data_stores('env-1', 'test')['data_stores'] == before
    assert closed == [True]
