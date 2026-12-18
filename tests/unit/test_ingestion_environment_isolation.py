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
