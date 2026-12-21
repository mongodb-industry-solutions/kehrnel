"""Index selection and sharding safety without patient data or cluster mutation."""
from pathlib import Path
from unittest.mock import MagicMock
import json
import pytest
from kehrnel.engine.domains.openehr.analytics.search import search_plan
from kehrnel.engine.domains.openehr.analytics.sharding import sharding_plan, inspect_sharding, prepare_sharding, KEYS
from kehrnel.engine.domains.openehr.analytics.store import MongoProjectionStore
from kehrnel.engine.domains.openehr.analytics.converter import Converter
from kehrnel.engine.domains.openehr.analytics.rules import RuleSet

ROOT = Path(__file__).resolve().parents[3]


def config():
    return json.loads((ROOT / 'examples/openehr_analytics/config.canonical.json').read_text())


def test_selection_changes_indexes_not_facts_and_does_not_expand_with_rules():
    cfg = config()
    source = json.loads((ROOT / 'examples/openehr_analytics/composition.canonical.json').read_text())
    before = Converter(RuleSet.compile(cfg['rules']), source_namespace='test').convert(source, accepted_at='2026-11-30T00:00:00Z').documents()
    cfg['search'] = {'variables': ['blood_pressure.systolic']}
    plan = search_plan(cfg)[0]
    assert plan['variables'] == ['blood_pressure.systolic']
    assert 'diastolic' not in plan['definition']['mappings']['fields']['clinical']['fields']['blood_pressure']['fields']
    assert Converter(RuleSet.compile(cfg['rules']), source_namespace='test').convert(source, accepted_at='2026-11-30T00:00:00Z').documents() == before
    cfg['search']['variables'] = []
    assert search_plan(cfg)[0]['definition']['mappings']['fields']['clinical']['fields'] == {}
    assert search_plan(cfg)[0]['selection_mode'] == 'explicit'
    cfg.pop('search')
    assert search_plan(cfg)[0]['selection_mode'] == 'legacy_all_typed'
    assert len(search_plan(cfg)[0]['variables']) == 2


@pytest.mark.parametrize('selected', [['missing'], ['blood_pressure.systolic'] * 2, [{}]])
def test_invalid_search_selection_fails_closed(selected):
    with pytest.raises(ValueError, match='approved'):
        search_plan({**config(), 'search': {'variables': selected}})


def database(*, router=True, populated=False, keys=None):
    db = MagicMock()
    db.name = 'analytics'
    db.client.admin.command.return_value = {'msg': 'isdbgrid'} if router else {'setName': 'rs0'}
    db.client['config']['collections'].find_one.side_effect = lambda q: {'key': keys[q['_id']]} if keys and q['_id'] in keys else None
    db.__getitem__.return_value.find_one.return_value = {'_id': 'existing'} if populated else None
    return db


def plan():
    store = MongoProjectionStore(None, source_namespace='test', sharding={'profile': 'composition_hashed_v1'})
    return sharding_plan('analytics', store.names, {'profile': 'composition_hashed_v1'})


def test_hash_layout_has_targeted_composition_delete_and_small_metadata_unsharded():
    store = MongoProjectionStore(None, source_namespace='test', sharding={'profile': 'composition_hashed_v1'})
    assert len(plan()['collections']) == 6
    assert set(KEYS).isdisjoint({'jobs', 'rules', 'rule_revisions', 'model_binding', 'streams'})
    assert any(i['keys'] == [('context.composition_id', 'hashed')] for i in store.plan()['facts'])
    assert not any(i['name'] == 'composition' for i in store.plan()['facts'])
    assert all(x['command']['shardCollection'].startswith('analytics.analytics_') for x in plan()['collections'])


@pytest.mark.parametrize('kwargs,message', [({'router': False}, 'mongos'), ({'populated': True}, 'populated'),
    ({'keys': {'analytics.analytics_facts': {'context.patient_id': 'hashed'}}}, 'different shard key')])
def test_preflight_refuses_unsafe_layout_without_ddl(kwargs, message):
    db = database(**kwargs)
    with pytest.raises(ValueError, match=message):
        prepare_sharding(db, plan())
    assert all(c.args[0] == 'hello' for c in db.client.admin.command.call_args_list)


def test_matching_sharded_layout_is_idempotent_and_needs_no_empty_check():
    p = plan()
    db = database(populated=True, keys={r['command']['shardCollection']: r['key'] for r in p['collections']})
    assert prepare_sharding(db, p)['ready']
    db.__getitem__.return_value.find_one.assert_not_called()
    assert all(c.args[0] == 'hello' for c in db.client.admin.command.call_args_list)


def test_empty_layout_provisions_once_and_reports_readiness():
    p = plan(); keys = {}; db = database()
    db.client['config']['collections'].find_one.side_effect = lambda q: {'key': keys[q['_id']]} if q['_id'] in keys else None
    def command(cmd):
        if cmd == 'hello': return {'msg': 'isdbgrid'}
        keys[cmd['shardCollection']] = cmd['key']; return {'ok': 1}
    db.client.admin.command.side_effect = command
    assert prepare_sharding(db, p)['ready']
    assert len(keys) == 6
    assert prepare_sharding(db, p)['ready']
    assert len([c for c in db.client.admin.command.call_args_list if isinstance(c.args[0], dict)]) == 6


def test_none_profile_does_not_require_cluster_admin_permissions():
    db = database(router=False)
    assert inspect_sharding(db, {'collections': []})['ready']
    db.client.admin.command.assert_not_called()


def test_write_refuses_unprepared_layout_before_binding_or_transaction():
    cfg = config()
    source = json.loads((ROOT / 'examples/openehr_analytics/composition.canonical.json').read_text())
    projection = Converter(RuleSet.compile(cfg['rules']), source_namespace='test').convert(source, accepted_at='2026-11-30T00:00:00Z')
    store = MongoProjectionStore(None, source_namespace='test', sharding={'profile': 'composition_hashed_v1'})
    store.db = database()
    store.ensure_binding = MagicMock()
    with pytest.raises(ValueError, match='Prepare the configured sharding'):
        store.write(projection)
    store.ensure_binding.assert_not_called()
    store.db.client.start_session.assert_not_called()
