"""Independent demo expectations and bounded database execution contracts."""
import json
from copy import deepcopy
from pathlib import Path
from unittest.mock import MagicMock
from bson import json_util
import pytest
from kehrnel.engine.domains.openehr.analytics.converter import Converter
from kehrnel.engine.domains.openehr.analytics.rules import RuleSet
from kehrnel.engine.domains.openehr.analytics.serving import AnalyticalWorkspace, require_indexed_scope
from kehrnel.engine.domains.openehr.analytics.query_budget import QueryBudget, QueryAdmissionError
from kehrnel.engine.domains.openehr.analytics.search import search_plan, prepare_search, inspect_search
from kehrnel.engine.domains.openehr.analytics.canonical_input import composition_envelopes

ROOT = Path(__file__).resolve().parents[3]
FIXTURE = json_util.loads((ROOT / 'tests/fixtures/openehr_analytics/lab_synthetic_parity.json').read_text(), json_options=json_util.JSONOptions(tz_aware=True))

@pytest.fixture
def config():
    return json.loads((ROOT / 'examples/openehr_analytics/config.canonical.json').read_text())

@pytest.mark.parametrize('case', FIXTURE['cases'], ids=lambda c: c['document']['template_name'])
def test_lab_clinical_values_and_counting_grain(case):
    converter = Converter(RuleSet.compile([case['rule']]), source_namespace='lab-parity')
    if case['legacy_nonclinical_boundary']:
        # These two legacy demo bindings anchor on ITEM_TREE/ELEMENT. Do not
        # weaken the reviewed clinical boundary contract to reproduce them.
        with pytest.raises(ValueError, match='scalar nodes'):
            converter.convert(case['document'], accepted_at='2026-11-30T00:00:00Z')
        return
    actual = converter.convert(case['document'], accepted_at='2026-11-30T00:00:00Z')
    assert actual.status == 'projected'
    assert [{'context': f['context'], 'clinical': f['clinical']} for f in actual.facts] == case['facts']

class Cursor(list):
    def close(self):
        self.closed = True

class Collection:
    def __init__(self, count=1, definition=None):
        self.name = 'analytics_facts'
        self.calls = []
        self.count = count
        self.definition = definition
    def list_indexes(self):
        return [{'name':'kind_time', 'key':{'context.kind':1, 'context.event_at':1}},
                {'name':'daily_activity', 'key':{'context.day':1}},
                {'name':'_id_', 'key':{'_id':1}}]
    def list_search_indexes(self, name):
        return [] if self.definition is None else [{'name':name, 'status':'READY', 'queryable':True, 'latestDefinition':self.definition}]
    def aggregate(self, stages, **options):
        self.calls.append((deepcopy(stages), options))
        if '$searchMeta' in stages[0]:
            return Cursor([{'count':{'lowerBound':self.count}}])
        if '$count' in stages[-1]:
            return Cursor([{'candidates':self.count}])
        return Cursor([{'group':'All', 'value':self.count}])

class Database:
    name = 'openehr_analytics'
    def __init__(self, collection):self.collection = collection
    def __getitem__(self, name):return self.collection

@pytest.mark.parametrize('search', [False, True])
def test_large_selection_never_starts_group_sort_or_join(config, search):
    collection = Collection(count=4, definition=search_plan(config)[0]['definition'] if search else None)
    workspace = AnalyticalWorkspace(Database(collection), config)
    workspace.query_budget = QueryBudget(max_candidates=3)
    with pytest.raises(QueryAdmissionError):
        workspace.query({'view':'clinical', 'measure':'facts', 'kind':'blood_pressure', 'engine':'search' if search else 'native'})
    assert len(collection.calls) == 1
    probe, options = collection.calls[0]
    assert not any('$group' in stage or '$sort' in stage or '$lookup' in stage for stage in probe)
    assert options['allowDiskUse'] is False
    if not search:assert options['hint'] == 'kind_time'

@pytest.mark.parametrize('predicate', [{}, {'context.kind':{'$nin':['ignored']}}, {'clinical.unindexed':1}])
def test_missing_selective_index_rejected_before_read(predicate):
    collection = Collection()
    with pytest.raises(ValueError, match='indexed leading field'):
        require_indexed_scope(collection, predicate, 'facts')
    assert collection.calls == []

def test_admitted_native_query_uses_same_hint_and_timeout(config):
    collection = Collection()
    workspace = AnalyticalWorkspace(Database(collection), config)
    result = workspace.query({'view':'clinical','measure':'facts','kind':'blood_pressure','engine':'native'})
    assert result['rows'][0]['value'] == 1
    assert len(collection.calls) == 2
    assert all(options['hint']=='kind_time' and options['allowDiskUse'] is False for _,options in collection.calls)

def test_search_requires_ready_matching_approved_definition(config):
    old = deepcopy(search_plan(config)[0]['definition'])
    old['mappings']['fields'].pop('clinical')
    collection = Collection(definition=old)
    workspace = AnalyticalWorkspace(Database(collection),config)
    with pytest.raises(ValueError,match='not ready'):
        workspace.query({'view':'clinical','measure':'facts','kind':'blood_pressure','engine':'search'})
    assert not collection.calls

def test_rollups_use_daily_partitions_not_population_facts(config):
    collection = Collection()
    result = AnalyticalWorkspace(Database(collection),config).query({'start':'2026-01-01','end':'2026-02-01'},execute=False)
    assert result['selection']['engine'] == 'rollup'
    assert 'context.day' in result['pipeline'][0]['$match']
    assert not collection.calls

def test_temporal_uses_smaller_admission_budget(config):
    collection = Collection(count=4)
    workspace = AnalyticalWorkspace(Database(collection),config)
    workspace.query_budget = QueryBudget(max_candidates=100,temporal_candidates=3)
    with pytest.raises(QueryAdmissionError):
        workspace.sequence({'steps':[{'kind':'blood_pressure'},{'kind':'blood_pressure','within_days':30}]})
    assert len(collection.calls) == 1
    assert collection.calls[0][0][-2] == {'$limit':4}

def test_search_create_is_asynchronous_and_partition_change_never_drops(config):
    db = MagicMock()
    coll = db.__getitem__.return_value
    coll.list_search_indexes.return_value = iter([])
    result = prepare_search(db,config)
    assert result['actions'][0]['action']=='created' and not result['ready']
    definition = search_plan(config)[0]['definition']
    coll.list_search_indexes.side_effect = lambda name: iter([{'status':'READY','queryable':True,'latestDefinition':definition}])
    assert inspect_search(db,config)['ready']
    assert prepare_search(db,config)['actions'][0]['action']=='unchanged'
    config['search']={'num_partitions':2}
    with pytest.raises(ValueError,match='rebuild'):prepare_search(db,config)
    coll.drop_search_index.assert_not_called()

def test_search_profile_rejects_unknown_and_limits_variables(config):
    plan=search_plan(config)[0]
    assert plan['variables']==['blood_pressure.diastolic','blood_pressure.systolic']
    assert not plan['definition']['mappings']['dynamic']
    config['search']={'max_variables':1}
    with pytest.raises(ValueError,match='curated'):search_plan(config)
    config['search']={'variables':['unknown']}
    with pytest.raises(ValueError,match='approved'):search_plan(config)
    config['search']={'variables':['blood_pressure.systolic']}
    assert search_plan(config)[0]['variables']==['blood_pressure.systolic']

def test_canonical_patient_package_preserves_versions_and_rejects_mixed_identity():
    document=deepcopy(FIXTURE['cases'][0]['document']); patient=document.pop('ehr_id')
    package={'ehr_id':patient,'compositions':[document]}
    result=composition_envelopes(package)
    assert result[0]['ehr_id']==patient and result[0]['composition_version']==document['composition_version']
    assert 'ehr_id' not in document
    document['ehr_id']='someone-else'
    with pytest.raises(ValueError,match='conflicts'):composition_envelopes(package)

def test_source_requires_ordered_template_keyset_index_and_never_changes_it():
    from kehrnel.engine.domains.openehr.analytics.source_access import source_index
    from kehrnel.engine.domains.openehr.analytics.converter import SourceFields
    source=MagicMock()
    source.list_indexes.return_value=[{'name':'_id_','key':{'_id':1}}]
    with pytest.raises(ValueError,match='source owner'):source_index(source,SourceFields())
    source.create_index.assert_not_called()
    source.list_indexes.return_value=[{'name':'template_cursor','key':{'template_name':1,'_id':1}}]
    assert source_index(source,SourceFields())=='template_cursor'
