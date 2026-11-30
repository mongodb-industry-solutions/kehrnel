from copy import deepcopy
from pathlib import Path
import json
import pytest
from kehrnel.engine.domains.openehr.analytics.authoring import compile_draft
from kehrnel.engine.domains.openehr.analytics.rules import RuleRevision, RuleSet
from kehrnel.engine.domains.openehr.analytics.serving import query_catalog
from kehrnel.engine.domains.openehr.analytics.search import search_plan
from kehrnel.engine.domains.openehr.analytics.converter import Converter
from kehrnel.engine.domains.openehr.analytics.source import SourceError

ROOT = Path(__file__).resolve().parents[3]
REF = ROOT / 'src/kehrnel/engine/strategies/openehr/rps_dual/samples/reference'


def test_raw_refinement_retains_history_and_is_independent_of_bundle_order():
    p = {'opt_xml': (REF/'templates/sample_laboratory_v0_4.opt').read_text(), 'effective_at': '2026-01-01T00:00:00Z'}
    old = compile_draft(p)['rule']
    original = deepcopy(old)
    variable = next(v for v in old['catalog']['variables'] if v['rm_types'] == ['DV_CODED_TEXT'])
    key = variable['key']
    p.update(epoch=2, effective_at='2026-02-01T00:00:00Z', edits={'variables': {key: {'type': 'coded'}}})
    new = compile_draft(p, [old])['rule']
    assert old == original
    for ordered in ([old,new], [new,old]):
        compiled = RuleSet.compile(ordered)
        assert compiled.select(compiled.by_revision[old['revision']].template, '2026-01-10T00:00:00Z').revision == old['revision']
        assert query_catalog(ordered).variables[key]['type'] == 'coded'
        plan = search_plan({'rules': ordered, 'collection_prefix': 'analytics_'})
        assert key in plan[0]['variables'] and key not in plan[0]['unindexed_raw_variables']
    # Later proposals preserve the released type instead of reverting it to raw.
    later = compile_draft({**p, 'epoch':3, 'effective_at':'2026-03-01T00:00:00Z', 'edits':{}}, [old,new])['rule']
    assert next(v for v in later['catalog']['variables'] if v['key']==key)['type'] == 'coded'
    unreviewed = deepcopy(new)
    unreviewed.pop('revision',None)
    next(v for v in unreviewed['catalog']['variables'] if v['key']==key).pop('raw_refinements')
    with pytest.raises(ValueError, match='retain their type'):
        RuleSet.compile([old,unreviewed])
    with pytest.raises(ValueError, match='source value variant'):
        compile_draft({**p,'epoch':3,'effective_at':'2026-03-01T00:00:00Z','edits':{'variables':{key:{'type':'text'}}}}, [old,new])
    with pytest.raises(ValueError, match='revert to raw'):
        compile_draft({**p,'epoch':3,'effective_at':'2026-03-01T00:00:00Z','edits':{'variables':{key:{'type':'raw'}}}}, [old,new])


def newborn_fixture():
    cfg=json.loads((ROOT/'examples/openehr_analytics/config.canonical.json').read_text())
    doc=json.loads((ROOT/'examples/openehr_analytics/composition.canonical.json').read_text())
    rule=cfg['rules'][0]; group=rule['catalog']['templates'][0]['groups'][0]
    entry=group['definition']['entry_path']
    event=entry+'/data[at0001]/events[at0006]'
    owner=event+'/data[at0003]/items[openEHR-EHR-CLUSTER.newborn.v0]'
    group.update(anchor=owner+'/items[at_birth]',kind='newborn_birth',subject='newborn')
    group['definition'].update(subject='newborn',subject_mode='bound_identity',required_fields=['newborn.identity'])
    group['fields']=[
      {'key':'newborn.identity','path':owner+'/items[at_id]','scope':'same_entry','inherit':'ancestor','subject_owner':owner,'subject_identity':True},
      {'key':'newborn.birth_date','path':owner+'/items[at_birth]/items[at_date]','scope':'block'}]
    rule['catalog']['variables']=[{'key':'newborn.identity','type':'identifier','rm_types':['DV_TEXT']}, {'key':'newborn.birth_date','type':'date','rm_types':['DV_DATE']}]
    def child(i,date):
      return {'_type':'CLUSTER','archetype_node_id':'openEHR-EHR-CLUSTER.newborn.v0','items':[
        {'_type':'ELEMENT','archetype_node_id':'at_id','value':{'_type':'DV_TEXT','value':i}},
        {'_type':'CLUSTER','archetype_node_id':'at_birth','items':[{'_type':'ELEMENT','archetype_node_id':'at_date','value':{'_type':'DV_DATE','value':date}}]}]}
    observation=doc['canonicalJSON']['content'][0]
    doc['canonicalJSON']['content']=[observation]
    observation['data']['events']=observation['data']['events'][:1]
    observation['data']['events'][0]['data']['items']=[child('synthetic-twin-a','2026-10-01'),child('synthetic-twin-b','2026-10-02')]
    return rule,doc


def test_inherited_newborn_identity_never_crosses_repeated_siblings():
    rule,doc=newborn_fixture()
    converter=Converter(RuleSet.compile([rule]),source_namespace='test')
    result=converter.convert(doc,accepted_at='2026-11-01T12:00:00Z')
    assert len(result.facts)==2
    assert [(f['context']['subject_id'],f['clinical']['newborn']['birth_date'].day) for f in result.facts]==[('synthetic-twin-a',1),('synthetic-twin-b',2)]
    # A missing identity in one sibling cannot borrow the other sibling's identity.
    del doc['canonicalJSON']['content'][0]['data']['events'][0]['data']['items'][1]['items'][0]
    with pytest.raises(SourceError): converter.convert(doc,accepted_at='2026-11-01T12:00:00Z')


def test_inherited_subject_requires_an_enclosing_owner_and_single_value():
    rule,_=newborn_fixture(); field=rule['catalog']['templates'][0]['groups'][0]['fields'][0]
    field['subject_owner']='/content[another-entry]'
    with pytest.raises(ValueError,match='enclosing clinical block'): RuleRevision.compile(rule)
    rule,_=newborn_fixture();rule['catalog']['templates'][0]['groups'][0]['fields'][0]['multiple']=True
    with pytest.raises(ValueError,match='cannot identify a subject'): RuleRevision.compile(rule)
