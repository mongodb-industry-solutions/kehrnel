"""Public openEHR occurrence regressions executed by MongoDB, not an emulator."""
from copy import deepcopy
from pathlib import Path
from collections import Counter
import json,os
from uuid import uuid4
import pytest
from bson import BSON
from motor.motor_asyncio import AsyncIOMotorClient
from kehrnel.engine.core.types import StrategyContext
from kehrnel.engine.strategies.openehr.rps_dual.strategy import RPSDualStrategy,MANIFEST
from kehrnel.engine.strategies.openehr.rps_dual.ingest.flattener import CompositionFlattener

URI=os.getenv('AQL_TEST_MONGO_URI')
FIXTURES=Path(__file__).parents[2]/'src/kehrnel/engine/domains/openehr/testing/data/public/compositions'
PATH='o/data[at0002]/events[at0003]/state[at0008]/items[at0025]/value/value'
FROM='FROM EHR e CONTAINS COMPOSITION c CONTAINS OBSERVATION o[openEHR-EHR-OBSERVATION.body_weight.v2]'

def public_weight():
    return json.loads((FIXTURES/'composition_feeder_audit_in_element.json').read_text())

def walk(value):
    if isinstance(value,dict):
        yield value
        for child in value.values():yield from walk(child)
    elif isinstance(value,list):
        for child in value:yield from walk(child)

def make_flattener(original,shortcuts=False,at_strategy='negative_int'):
    template=original['archetype_details']['template_id']['value']
    fields=[{'path':'/content[openEHR-EHR-OBSERVATION.body_weight.v2]/data[at0002]/events[at0003]/state[at0008]/items[at0025]/value/value','extract':'value.value','rmType':'DV_TEXT'}]
    f=CompositionFlattener(None,{'apply_shortcuts':shortcuts,'collections':{'compositions':{'encodingProfile':'profile.codedpath'},'search':{'encodingProfile':'profile.search_shortcuts','enabled':True}}},'',mappings_content={'templates':[{'templateId':template,'fields':fields}]},coding_opts={'atcodes':{'strategy':at_strategy}})
    return f

@pytest.mark.skipif(not URI,reason='Requires disposable AQL_TEST_MONGO_URI')
@pytest.mark.asyncio
@pytest.mark.parametrize('reverse',[False,True])
async def test_public_where_and_selected_value_share_the_same_occurrence(reverse):
    original=public_weight()
    for node in walk(original):
        if node.get('archetype_node_id')=='at0008' and reverse:node['items'].reverse()
    expected=[n['value']['value'] for n in walk(original) if n.get('archetype_node_id')=='at0025' and n.get('value',{}).get('value')=='during pregnancy']
    assert expected==['during pregnancy']
    f=make_flattener(original,shortcuts=True);f.shortcut_keys={'archetype_node_id':'ani'};f._refresh_codec();base,_=f.transform_composition({'_id':'public::test::1','ehr_id':'public-ehr','canonicalJSON':original})
    client=AsyncIOMotorClient(URI,serverSelectionTimeoutMS=3000);db=client['rps_public_'+uuid4().hex]
    class Storage:
        def __init__(self):self.db=db
        async def find_one(self,n,w):return await db[n].find_one(w)
        async def aggregate(self,n,p):return await db[n].aggregate(p,maxTimeMS=15000).to_list(None)
    try:
        await db.compositions_rps.insert_one(BSON.encode(base).decode())
        await db['_codes'].insert_one({'_id':'ar_code','items':{**f.path_codec.ar_codes,**f.path_codec.at_codes}})
        await db['_shortcuts'].insert_one({'_id':'shortcuts','keys':f.shortcut_keys,'values':{}})
        config=deepcopy(MANIFEST.default_config);config.setdefault('transform',{})['apply_shortcuts']=False
        ctx=StrategyContext(environment_id=db.name,config=config,adapters={'storage':Storage()},manifest=MANIFEST,meta={})
        strategy=RPSDualStrategy();q=f"SELECT {PATH} AS measure {FROM} WHERE {PATH} = 'during pregnancy'"
        plan=await strategy.compile_query(ctx,'openehr',{'raw_aql':q});result=await strategy.execute_query(ctx,plan)
        assert result.result_set['rows']==[[v] for v in expected]
    finally:await client.drop_database(db.name);client.close()

def test_public_search_rebuild_keeps_numeric_ancestor_types():
    original=public_weight();f=make_flattener(original,at_strategy='literal')
    base,live=f.transform_composition({'_id':'public::test::1','ehr_id':'public-ehr','canonicalJSON':original})
    assert live is not None
    rebuilt=f.project_search_from_flattened(base)
    assert rebuilt is not None
    assert BSON.encode({'ancestors':[n['anc'] for n in rebuilt['sn']]})==BSON.encode({'ancestors':[n['anc'] for n in live['sn']]})


async def query_store(originals, queries, *, shortcuts=True):
    """Execute actual source pipelines in a unique disposable database."""
    from scripts.rps_public_integrity import fields_for
    client=AsyncIOMotorClient(URI,serverSelectionTimeoutMS=3000);db=client['rps_public_'+uuid4().hex]
    templates={c['archetype_details']['template_id']['value']:fields_for(c) for c in originals}
    f=CompositionFlattener(None,{'apply_shortcuts':shortcuts,'collections':{'compositions':{'encodingProfile':'profile.codedpath'},'search':{'encodingProfile':'profile.search_shortcuts'}}},'',mappings_content={'templates':[{'templateId':t,'fields':fields} for t,fields in templates.items()]},coding_opts={'atcodes':{'strategy':'compact_prefix','compact_prefix_convention':'leading_zeros'}})
    if shortcuts:
        bundled=json.loads((Path(__file__).parents[2]/'src/kehrnel/engine/strategies/openehr/rps_dual/bundles/shortcuts/shortcuts.json').read_text())
        f.shortcut_keys=bundled['keys'];f.shortcut_vals=bundled['values'];f._refresh_codec()
    class Storage:
        def __init__(self):self.db=db
        async def find_one(self,n,w):return await db[n].find_one(w)
        async def aggregate(self,n,p):return await db[n].aggregate(p,maxTimeMS=20000).to_list(None)
    try:
        for i,c in enumerate(originals):
            base,mirror=f.transform_composition({'_id':f'public-{i}::test::1','ehr_id':f'public-ehr-{i%2}','canonicalJSON':deepcopy(c)})
            await db.compositions_rps.insert_one(BSON.encode(base).decode())
            if mirror:await db.compositions_search.insert_one(BSON.encode(mirror).decode())
        await db['_codes'].insert_one({'_id':'ar_code','items':{**f.path_codec.ar_codes,**f.path_codec.at_codes}})
        await db['_shortcuts'].insert_one({'_id':'shortcuts','keys':f.shortcut_keys,'values':f.shortcut_vals})
        config=deepcopy(MANIFEST.default_config);config.setdefault('transform',{}).setdefault('coding',{})['atcodes']={'strategy':'compact_prefix','compact_prefix_convention':'leading_zeros'}
        ctx=StrategyContext(environment_id=db.name,config=config,adapters={'storage':Storage()},manifest=MANIFEST,meta={})
        strategy=RPSDualStrategy();results=[]
        for q in queries:
            plan=await strategy.compile_query(ctx,'openehr',{'raw_aql':q});result=await strategy.execute_query(ctx,plan);results.append(result.result_set["rows"])
        return results
    finally:await client.drop_database(db.name);client.close()


@pytest.mark.skipif(not URI,reason='Requires disposable AQL_TEST_MONGO_URI')
@pytest.mark.asyncio
@pytest.mark.parametrize('shortcuts',[False,True])
async def test_public_terminology_returns_all_27_occurrences_and_matching_codes(shortcuts):
    originals=[json.loads(path.read_text()) for path in sorted(FIXTURES.glob('terminology_test*.json'))]
    codes=[n['value']['defining_code']['code_string'] for c in originals for n in walk(c) if n.get('archetype_node_id')=='at0004' and 'defining_code' in n.get('value',{})]
    assert len(originals)==9 and len(codes)==27
    path='o/data[at0001]/events[at0002]/data[at0003]/items[at0004]/value/defining_code/code_string'
    source='FROM EHR e CONTAINS COMPOSITION c CONTAINS OBSERVATION o[openEHR-EHR-OBSERVATION.terminology_test.v0]'
    queries=[f'SELECT {path} AS code {source}',f"SELECT {path} AS code {source} WHERE {path}='O'",f"SELECT {path} AS code {source} WHERE {path}='L'",f'SELECT COUNT({path}) AS n {source}',f'SELECT COUNT(DISTINCT {path}) AS n {source}']
    results=await query_store(originals,queries,shortcuts=shortcuts)
    assert Counter(row[0] for row in results[0])==Counter(codes)
    assert results[1]==[['O'] for c in codes if c=='O']
    assert results[2]==[['L'] for c in codes if c=='L']
    assert results[3]==[[27]] and results[4]==[[len(set(codes))]]


@pytest.mark.skipif(not URI,reason='Requires disposable AQL_TEST_MONGO_URI')
@pytest.mark.asyncio
@pytest.mark.parametrize('reverse',[False,True])
async def test_repeated_events_observations_siblings_and_patient_scope(reverse):
    original=public_weight()
    observation=next(n for n in walk(original) if n.get('archetype_node_id')=='openEHR-EHR-OBSERVATION.body_weight.v2')
    event=observation['data']['events'][0]
    for n in walk(event):
        if n.get('archetype_node_id')=='at0008':
            # Preserve equal values from separate sibling occurrences.
            n['items'].append(deepcopy(n['items'][-1]))
            if reverse:n['items'].reverse()
    observation['data']['events'].append(deepcopy(event))
    original['content'].append(deepcopy(observation))
    if reverse:original['content'].reverse()
    expected=[n['value']['value'] for n in walk(original) if n.get('archetype_node_id')=='at0025']
    target=[v for v in expected if v=='during pregnancy']
    query=f'SELECT {PATH} AS measure {FROM}'
    results=await query_store([original,original],[query+f" WHERE {PATH}='during pregnancy'",query+f" WHERE {PATH}!='during pregnancy'",f"SELECT DISTINCT {PATH} AS measure {FROM} WHERE {PATH}='during pregnancy'",f"SELECT COUNT({PATH}) AS n {FROM} WHERE {PATH}='during pregnancy'",query+f" WHERE e/ehr_id/value='public-ehr-0' AND {PATH}='during pregnancy'",query+f" WHERE {PATH}='during pregnancy' ORDER BY {PATH} LIMIT 2 OFFSET 1",query+f" WHERE LENGTH({PATH})>0 AND {PATH}='during pregnancy'",query+f" WHERE {PATH}=NULL"])
    assert results[0]==[[v] for v in target]*2
    assert results[1]==[[v] for v in expected if v!='during pregnancy']*2
    assert results[2]==[['during pregnancy']]
    assert results[3]==[[len(target)*2]]
    assert results[4]==[[v] for v in target]
    assert results[5]==[['during pregnancy']]*2
    assert results[6]==results[0]
    assert results[7]==[]


@pytest.mark.skipif(not URI,reason='Requires disposable AQL_TEST_MONGO_URI')
@pytest.mark.asyncio
async def test_full_selected_element_is_the_matching_occurrence():
    original=public_weight();prefix=PATH.rsplit('/value/value',1)[0]
    expected=[n for n in walk(original) if n.get('archetype_node_id')=='at0025' and n['value']['value']=='during pregnancy']
    result=await query_store([original],[f"SELECT {prefix} AS element {FROM} WHERE {PATH}='during pregnancy'"])
    assert result==[[[n] for n in expected]]


@pytest.mark.skipif(not URI,reason='Requires disposable AQL_TEST_MONGO_URI')
@pytest.mark.asyncio
async def test_new_configured_store_and_dictionary_reload_are_isolated():
    from kehrnel.engine.strategies.openehr.rps_dual.config import normalize_config,build_flattener_config,build_coding_opts
    from kehrnel.persistence.mongodb.index_admin import MongoIndexAdminAdapter
    from kehrnel.persistence.mongodb.storage import MongoStorageAdapter
    from scripts.rps_public_integrity import fields_for
    config=json.loads((Path(__file__).parents[2]/'src/kehrnel/engine/domains/openehr/testing/data/config/new-store.json').read_text())
    client=AsyncIOMotorClient(URI,serverSelectionTimeoutMS=3000);db=client[config['database']+'_'+uuid4().hex]
    try:
        cfg=normalize_config(config)
        context=StrategyContext(environment_id=db.name,config=config,adapters={'storage':MongoStorageAdapter(db),'index_admin':MongoIndexAdminAdapter(db)},manifest=MANIFEST,meta={})
        strategy=RPSDualStrategy();plan=await strategy.plan(context);applied=await strategy.apply(context,plan)
        assert not applied.warnings
        assert set(applied.created)=={'compositions_rps','compositions_search','_codes','_shortcuts'}
        original=public_weight();template=original['archetype_details']['template_id']['value']
        mappings={'templates':[{'templateId':template,'fields':fields_for(original)}]}
        bundled=json.loads((Path(__file__).parents[2]/'src/kehrnel/engine/strategies/openehr/rps_dual/bundles/shortcuts/shortcuts.json').read_text())
        seeded=await strategy.run_op(context,'ensure_dictionaries',{})
        assert seeded['ok'] is True
        f=await CompositionFlattener.create(db,build_flattener_config(cfg),'',mappings_content=mappings,coding_opts=build_coding_opts(cfg))
        base,live=await f.transform_for_storage({'_id':'new-store::test::1','ehr_id':'new-store-ehr','canonicalJSON':deepcopy(original)})
        await db.compositions_rps.insert_one(BSON.encode(base).decode())
        restarted=await CompositionFlattener.create(db,build_flattener_config(cfg),'',mappings_content=mappings,coding_opts=build_coding_opts(cfg))
        assert restarted.code_book==f.code_book
        assert BSON.encode(restarted.project_search_from_flattened(base))==BSON.encode(live)
        from kehrnel.engine.strategies.openehr.rps_dual.ingest.unflattener import CompositionUnflattener
        assert CompositionUnflattener.from_flattener(restarted).unflatten(base)==original
    finally:await client.drop_database(db.name);client.close()


@pytest.mark.skipif(not os.getenv('RPS_PUBLIC_CORPUS_DIR'),reason='Extended pinned public corpus is opt-in')
def test_extended_pinned_public_corpus_is_lossless():
    from scripts.rps_public_integrity import audit
    report=audit(Path(os.environ['RPS_PUBLIC_CORPUS_DIR']))
    safe=report['profiles']['compact_leading_zeros']
    assert report['validated_compositions']>0
    assert safe['transformed']==safe['lossless']==safe['search_equal']==safe['primary_search_equal']
    assert all(error['error']=='FlattenerError' and 'archetype_node_id' in error['message'] for error in safe['errors'])


@pytest.mark.skipif(not URI,reason='Requires disposable AQL_TEST_MONGO_URI')
@pytest.mark.asyncio
@pytest.mark.parametrize('shortcuts',[False,True])
async def test_delivered_domain_aql_matrix(shortcuts):
    from kehrnel.engine.domains.openehr.testing.runner import run_catalog
    report=await run_catalog(URI,shortcuts=shortcuts)
    assert report['cases']==147
    assert report['passed']==report['cases'],[r for r in report['results'] if r['status']=='failed']
