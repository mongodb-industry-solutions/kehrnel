"""Canonical -> base + analytics/search mirror -> Mongo -> canonical results."""
from copy import deepcopy
from collections import Counter
import os
import random
from uuid import uuid4
import pytest
import pytest_asyncio
from bson import BSON
from motor.motor_asyncio import AsyncIOMotorClient
from kehrnel.engine.core.types import StrategyContext
from kehrnel.engine.strategies.openehr.rps_dual.strategy import MANIFEST,RPSDualStrategy
from kehrnel.engine.strategies.openehr.rps_dual.config import normalize_config
from kehrnel.engine.strategies.openehr.rps_dual.query.compiler import build_runtime_strategy
from kehrnel.engine.domains.openehr.aql.aql_to_ast import AQLToASTParser
from kehrnel.api.domains.openehr.aql import service
from kehrnel.engine.strategies.openehr.rps_dual.query.transformers.search_pipeline_builder import SearchPipelineBuilder
from tests.fixtures.rps_occurrence_fixture import flattened,FROM,SYS,DIA,SECTION,OBS
from tests.fixtures.rps_inline_path import pack_document,decode_stage

URI=os.getenv('AQL_TEST_MONGO_URI')
pytestmark=pytest.mark.skipif(not URI,reason='Requires disposable local MongoDB')

def bag(rows):
    return Counter(BSON.encode({'row':row}) for row in rows)

@pytest_asyncio.fixture(params=['.',':'])
async def case(request):
    separator=request.param
    client=AsyncIOMotorClient(URI,serverSelectionTimeoutMS=3000)
    db=client['rps_identity_'+uuid4().hex]
    try:
        original,base,mirror,f=flattened(separator)
        # Store unordered nodes to make any accidental order-based correlation fail.
        random.Random(21).shuffle(base['cn'])
        await db.compositions_rps.insert_one(base)
        await db.compositions_search.insert_one(mirror)
        await db.compositions_inline.insert_one(pack_document(base,separator=separator))
        await db.search_inline.insert_one(pack_document(mirror,nodes='sn',separator=separator))
        await db['_codes'].insert_one({'_id':'ar_code','items':{**f.path_codec.ar_codes,**f.path_codec.at_codes}})
        await db['_shortcuts'].insert_one({'_id':'shortcuts','keys':f.shortcut_keys,'values':f.shortcut_vals})
        class Storage:
            def __init__(self,inline=False): self.db=db;self.inline=inline
            async def find_one(self,n,w):return await db[n].find_one(w)
            async def aggregate(self,n,p):
                return await db['compositions_inline' if self.inline else n].aggregate(([decode_stage(separator=separator)] if self.inline else [])+p,maxTimeMS=20000).to_list(None)
        config=deepcopy(MANIFEST.default_config);config.setdefault('paths',{})['separator']=separator
        def context(inline=False):return StrategyContext(environment_id=db.name,config=config,adapters={'storage':Storage(inline)},manifest=MANIFEST,meta={})
        yield db,original,base,mirror,f,context
    finally:await client.drop_database(db.name);client.close()

@pytest.mark.asyncio
async def test_exact_rows_multiplicity_order_and_full_objects(case):
    db,original,base,mirror,f,context=case
    strategy=RPSDualStrategy()
    eligible=f"{SYS}>140 AND {DIA}<80 AND r/name/value!='Protocol-only'"
    queries=[
        (f'SELECT r/name/value AS reading, {SYS} AS sys, {DIA} AS dia {FROM} WHERE {eligible} ORDER BY r/name/value',[['C',150,70],['D',150,70],['E',160,65]]),
        (f"SELECT {SYS} AS sys {FROM} WHERE s/name/value='North' AND {eligible}",[[150],[150]]),
        (f"SELECT DISTINCT {SYS} AS sys {FROM} WHERE s/name/value='North' AND {eligible}",[[150]]),
        (f"SELECT r/name/value AS reading {FROM} WHERE s/name/value='North' AND o/name/value='Target' AND {eligible}",[]),
        (f"SELECT r/name/value AS reading {FROM} WHERE {eligible} ORDER BY r/name/value LIMIT 1 OFFSET 1",[['D']]),
        (f"SELECT COUNT(*) AS n {FROM} WHERE {eligible}",[[3]]),
        (f"SELECT r/name/value AS reading {FROM} WHERE e/ehr_id/value='missing'",[]),
        (f"SELECT r/name/value AS reading {FROM} WHERE r/name/value!='Protocol-only' ORDER BY r/name/value", [[n] for n in ['A','B','C','D','E']]),
        (f"SELECT DISTINCT {SYS} AS sys {FROM} WHERE s/name/value='North' AND o/name/value='Other' AND r/name/value!='Protocol-only'", [[150]]),
        (f"SELECT COUNT(*) AS n {FROM} WHERE s/name/value='North' AND o/name/value='Other' AND r/name/value!='Protocol-only'", [[2]]),
        ('SELECT c AS composition FROM EHR e CONTAINS COMPOSITION c',[[original]]),
    ]
    readings=[r for s in original['content'] for o in s['items'] for ev in o['data']['events'] for r in ev['data']['items'] if r['name']['value'] in ['C','D','E']]
    queries.append((f"SELECT r AS reading {FROM} WHERE {eligible} ORDER BY r/name/value",[[r] for r in readings]))
    queries.append((f"SELECT r AS reading {FROM} WHERE {eligible} ORDER BY r/name/value DESC LIMIT 1 OFFSET 1",[[readings[1]]]))
    for query,expected in queries:
        plan=await strategy.compile_query(context(),'openehr',{'raw_aql':query})
        for inline in [False,True]:
            actual=await strategy.execute_query(context(inline),plan)
            assert actual.result_set['rows']==expected,(query,inline,actual.result_set['rows'])

@pytest.mark.asyncio
async def test_search_hydration_matches_exact_base_results(case,monkeypatch):
    db,original,base,mirror,f,context=case
    # Local Mongo cannot run Atlas $search. Deliberately over-return candidates;
    # execute the real hydration/correlation/reconstruction pipeline afterward.
    async def admit(*a,**k):return True
    async def candidates(*a,**k):return {'$match':{}}
    monkeypatch.setattr(service,'_admit_search',admit)
    monkeypatch.setattr(SearchPipelineBuilder,'build_search_stage',candidates)
    strategy=RPSDualStrategy()
    queries=[
        f"SELECT r/name/value AS reading, {SYS} AS sys {FROM} WHERE s/name/value='North' AND o/name/value='Other' ORDER BY r/name/value",
        f"SELECT {SYS} AS sys {FROM} WHERE s/name/value='North' AND o/name/value='Other' AND r/name/value!='Protocol-only'",
        f"SELECT r AS reading {FROM} WHERE s/name/value='North' AND o/name/value='Other' ORDER BY r/name/value",
        f"SELECT DISTINCT {SYS} AS sys {FROM} WHERE s/name/value='North' AND o/name/value='Other' AND r/name/value!='Protocol-only'",
        f"SELECT COUNT(*) AS n {FROM} WHERE s/name/value='North' AND o/name/value='Other' AND r/name/value!='Protocol-only'",
        f"SELECT r AS reading {FROM} WHERE s/name/value='North' AND o/name/value='Other' AND r/name/value!='Protocol-only' ORDER BY r/name/value DESC LIMIT 1 OFFSET 1",
        'SELECT c AS composition FROM EHR e CONTAINS COMPOSITION c',
    ]
    for query in queries:
        plan=await strategy.compile_query(context(),'openehr',{'raw_aql':query})
        expected=await strategy.execute_query(context(),plan)
        schemas=deepcopy(plan.explain['schema'])
        schemas['composition']['value_shortcuts']=f.shortcut_vals
        async def run():
            return await service.execute_aql_query_payload(ast_query=AQLToASTParser(query).parse(),request_url='http://test/query/aql',db=db,force_search=True,
                _resolved_inputs=('shortened',schemas['composition'],schemas['search'],f.shortcut_keys,build_runtime_strategy(normalize_config(context().config))))
        actual=await run()
        if 'ORDER BY' in query:
            assert actual['rows']==expected.rows
        else:
            assert bag(actual['rows'])==bag(expected.rows)
        # Decode both mirrors and sources in server-side views, then rerun the
        # same hydration pipeline. No post-result deduplication is permitted.
        await db.command({'create':'inline_base_view','viewOn':'compositions_inline','pipeline':[decode_stage(separator=f.path_separator)]})
        await db.command({'create':'inline_search_view','viewOn':'search_inline','pipeline':[decode_stage(nodes='sn',separator=f.path_separator)]})
        schemas['composition']['collection']='inline_base_view';schemas['search']['collection']='inline_search_view'
        actual_inline=await run()
        if 'ORDER BY' in query:
            assert actual_inline['rows']==expected.rows
        else:
            assert bag(actual_inline['rows'])==bag(expected.rows)
        await db.inline_base_view.drop();await db.inline_search_view.drop()


@pytest.mark.asyncio
async def test_native_inline_decoder_rejects_malformed_identity(case):
    from pymongo.errors import OperationFailure
    db,_,base,_,f,_=case
    packed=pack_document(base,separator=f.path_separator)
    for mutation in ['version','mixed','token']:
        invalid=deepcopy(packed)
        if mutation=='version':invalid['_rps_path_encoding']='unknown'
        elif mutation=='mixed':invalid['cn'][0]['pi']=[0]
        else:invalid['cn'][0]['p']='1[true]'
        await db.invalid_inline.replace_one({'_id':invalid['_id']},invalid,upsert=True)
        with pytest.raises(OperationFailure):
            await db.invalid_inline.aggregate([decode_stage(separator=f.path_separator)]).to_list(None)
