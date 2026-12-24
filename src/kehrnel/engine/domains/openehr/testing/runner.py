"""Run packaged AQL contracts in unique disposable MongoDB test stores."""
import asyncio
from collections import Counter
from copy import deepcopy
from pathlib import Path
import re
from urllib.parse import urlsplit
from uuid import uuid4
from . import load_json


def walk(value):
    if isinstance(value,dict):
        yield value
        for child in value.values():yield from walk(child)
    elif isinstance(value,list):
        for child in value:yield from walk(child)


def fields_for(original):
    fields={}
    def visit(value,path=''):
        if isinstance(value,dict):
            if value.get('_type')=='ELEMENT' and isinstance(value.get('value'),dict):
                fields[path+'/value']={'path':path+'/value','extract':'value','rmType':value['value'].get('_type')}
            for key,child in value.items():
                children=child if isinstance(child,list) else [child]
                for item in children:
                    if isinstance(item,dict):
                        selector=item.get('archetype_node_id')
                        visit(item,path+'/'+key+(f'[{selector}]' if selector else ''))
    visit(original)
    return list(fields.values())


def source_document(seed):
    original=load_json(seed['file'])
    original.setdefault('uid',{})['value']=seed['compositionId']
    def merge(target,changes):
        for key,value in changes.items():
            if isinstance(value,dict) and isinstance(target.get(key),dict):merge(target[key],value)
            else:target[key]=deepcopy(value)
    merge(original,seed.get('overrides',{}))
    return original


def expected_rows(case,seeds):
    if 'expectedSource' not in case:return case['expectedRows']
    source=case['expectedSource']
    original=source_document(seeds[source.get('seed',0)])
    if source['kind']=='canonical':return [[original]]
    return [[node] for node in walk(original) if node.get('archetype_node_id')==source['archetype_node_id'] and node.get('value',{}).get('value')==source['value']]


def check_properties(rows,properties):
    if properties.get('clock'):
        for row in rows:
            now,date,time,dt,zone=row
            if now!=dt or date!=now[:10] or time!=now[11:19] or zone!='+00:00':return False
            if not re.fullmatch(r'\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}\.\d{3}\+00:00',now):return False
        return bool(rows)
    return True


async def run_catalog(uri,*,shortcuts=True,case_ids=None):
    from bson import BSON
    from motor.motor_asyncio import AsyncIOMotorClient
    from kehrnel.engine.core.types import StrategyContext
    from kehrnel.engine.strategies.openehr.rps_dual.strategy import RPSDualStrategy,MANIFEST
    from kehrnel.engine.strategies.openehr.rps_dual.ingest.flattener import CompositionFlattener
    from kehrnel.engine.strategies.openehr.rps_dual.config import normalize_config,build_flattener_config,build_coding_opts
    from kehrnel.persistence.mongodb.storage import MongoStorageAdapter
    if urlsplit(uri).hostname not in {'127.0.0.1','localhost','::1'}:
        raise ValueError('The disposable runner requires localhost MongoDB; export the examples for another environment')
    catalog=load_json('queries/catalog.json');cases=[case for case in catalog['cases'] if not case_ids or case['id'] in case_ids]
    client=AsyncIOMotorClient(uri,serverSelectionTimeoutMS=3000);results=[]
    for dataset in sorted({case['dataset'] for case in cases}):
        db=client['openehr_query_examples_'+uuid4().hex]
        try:
            config=load_json('config/new-store.json');config['database']=db.name;config['transform']['apply_shortcuts']=shortcuts
            cfg=normalize_config(config);seeds=catalog['datasets'][dataset]
            originals=[source_document(seed) for seed in seeds]
            mappings={}
            for original in originals:
                template=original['archetype_details']['template_id']['value']
                fields=mappings.setdefault(template,{})
                for field in fields_for(original):fields[field['path']]=field
            mapping={'templates':[{'templateId':template,'fields':list(fields.values())} for template,fields in mappings.items()]}
            f=CompositionFlattener(db,build_flattener_config(cfg),'',mappings_content=mapping,coding_opts=build_coding_opts(cfg))
            bundled_path=Path(__file__).parents[3]/'strategies/openehr/rps_dual/bundles/shortcuts/shortcuts.json'
            import json
            bundled=json.loads(bundled_path.read_text())
            # Keep the seed present in either mode: disabled shortcuts must be
            # interpreted from the stored configuration, not from this document.
            await db['_shortcuts'].insert_one(bundled)
            if shortcuts:f.shortcut_keys=bundled['keys'];f.shortcut_vals=bundled['values'];f._refresh_codec()
            for seed,original in zip(seeds,originals):
                base,mirror=await f.transform_for_storage({'_id':seed['compositionId'],'ehr_id':seed['ehrId'],'canonicalJSON':deepcopy(original),'composition_version':1,'time_committed':'2026-12-23T10:00:00Z'})
                await db.compositions_rps.insert_one(BSON.encode(base).decode())
                if mirror:await db.compositions_search.insert_one(BSON.encode(mirror).decode())
            strategy=RPSDualStrategy();context=StrategyContext(environment_id=db.name,config=config,adapters={'storage':MongoStorageAdapter(db)},manifest=MANIFEST,meta={})
            for case in [case for case in cases if case['dataset']==dataset]:
                phase='compile'
                try:
                    params=case.get('parameters',{})
                    if case.get('prepared'):
                        prepared=await strategy.prepare_query(context,{'aql':case['aql'],'parameterTypes':case.get('parameterTypes',{})})
                        plan=await strategy.compile_prepared_query(context,{'preparedQueryId':prepared['preparedQueryId'],'parameters':params})
                    else:plan=await strategy.compile_query(context,'openehr',{'raw_aql':case['aql'],'params':params})
                    phase='execute'
                    response=await strategy.execute_query(context,plan);rows=response.result_set['rows']
                    from datetime import datetime,timezone
                    from bson.int64 import Int64
                    def wire(value):
                        if isinstance(value,datetime):return (value.replace(tzinfo=timezone.utc) if value.tzinfo is None else value.astimezone(timezone.utc)).isoformat().replace('+00:00','Z')
                        if isinstance(value,Int64):return int(value)
                        if isinstance(value,dict):return {k:wire(v) for k,v in value.items()}
                        if isinstance(value,list):return [wire(v) for v in value]
                        return value
                    rows=wire(rows)
                    expected=expected_rows(case,seeds)
                    def canonical(value):
                        if isinstance(value,dict):return {key:canonical(value[key]) for key in sorted(value)}
                        if isinstance(value,list):return [canonical(v) for v in value]
                        return value
                    bag=lambda values:Counter(BSON.encode({'row':canonical(row)}) for row in values)
                    equal=check_properties(rows,case['expectedProperties']) if 'expectedProperties' in case else rows==expected if case['comparison']=='ordered' else bag(rows)==bag(expected)
                    if case.get('expectedError'):equal=False
                    results.append({'id':case['id'],'status':'passed' if equal else 'failed','rows':len(rows),'actual':rows if not equal else None})
                except Exception as exc:
                    from kehrnel.engine.core.errors import KehrnelError
                    expected=bool(case.get('expectedError')) and phase=='compile' and isinstance(exc,(ValueError,NotImplementedError,KehrnelError))
                    results.append({'id':case['id'],'status':'expected_rejection' if expected else 'failed','error':type(exc).__name__,'code':getattr(exc,'code',None),'message':str(exc)})
        finally:await client.drop_database(db.name)
    client.close()
    return {'shortcuts':shortcuts,'cases':len(results),'passed':sum(r['status']!='failed' for r in results),'results':results,'atlasSearch':'not_run'}
