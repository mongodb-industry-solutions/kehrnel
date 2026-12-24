"""Pinned public corpus audit and localhost benchmark; never touches a user store.

PYTHONPATH=src:. python scripts/rps_public_integrity.py --corpus-dir /tmp/rps-corpus --download --output /tmp/rps-audit.json
Add --mongo-uri mongodb://127.0.0.1:27147/?replicaSet=integrity-test for a disposable integration benchmark.
Add --reference <commit> to load only the original changed modules in this process.
"""
from __future__ import annotations
import argparse
import asyncio
from collections import Counter
from copy import deepcopy
import hashlib
import importlib
import io
import json
from pathlib import Path
import statistics
import subprocess
import sys
import tarfile
from time import perf_counter
from urllib.request import urlopen
from uuid import uuid4
import zipfile

SDK_URL='https://repo.maven.apache.org/maven2/org/ehrbase/openehr/sdk/test-data/2.37.0/test-data-2.37.0.jar'
SDK_SHA='2e8bf603e7b52358a2d67ef4f88fdaeab1f1720643147db220b3c23d466671e8'
INTEGRATION_COMMIT='71960e84fb6e1a9737f70636934f2f57e34fefdb'
INTEGRATION_URL=f'https://codeload.github.com/ehrbase/integration-tests/tar.gz/{INTEGRATION_COMMIT}'
INTEGRATION_SHA='a2bd4bd271cbd94697c99dfc8c3711179eaf97416199550ec480924d059eeb55'
REPO=Path(__file__).resolve().parents[1]


def sha(data): return hashlib.sha256(data).hexdigest()


def download(directory):
    directory.mkdir(parents=True,exist_ok=True)
    archives=[('test-data-2.37.0.jar',SDK_URL,SDK_SHA),('integration-tests-71960e84.tar.gz',INTEGRATION_URL,INTEGRATION_SHA)]
    for name,url,digest in archives:
        target=directory/name
        if not target.exists(): target.write_bytes(urlopen(url,timeout=60).read())
        if sha(target.read_bytes()) != digest: raise ValueError(f'Pinned archive digest mismatch: {name}')
    with zipfile.ZipFile(directory/archives[0][0]) as archive:
        for name in archive.namelist():
            if (name.startswith('operationaltemplate/') and name.endswith('.opt')) or (name.startswith('composition/canonical_json/') and name.endswith('.json')):
                target=directory/'sdk'/name;target.parent.mkdir(parents=True,exist_ok=True);target.write_bytes(archive.read(name))
    with tarfile.open(directory/archives[1][0]) as archive:
        for member in archive:
            relative=Path(member.name).parts[1:]
            if not relative or '..' in relative: continue
            name='/'.join(relative)
            if member.isfile() and ((name.startswith('tests/robot/_resources/test_data_sets/valid_templates/') and name.endswith('.opt')) or (name.startswith('tests/robot/_resources/test_data_sets/compositions/CANONICAL_JSON/') and name.endswith('.json')) or name=='LICENSE'):
                target=directory/'integration'/name;target.parent.mkdir(parents=True,exist_ok=True);target.write_bytes(archive.extractfile(member).read())


def load_reference(reference):
    # A minimal module overlay, not a duplicate checkout or repository backup.
    for relative in ['ingest/flattener.py','ingest/unflattener.py','query/contains_clause.py','query/transformers/pipeline_builder.py','query/transformers/archetype_resolver.py']:
        module_name='kehrnel.engine.strategies.openehr.rps_dual.'+relative[:-3].replace('/','.')
        module=importlib.import_module(module_name)
        path='src/kehrnel/engine/strategies/openehr/rps_dual/'+relative
        source=subprocess.check_output(['git','show',f'{reference}:{path}'],cwd=REPO,text=True)
        exec(compile(source,f'<{reference}:{path}>','exec'),module.__dict__)
    # Modules may import these classes while loading the overlay dependencies.
    # Replace cached class references as well; no source files are modified.
    replaced = ['ingest.flattener','ingest.unflattener','query.transformers.pipeline_builder','query.transformers.archetype_resolver']
    targets = {f'kehrnel.engine.strategies.openehr.rps_dual.{name}': importlib.import_module(f'kehrnel.engine.strategies.openehr.rps_dual.{name}') for name in replaced}
    for name, consumer in list(sys.modules.items()):
        if not name.startswith('kehrnel.') or consumer is None: continue
        for key, value in list(vars(consumer).items()):
            owner = targets.get(getattr(value, '__module__', None))
            if isinstance(value, type) and owner is not None:
                replacement = getattr(owner, value.__name__, None)
                if replacement is not None: setattr(consumer, key, replacement)


def walk(value,path=()):
    if isinstance(value,dict):
        yield path,value
        for key,child in value.items():yield from walk(child,(*path,key))
    elif isinstance(value,list):
        for index,child in enumerate(value):yield from walk(child,(*path,index))


def differences(left,right,path=''):
    if type(left) is not type(right): return [path or '/']
    if isinstance(left,dict):
        return [path+'/'+str(key) for key in left.keys()^right.keys()]+[p for key in left.keys()&right.keys() for p in differences(left[key],right[key],path+'/'+str(key))]
    if isinstance(left,list):
        return ([path+'/length'] if len(left)!=len(right) else [])+[p for index,(a,b) in enumerate(zip(left,right)) for p in differences(a,b,path+'/'+str(index))]
    return [] if left==right else [path or '/']


from kehrnel.engine.domains.openehr.testing.runner import fields_for


def fixture_records(directory):
    from kehrnel.engine.domains.openehr.templates import TemplateParser,kehrnelValidator
    from kehrnel.api.domains.openehr.validation import validate_rm
    sources=[('sdk',SDK_URL,'2.37.0'),('integration',INTEGRATION_URL,INTEGRATION_COMMIT)]
    templates=[]; records=[]; seen=set(); accepted=[]
    for source,url,revision in sources:
        for path in sorted((directory/source).rglob('*.opt')):
            record={'source':url,'revision':revision,'path':str(path.relative_to(directory/source)),'sha256':sha(path.read_bytes())}
            try:
                parser=TemplateParser(path)
                record.update(template_id=parser.template_id,root_archetype=parser.tree.findtext('.//{http://schemas.openehr.org/v1}definition/{http://schemas.openehr.org/v1}archetype_id/{http://schemas.openehr.org/v1}value'))
                record['parse']='passed';templates.append((source,path,record,kehrnelValidator(parser)))
            except Exception as exc:record.update(parse='failed',error=type(exc).__name__)
            records.append(record)
    for source,url,revision in sources:
        for path in sorted((directory/source).rglob('*.json')):
            content=path.read_bytes();digest=sha(content)
            record={'source':url,'revision':revision,'path':str(path.relative_to(directory/source)),'sha256':digest}
            records.append(record)
            if digest in seen:record['exclusion']='duplicate content';continue
            seen.add(digest)
            try:original=json.loads(content)
            except Exception:record['exclusion']='invalid JSON';continue
            if not isinstance(original,dict) or original.get('_type')!='COMPOSITION':record['exclusion']='not a canonical COMPOSITION';continue
            template=original.get('archetype_details',{}).get('template_id',{}).get('value')
            record.update(template_id=template,root_archetype=original.get('archetype_node_id'))
            try:validate_rm(original,'Composition');record['rm_validation']='passed'
            except Exception as exc:record.update(rm_validation='failed',rm_error=getattr(exc,'detail',type(exc).__name__))
            matches=[item for item in templates if item[2].get('template_id')==template]
            outcomes=[]
            for candidate_source,opt,metadata,validator in matches:
                try:
                    issues=validator.validate(original);errors=[i for i in issues if str(i.severity.value).lower()=='error']
                    outcomes.append({'sha256':metadata['sha256'],'path':metadata['path'],'root_matches':metadata.get('root_archetype')==original.get('archetype_node_id'),'errors':len(errors),'codes':dict(Counter(i.code for i in errors))})
                except Exception as exc:outcomes.append({'sha256':metadata['sha256'],'path':metadata['path'],'error':type(exc).__name__})
            record['opt_candidates']=outcomes
            valid=[item for item in outcomes if item.get('errors')==0 and item['root_matches']]
            record['opt_validation']='passed' if valid else 'failed' if matches else 'no matching template'
            record['inclusion']='validated corpus' if valid and record['rm_validation']=='passed' else 'diagnostic fixture only'
            # Preserve both invalid public reproductions and strictly validated records.
            accepted.append((path,original,record))
    return records,accepted


def audit(directory):
    from bson import BSON
    from kehrnel.engine.strategies.openehr.rps_dual.ingest.flattener import CompositionFlattener
    from kehrnel.engine.strategies.openehr.rps_dual.ingest.unflattener import CompositionUnflattener
    records,compositions=fixture_records(directory)
    shortcuts=json.loads((REPO/'src/kehrnel/engine/strategies/openehr/rps_dual/bundles/shortcuts/shortcuts.json').read_text())
    totals={}
    for profile,options in [('negative_int',{'strategy':'negative_int'}),('compact_significant',{'strategy':'compact_prefix','compact_prefix_convention':'significant_digits'}),('compact_leading_zeros',{'strategy':'compact_prefix','compact_prefix_convention':'leading_zeros'}),('literal',{'strategy':'literal'})]:
        summary={'transformed':0,'lossless':0,'search_equal':0,'primary_search_equal':0,'errors':[],'mismatches':[],'transform_ms':[],'reconstruct_ms':[],'rebuild_ms':[],'bson_bytes':0}
        for path,original,record in compositions:
            template=record['template_id'] or original.get('archetype_node_id') or 'unknown'
            f=CompositionFlattener(None,{'apply_shortcuts':True,'paths':{'separator':':'},'collections':{'compositions':{'encodingProfile':'profile.codedpath'},'search':{'encodingProfile':'profile.search_shortcuts'}}},'',mappings_content={'templates':[{'templateId':template,'fields':fields_for(original)}]},coding_opts={'atcodes':options})
            f.shortcut_keys=shortcuts['keys'];f.shortcut_vals=shortcuts['values'];f._refresh_codec()
            try:
                started=perf_counter();base,live=f.transform_composition({'_id':'public::test::1','ehr_id':'public-ehr','canonicalJSON':deepcopy(original)})
                summary['transform_ms'].append((perf_counter()-started)*1000)
                base=BSON.encode(base).decode();summary['bson_bytes']+=len(BSON.encode(base));summary['transformed']+=1
                started=perf_counter();reconstructed=CompositionUnflattener.from_flattener(f).unflatten(base)
                summary['reconstruct_ms'].append((perf_counter()-started)*1000)
                diff=differences(original,reconstructed)
                if not diff:summary['lossless']+=1
                else:summary['mismatches'].append({'path':record['path'],'count':len(diff),'paths':diff})
                primary=f.project_search_document(base)
                if (live is None and primary is None) or (live is not None and primary is not None and BSON.encode(live)==BSON.encode(primary)):summary['primary_search_equal']+=1
                started=perf_counter();rebuilt=f.project_search_from_flattened(base)
                summary['rebuild_ms'].append((perf_counter()-started)*1000)
                if (live is None and rebuilt is None) or (live is not None and rebuilt is not None and BSON.encode(live)==BSON.encode(rebuilt)):summary['search_equal']+=1
            except Exception as exc:summary['errors'].append({'path':record['path'],'error':type(exc).__name__,'message':str(exc)})
        for metric in ['transform_ms','reconstruct_ms','rebuild_ms']:
            summary[metric]=distribution(summary[metric])
        totals[profile]=summary
    return {'archives':{'sdk':SDK_SHA,'integration':INTEGRATION_SHA},'records':records,'compositions':len(compositions),'validated_compositions':sum(r['inclusion']=='validated corpus' for _,_,r in compositions),'profiles':totals}


def deep_size(value, seen=None):
    seen = seen if seen is not None else set()
    if id(value) in seen: return 0
    seen.add(id(value)); size = sys.getsizeof(value)
    if isinstance(value, dict): size += sum(deep_size(k,seen)+deep_size(v,seen) for k,v in value.items())
    elif isinstance(value, (list,tuple,set)): size += sum(deep_size(v,seen) for v in value)
    return size


def distribution(values):
    values=sorted(values)
    return {'n':len(values),'p50':statistics.median(values) if values else None,'p95':values[max(0,(95*len(values)+99)//100-1)] if values else None,'total':sum(values)}


async def benchmark(uri):
    from bson import BSON
    from motor.motor_asyncio import AsyncIOMotorClient
    from kehrnel.engine.core.types import StrategyContext
    from kehrnel.engine.strategies.openehr.rps_dual.strategy import MANIFEST,RPSDualStrategy
    from kehrnel.engine.strategies.openehr.rps_dual.ingest.flattener import CompositionFlattener
    from kehrnel.engine.strategies.openehr.rps_dual.ingest.unflattener import CompositionUnflattener
    from kehrnel.engine.domains.openehr.testing import load_json
    public_weight=lambda:load_json('public/compositions/composition_feeder_audit_in_element.json')
    PATH='o/data[at0002]/events[at0003]/state[at0008]/items[at0025]/value/value'
    FROM='FROM EHR e CONTAINS COMPOSITION c CONTAINS OBSERVATION o[openEHR-EHR-OBSERVATION.body_weight.v2]'
    # Reject non-local URIs: this runner has no production-database mode.
    from urllib.parse import urlsplit
    if urlsplit(uri).hostname not in {'127.0.0.1','localhost','::1'}:raise ValueError('Benchmark requires a disposable localhost MongoDB')
    client=AsyncIOMotorClient(uri,serverSelectionTimeoutMS=3000);db=client['rps_public_benchmark_'+uuid4().hex]
    try:
        original=public_weight();template=original['archetype_details']['template_id']['value']
        f=CompositionFlattener(None,{'apply_shortcuts':True,'collections':{'compositions':{'encodingProfile':'profile.codedpath'},'search':{'encodingProfile':'profile.search_shortcuts'}}},'',mappings_content={'templates':[{'templateId':template,'fields':fields_for(original)}]},coding_opts={'atcodes':{'strategy':'compact_prefix','compact_prefix_convention':'leading_zeros'}})
        shortcuts=json.loads((REPO/'src/kehrnel/engine/strategies/openehr/rps_dual/bundles/shortcuts/shortcuts.json').read_text());f.shortcut_keys=shortcuts['keys'];f.shortcut_vals=shortcuts['values'];f._refresh_codec()
        bases=[];mirrors=[];timings={key:[] for key in ['transform','reconstruct','projection','rebuild','insert','patient_query','cross_patient_query']}
        for iteration in range(40):
            started=perf_counter();base,mirror=f.transform_composition({'_id':f'bench-{iteration}::test::1','ehr_id':f'ehr-{iteration%2}','canonicalJSON':deepcopy(original)})
            timings['transform'].append((perf_counter()-started)*1000);bases.append(BSON.encode(base).decode());mirrors.append(mirror)
            started=perf_counter();CompositionUnflattener.from_flattener(f).unflatten(bases[-1]);timings['reconstruct'].append((perf_counter()-started)*1000)
            for method,key in [(f.project_search_document,'projection'),(f.project_search_from_flattened,'rebuild')]:
                started=perf_counter();method(bases[-1]);timings[key].append((perf_counter()-started)*1000)
        started=perf_counter();await db.compositions_rps.insert_many(bases);await db.compositions_search.insert_many(mirrors);timings['insert'].append((perf_counter()-started)*1000)
        await db.compositions_rps.create_index([('ehr_id',1),('cn.p',1)])
        await db.compositions_search.create_index('ehr_id')
        await db['_codes'].insert_one({'_id':'ar_code','items':{**f.path_codec.ar_codes,**f.path_codec.at_codes}})
        await db['_shortcuts'].insert_one({'_id':'shortcuts','keys':f.shortcut_keys,'values':f.shortcut_vals})
        class Storage:
            def __init__(self):self.db=db
            async def find_one(self,name,match):return await db[name].find_one(match)
            async def aggregate(self,name,pipeline):return await db[name].aggregate(pipeline,maxTimeMS=30000).to_list(None)
        config=deepcopy(MANIFEST.default_config);config.setdefault('transform',{}).setdefault('coding',{})['atcodes']={'strategy':'compact_prefix','compact_prefix_convention':'leading_zeros'}
        context=StrategyContext(environment_id=db.name,config=config,adapters={'storage':Storage()},manifest=MANIFEST,meta={});strategy=RPSDualStrategy();plans={}
        for key,scope in [('patient_query',"e/ehr_id/value='ehr-0' AND "),('cross_patient_query','')]:
            plans[key]=await strategy.compile_query(context,'openehr',{'raw_aql':f"SELECT {PATH} AS measure {FROM} WHERE {scope}{PATH}='during pregnancy'"})
        results={}
        for iteration in range(25):
            for key in (list(plans) if iteration%2 else list(reversed(plans))):
                started=perf_counter();result=await strategy.execute_query(context,plans[key]);elapsed=(perf_counter()-started)*1000
                if iteration>=5:timings[key].append(elapsed)
                results[key]={'rows':len(result.result_set['rows']),'values':dict(Counter(row[0] for row in result.result_set['rows']))}
        stats={name:await db.command('collStats',name) for name in ['compositions_rps','compositions_search']}
        return {'mongo_version':(await client.server_info())['version'],'compositions':len(bases),'results':results,'timings_ms':{key:distribution(value) for key,value in timings.items()},'bson_bytes':{name:sum(len(BSON.encode(d)) for d in docs) for name,docs in [('base',bases),('search',mirrors)]},'index_bytes':{name:value['totalIndexSize'] for name,value in stats.items()},'dictionary_memory_bytes':deep_size(f.code_book),'dictionary_json_bytes':len(json.dumps(f.code_book).encode()),'transform_compositions_per_second':len(bases)*1000/sum(timings['transform']),'scope':'localhost, one public fixture, 40 compositions; 5 query warmups and 20 measured runs; excludes Atlas Search'}
    finally:await client.drop_database(db.name);client.close()


def main():
    parser=argparse.ArgumentParser();parser.add_argument('--corpus-dir',type=Path,required=True);parser.add_argument('--download',action='store_true');parser.add_argument('--reference');parser.add_argument('--mongo-uri');parser.add_argument('--output',type=Path,required=True);args=parser.parse_args()
    if args.download:download(args.corpus_dir)
    if args.reference:load_reference(args.reference)
    result=audit(args.corpus_dir);result['reference']=args.reference or 'working tree'
    args.output.write_text(json.dumps(result,indent=2,default=str)+'\n')
    if args.mongo_uri:result['benchmark']=asyncio.run(benchmark(args.mongo_uri))
    args.output.write_text(json.dumps(result,indent=2,default=str)+'\n')
    print(json.dumps({key:result[key] for key in ['reference','compositions','validated_compositions']},indent=2))
    print(json.dumps({name:{key:profile[key] for key in ['transformed','lossless','search_equal']} for name,profile in result['profiles'].items()},indent=2))

if __name__=='__main__':main()
