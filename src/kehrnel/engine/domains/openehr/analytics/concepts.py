"""Versioned clinical code sets and bounded, explainable concept expansion.

A code set is an explicitly reviewed mapping artifact, not a terminology server.
External SNOMED expansions are consumed through the provider adapter.
"""
from copy import deepcopy
from datetime import datetime, timezone
from pathlib import Path
import json, os, re
from .source import digest
from . import terminology

MAX_CODES=512
MAX_BYTES=2*1024*1024


def checked_text(value,name,limit=300):
    if not isinstance(value,str) or not value.strip() or len(value)>limit:raise ValueError('Invalid '+name)
    return value.strip()


def validate_bundle(value):
    if not isinstance(value,dict) or set(value)-{'contract','id','version','status','provenance','concepts'} or value.get('contract')!='openehr-analytics-concepts/v1':raise ValueError('Use the versioned analytics concept contract')
    if len(json.dumps(value).encode())>MAX_BYTES:raise ValueError('Concept bundle exceeds its bounded import size')
    value=deepcopy(value)
    for key in ('id','version'):value[key]=checked_text(value.get(key),key,100)
    if value.get('status') not in ('synthetic','draft','reviewed'):raise ValueError('Concept status must be synthetic, draft or reviewed')
    provenance=value.get('provenance')
    if not isinstance(provenance,dict) or set(provenance)-{'source','release','reviewer','reviewed_at','notes','recorded_version_policy'}:raise ValueError('Declare concept provenance')
    for key in ('source','release'):checked_text(provenance.get(key),'provenance '+key,1000)
    if value['status']=='reviewed':
        checked_text(provenance.get('reviewer'),'reviewer')
        try:datetime.fromisoformat(provenance.get('reviewed_at','').replace('Z','+00:00'))
        except ValueError:raise ValueError('Reviewed mappings need a review date') from None
    concepts=value.get('concepts')
    if not isinstance(concepts,list) or not 1<=len(concepts)<=5000:raise ValueError('Import 1–5000 concepts')
    ids=set()
    for c in concepts:
        if not isinstance(c,dict) or set(c)-{'id','label','description','parents','bindings','codings'}:raise ValueError('Invalid concept definition')
        if not isinstance(c.get('id'),str) or not re.fullmatch(r'[a-z][a-z0-9_.-]{0,99}',c['id']) or c['id'] in ids:raise ValueError('Concept IDs must be stable and unique')
        ids.add(c['id']);checked_text(c.get('label'),'concept label');checked_text(c.get('description'),'concept meaning',2000)
        if not isinstance(c.get('bindings'),list) or not c['bindings'] or len(c['bindings'])!=len(set(c['bindings'])) or any(not isinstance(k,str) or not re.fullmatch(r'[a-z][a-z0-9_]*(?:\.[a-z][a-z0-9_]*)+',k) for k in c['bindings']):raise ValueError('Bind each concept to explicit business variables')
        if not isinstance(c.get('parents'),list) or any(not isinstance(k,str) for k in c['parents']):raise ValueError('Declare concept parents')
        if not isinstance(c.get('codings'),list) or len(c['codings'])>5000:raise ValueError('Declare a bounded list of qualified codings')
        seen=set()
        for item in c['codings']:
            if not isinstance(item,dict) or set(item)!={'coding','relationship','evidence'} or item['relationship'] not in ('equivalent','narrower'):raise ValueError('Mappings require an explicit equivalence or narrower relationship and evidence')
            item['coding']=terminology.identity(item['coding']);checked_text(item['evidence'],'mapping evidence',1000)
            key=digest(item['coding'])
            if key in seen:raise ValueError('Duplicate coding within a concept')
            seen.add(key)
    graph={c['id']:c['parents'] for c in concepts};visiting=set();done=set()
    def visit(key):
        if key not in graph:raise ValueError('Unknown parent concept')
        if key in visiting:raise ValueError('Concept hierarchy contains a cycle')
        if len(visiting)>=128:raise ValueError('Concept hierarchy exceeds the supported review depth')
        if key in done:return
        visiting.add(key)
        for parent in graph[key]:visit(parent)
        visiting.remove(key);done.add(key)
    for key in graph:visit(key)
    return value


class ConceptRegistry:
    def __init__(self, bundles=()):
        self.bundles = {}
        for candidate in bundles:
            value = validate_bundle(candidate)
            self.bundles[digest(value)] = value
    def expand(self,reference,field,limit=MAX_CODES):
        if not isinstance(reference,dict) or set(reference)!={'concept','revision','include_descendants'} or type(reference['include_descendants']) is not bool:raise ValueError('Select a versioned concept and its descendant scope')
        if not isinstance(reference['revision'],str) or not isinstance(reference['concept'],str):raise ValueError('Invalid concept reference')
        bundle=self.bundles.get(reference['revision'])
        if bundle is None:raise ValueError('The pinned terminology bundle is unavailable; import that revision rather than silently switching releases')
        if bundle['status']=='draft':raise ValueError('Draft concept mappings cannot execute; review and publish a new revision')
        concepts={c['id']:c for c in bundle['concepts']};root=concepts.get(reference['concept'])
        if root is None or field not in root['bindings']:raise ValueError('This concept is not bound to the selected business variable')
        selected={root['id']}
        if reference['include_descendants']:
            while True:
                added={c['id'] for c in concepts.values() if any(p in selected for p in c['parents'])}-selected
                if not added:break
                selected.update(added)
        codings={};included=[]
        for key in sorted(selected):
            c=concepts[key]
            if field not in c['bindings']:raise ValueError('A descendant has an incompatible business binding; review the concept catalog')
            for item in c['codings']:
                if item['relationship']=='narrower' and not reference['include_descendants']:continue
                codings[digest(item['coding'])]=deepcopy(item['coding'])
                included.append({'concept':key,**deepcopy(item)})
                if len(codings)>limit:raise ValueError('Concept expansion exceeds the internal code budget; choose a narrower concept or a dedicated query profile')
        if not codings:raise ValueError('The selected concept has no executable codes in this scope')
        values=sorted(codings.values(),key=lambda c:json.dumps(c,sort_keys=True))
        return values,{'reference':deepcopy(reference),'label':root['label'],'description':root['description'],'status':bundle['status'],'provenance':deepcopy(bundle['provenance']),'concepts':sorted(selected),'codes':included,'code_count':len(values),'expansion_digest':digest(values),'field':field}
    def choices(self,field):
        out=[]
        for revision,b in self.bundles.items():
            if b['status']=='draft':continue
            for c in b['concepts']:
                if field in c['bindings']:
                    value={'concept':c['id'],'revision':revision,'include_descendants':True}
                    out.append({'key':json.dumps(value,sort_keys=True,separators=(',',':')),'value':value,'label':c['label'],'field':field,'catalog':b['id'],'description':field+' · '+b['id']+' '+b['version']+' · '+b['status']})
        return sorted(out,key=lambda c:(c['label'],c['key']))


def registry(pilot):
    return pilot.concept_registry


def code_limit(pilot):
    try:limit=int(pilot.config.get('TERMINOLOGY_MAX_CODES',MAX_CODES))
    except (ValueError,TypeError):raise ValueError('TERMINOLOGY_MAX_CODES must be an integer') from None
    if not 1<=limit<=512:raise ValueError('TERMINOLOGY_MAX_CODES must be between 1 and 512')
    return limit


def resolve_query(pilot,payload,dataset=False):
    result=deepcopy(payload);explanations=[];variables={v['key']:v for v in pilot.published_catalog['variables']}
    filters=result.get('filters',[])
    if not isinstance(filters,list):return result,explanations
    for f in filters:
        if not isinstance(f,dict) or f.get('op')!='concept':continue
        key=f.get('field')
        if dataset:
            prefixes={'facts':'clinical.','activity':'business.'};data=result.get('dataset')
            if isinstance(key,str) and key.startswith(prefixes.get(data,'\x00')):key=key[len(prefixes[data]):]
            else:
                path=key.removeprefix('patient.') if isinstance(key,str) else ''
                key=next((v['key'] for v in variables.values() if v.get('source')=='patient_metadata' and v.get('metadata_field')==path),None)
        if key not in variables or variables[key]['type']!='coded':raise ValueError('Concept filters require a registered coded business variable')
        codes,explanation=registry(pilot).expand(f.get('value'),key,code_limit(pilot))
        if explanation['status']=='synthetic' and not pilot.publication['dataset'].startswith('synthetic'):raise ValueError('Synthetic concept mappings are restricted to synthetic data')
        f.update(op='in_codes',value=codes);explanations.append(explanation)
    return result,explanations
