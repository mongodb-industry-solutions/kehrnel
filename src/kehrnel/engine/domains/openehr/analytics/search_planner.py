"""Shared typed Search selection and bounded dimension-first cohort resolution."""
from copy import deepcopy
from dataclasses import dataclass
from datetime import datetime
from decimal import Decimal
from time import perf_counter
from bson import BSON
from .query_budget import QueryAdmissionError


@dataclass(frozen=True)
class SearchSettings:
    partitions: int=1
    max_variables: int=256
    cohort_ids: int=10000
    cohort_bytes: int=1000000
    cohort_ms: int=3000

    @classmethod
    def from_config(cls,config):
        def integer(key,default,maximum):
            try:value=int(config.get(key,default))
            except (TypeError,ValueError):raise ValueError(key+' must be an integer') from None
            if not 1<=value<=maximum:raise ValueError(key+' is outside the internal configuration range')
            return value
        partitions=integer('SEARCH_NUM_PARTITIONS',1,4)
        if partitions not in (1,2,4):raise ValueError('SEARCH_NUM_PARTITIONS must be 1, 2 or 4; partitions require dedicated Search Nodes')
        return cls(partitions,integer('SEARCH_MAX_VARIABLES',256,10000),
                   integer('SEARCH_COHORT_MAX_IDS',10000,100000),
                   integer('SEARCH_COHORT_MAX_BYTES',1000000,8000000),
                   integer('SEARCH_COHORT_MAX_TIME_MS',3000,10000))


def field_types(definition):
    result={}
    def walk(fields,prefix=''):
        for name,mapping in fields.items():
            path=prefix+'.'+name if prefix else name
            for variant in mapping if isinstance(mapping,list) else [mapping]:
                if variant.get('type')=='document':walk(variant.get('fields',{}),path)
                else:result.setdefault(path,set()).add(variant.get('type'))
    walk(definition.get('mappings',{}).get('fields',{}))
    return result


def _typed(value,types):
    if isinstance(value,bool):return 'boolean' in types
    if isinstance(value,datetime):return 'date' in types
    if isinstance(value,str):return 'token' in types
    if isinstance(value,(int,float)):
        decimal=Decimal(str(value))
        return 'number' in types and decimal.is_finite() and abs(decimal)<Decimal('1e15') and len(decimal.normalize().as_tuple().digits)<=15
    return False


def push_match(match,types):
    """Push supported conjunctions; an OR is pushed only when every branch is safe."""
    clauses=[];residual=[]
    for path,value in match.items():
        if path=='$and':
            for item in value:
                found,left=push_match(item,types);clauses.extend(found)
                if left:residual.append(left)
        elif path=='$or':
            branches=[push_match(item,types) for item in value]
            if branches and all(parts and not left for parts,left in branches):
                clauses.append({'compound':{'should':[{'compound':{'filter':parts}} for parts,_ in branches],'minimumShouldMatch':1}})
            else:residual.append({path:value})
        elif path.startswith('$'):
            residual.append({path:value})
        else:
            operations=value if isinstance(value,dict) else {'$eq':value}
            pending={}
            for op,target in operations.items():
                supported=types.get(path,set())
                if op=='$eq' and _typed(target,supported):clauses.append({'equals':{'path':path,'value':target}})
                elif op in ('$gte','$gt','$lte','$lt') and isinstance(target,(int,float,datetime)) and not isinstance(target,bool) and _typed(target,supported):
                    clauses.append({'range':{'path':path,op[1:]:target}})
                elif op=='$in' and isinstance(target,list) and target and all(_typed(item,supported) for item in target):
                    clauses.append({'in':{'path':path,'value':target}})
                else:pending[op]=target
            if pending:residual.append({path:pending})
    return clauses,({'$and':residual} if residual else {})


def strip_patient_prefix(match):
    result={}
    for key,value in match.items():
        if key in ('$and','$or'):result[key]=[strip_patient_prefix(item) for item in value]
        elif key.startswith('patient.'):result[key[8:]]=deepcopy(value)
        else:raise ValueError('Patient cohort filters must refer to patient metadata')
    return result


def resolve_cohort(pilot,predicate,settings):
    started=perf_counter()
    collection=pilot.db[pilot.publication['collections']['patients']]
    info={'mode':'resolving','criteria':deepcopy(predicate),'key_budget':settings.cohort_ids,'byte_budget':settings.cohort_bytes}
    try:
        cursor=collection.find(predicate,{'_id':1})
        if hasattr(pilot, 'strategy_config'):
            from .serving import require_indexed_scope
            cursor=cursor.hint(require_indexed_scope(collection,predicate,'patients')).collation({'locale':'simple'})
        cursor=cursor.limit(settings.cohort_ids+1).max_time_ms(settings.cohort_ms)
        try:rows=list(cursor)
        finally:cursor.close()
        ids=sorted((row['_id'] for row in rows),key=str)
        size=len(BSON.encode({'ids':ids}))
        info.update(owners=len(ids),payload_bytes=size,elapsed_ms=round((perf_counter()-started)*1000,2))
        if len(ids)>settings.cohort_ids or size>settings.cohort_bytes:
            info.update(mode='deferred',reason='The patient-key result exceeds the internal cohort budget',owner_count='lower bound')
            return None,info
        info.update(mode='patient_first',owner_count='exact')
        return ids,info
    except Exception:
        info.update(mode='deferred',reason='Patient cohort resolution did not complete within its read budget',elapsed_ms=round((perf_counter()-started)*1000,2))
        return None,info


def plan_selection(pilot,key,match,patient_predicate=None,*,engine='auto',text='',text_fields=None):
    """Return first-stage selection; callers retain exact clinical/patient rechecks."""
    if engine not in ('auto','native','search'):raise ValueError('Unsupported selection engine')
    if text and engine=='native':raise ValueError('Full-text search requires automatic or Search execution')
    match=deepcopy(match);patient_predicate=patient_predicate or {}
    settings=SearchSettings.from_config(pilot.config)
    native=pilot.db is not None and pilot.publication.get('stored_in_mongodb')
    info={'requested_engine':engine,'engine':'native','cohort':{'mode':'not_needed'},'search_filters':[],'residual_predicates':deepcopy(match)}
    if not native:
        if engine=='search' or text:raise ValueError('Atlas Search requires a connected, published MongoDB generation')
        info['routing']='Local reference execution'
        return [{'$match':match}],info
    if key not in ('facts','activity'):
        if engine=='search' or text:raise ValueError('Search selection uses the clinical facts collection')
        info['routing']='Native collection selection'
        return [{'$match':match}],info
    if patient_predicate:
        ids,cohort=resolve_cohort(pilot,patient_predicate,settings);info['cohort']=cohort
        if ids is not None:
            if not ids:
                info.update(routing='Patient cohort is empty',residual_predicates={})
                return [{'$match':{'_id':{'$in':[]}}}],info
            match={'$and':[match,{'context.patient_id':{'$in':ids}}]} if match else {'context.patient_id':{'$in':ids}}
        elif not match:
            raise QueryAdmissionError('The patient cohort is too broad or unavailable for interactive selection. Add patient or clinical filters; no fact aggregation was started.',{'state':'rejected','method':'Patient cohort resolution','cohort':cohort})
    wants_search=key=='facts' and (engine in ('auto','search') or bool(text))
    index=None
    if wants_search:
        try:
            indexes=list(pilot.db[pilot.publication['collections']['facts']].list_search_indexes('business_facts'))
            index=next((i for i in indexes if i.get('queryable') and i.get('status')=='READY'),None)
            if hasattr(pilot, 'strategy_config'):
                from .search import search_plan
                desired = search_plan(pilot.strategy_config)
                actual = (index or {}).get('latestDefinition') or (index or {}).get('definition')
                if not desired or actual != desired[0]['definition']:
                    index = None
        except Exception:
            index=None
    definition=(index or {}).get('latestDefinition') or (index or {}).get('definition') or {}
    types=field_types(definition)
    pushed,residual=push_match(match,types)
    if index and types and (pushed or text or engine=='search'):
        compound={'filter':pushed or [{'exists':{'path':'context.event_at'}}]}
        if text:
            from .projection import Catalog
            from .queries import validate_query,search_stage
            catalog=Catalog(pilot.published_catalog)
            query=validate_query({'view':'records','engine':'search','text':text,**({'text_fields':text_fields} if text_fields else {})},catalog)
            must=search_stage(query,catalog,'business_facts')['$search']['compound']['must']
            if any('string' not in types.get(path,set()) for path in must[0]['text']['path']):
                raise ValueError('The Search index does not yet cover the selected clinical text fields; update its definition')
            compound['must']=must
        info.update(engine='search',routing='Typed Atlas Search selection',search_filters=deepcopy(compound['filter']),residual_predicates=residual)
        if patient_predicate:info['cohort']['patient_predicates_retained']=True
        return [{'$search':{'index':'business_facts','compound':compound}}]+([{'$match':match}] if match else []),info
    if engine=='search' or text:
        raise ValueError('The business_facts Search index is not ready with its typed mappings; create/update it or choose automatic execution')
    info.update(routing='Native selection; Search unavailable or no eligible indexed predicate',residual_predicates=match)
    return [{'$match':match}],info
