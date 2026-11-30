"""Ordered 2–5 step clinical sequence compiler reused from the analytics lab."""
from copy import deepcopy
from .queries import validate_query, base_match, variable_path, filter_predicate
from .projection import Catalog, utc
from . import terminology
MAX_STEPS=5
TIME_BASES=['observation_event','recorded_entry_time','mapped_clinical_time']
def validate(value,pilot):
    allowed={'steps','first','then','within_days','allow_composition_time','min_age','limit'}
    if not isinstance(value,dict) or set(value)-allowed:raise ValueError('Choose 2–5 clinical steps and explicit time windows')
    legacy='steps' not in value
    if not legacy and any(k in value for k in ('first','then','within_days')):raise ValueError('Use steps or the legacy pair, not both')
    raw=[value.get('first'),value.get('then')] if legacy else value['steps']
    if not isinstance(raw,list) or not 2<=len(raw)<=MAX_STEPS:raise ValueError('Use 2–5 ordered clinical steps')
    catalog=Catalog(pilot.published_catalog);steps=[];semantic=[]
    from .concepts import resolve_query
    for i,step in enumerate(raw):
        allowed_step={'kind','filters','start','end','provider','template','within_days','min_days','time_from','encounter','encounter_from'}
        if not isinstance(step,dict) or set(step)-allowed_step:raise ValueError('Each step needs registered clinical fields and a bounded link')
        if not legacy and not step.get('kind'):raise ValueError('Choose a clinical record type for every step')
        clinical={k:step[k] for k in ('kind','filters','start','end','provider','template') if k in step}
        expanded,proof=resolve_query(pilot,{'view':'clinical','measure':'facts','group_by':'all',**clinical})
        q=validate_query(expanded,catalog)
        if any(catalog.variables[f['field']].get('source') for f in q['filters']):raise ValueError('Step predicates refer to recorded clinical evidence; use the separate snapshot-age filter for patient metadata')
        if q.get('kind') and not any(g['kind']==q['kind'] for t in catalog.templates.values() for g in t['groups']):raise ValueError('Choose a published clinical record type')
        if i==0 and any(k in step for k in ('within_days','min_days','time_from','encounter','encounter_from')):raise ValueError('The first step has no preceding link')
        if i:
            maximum=step.get('within_days',value.get('within_days',30) if legacy else 30);minimum=step.get('min_days',0)
            if type(maximum) is not int or type(minimum) is not int or not 0<=minimum<=maximum<=3650 or maximum<1:raise ValueError('Use whole-day link bounds from 0 to 3650, with a positive maximum')
            time_from=step.get('time_from',i-1);relation=step.get('encounter','any');encounter_from=step.get('encounter_from',i-1)
            if type(time_from) is not int or type(encounter_from) is not int or not 0<=time_from<i or not 0<=encounter_from<i:raise ValueError('A link must reference an earlier step')
            if relation not in ('any','same','different'):raise ValueError('Choose any, same or different encounter')
            if relation!='any' and not {'encounter.id','encounter.system'}.issubset(catalog.variables):raise ValueError('Encounter comparisons require reviewed encounter.id and encounter.system bindings')
            q.update(within_days=maximum,min_days=minimum,time_from=time_from,encounter=relation,encounter_from=encounter_from)
        steps.append(q);semantic.extend({'step':i+1,**x} for x in proof)
    limit=value.get('limit',25);age=value.get('min_age')
    if type(limit) is not int or not 1<=limit<=100:raise ValueError('Use at most 100 result rows')
    if age is not None and (type(age) not in (int,float) or not 0<=age<=130):raise ValueError('Use a patient age from 0 to 130')
    if type(value.get('allow_composition_time',False)) is not bool:raise ValueError('Choose whether composition timestamps may be used')
    return {'steps':steps,'limit':limit,'min_age':age,'allow_composition_time':value.get('allow_composition_time',False),'semantic':semantic}

def step_match(q,catalog,allow):
    m={**base_match(q),'context.subject_id':{'$nin':[None,'']},'context.patient_id':{'$nin':[None,'']}}
    if q.get('kind'):m['context.kind']=q['kind']
    if not allow:m['context.time_basis']={'$in':TIME_BASES}
    predicates=[filter_predicate(catalog.variables[f['field']],variable_path(catalog.variables[f['field']],f['field']),f) for f in q['filters']]
    if predicates:m['$and']=predicates
    return m

def _evidence_expression():return {k:'$'+k for k in ('_id','context','clinical','lineage')}

def pipeline(q,pilot):
    names=pilot.publication['collections'];catalog=Catalog(pilot.published_catalog);steps=q['steps']
    def lookup(i):
        step=steps[i];previous='$$p'+str(i-1);anchor='$$p'+str(step['time_from'])
        predicates=[{'$eq':['$context.'+k,'$$p0.context.'+k]} for k in ('patient_id','subject_id','subject_type')]
        predicates += [{'$gt':['$context.event_at',previous+'.context.event_at']},{'$gte':['$context.event_at',{'$add':[anchor+'.context.event_at',step['min_days']*86400000]}]},{'$lte':['$context.event_at',{'$add':[anchor+'.context.event_at',step['within_days']*86400000]}]}]
        if step['encounter']!='any':
            other='$$p'+str(step['encounter_from'])+'.clinical.encounter.'
            predicates += [{'$and':[{'$eq':[{'$type':path},'string']},{'$ne':[path,'']}]} for path in ('$clinical.encounter.id','$clinical.encounter.system',other+'id',other+'system')]
            pair=[{'$eq':['$clinical.encounter.'+k,other+k]} for k in ('id','system')]
            predicates.append({'$and':pair} if step['encounter']=='same' else {'$not':[{'$and':pair}]})
        stages=[{'$match':step_match(step,catalog,q['allow_composition_time'])},{'$match':{'$expr':{'$and':predicates}}},{'$sort':{'context.event_at':1,'_id':1}}]
        if i+1<len(steps):stages += [lookup(i+1),{'$unwind':'$next'}]
        # Limit only after proving the complete suffix. An earlier dead end must
        # never hide a later event that completes the sequence.
        stages += [{'$limit':1},{'$project':{'_id':0,'evidence':{'$concatArrays':[[_evidence_expression()], '$next.evidence']} if i+1<len(steps) else [_evidence_expression()]}}]
        return {'$lookup':{'from':names['facts'],'let':{**{'p'+str(j):'$$p'+str(j) for j in range(i-1)},'p'+str(i-1):'$$ROOT'},'pipeline':stages,'as':'next'}}
    stages=[{'$match':step_match(steps[0],catalog,q['allow_composition_time'])}]
    if q['min_age'] is not None:stages += [{'$lookup':{'from':names['patients'],'localField':'context.patient_id','foreignField':'_id','as':'owner'}},{'$match':{'owner.demographics.age_years':{'$gte':q['min_age']}}}]
    stages += [{'$sort':{'context.event_at':1,'_id':1}},lookup(1),{'$unwind':'$next'},
      {'$group':{'_id':{'patient':'$context.patient_id','subject':'$context.subject_id','subject_type':'$context.subject_type'},'steps':{'$first':{'$concatArrays':[[_evidence_expression()],'$next.evidence']}}}},
      {'$facet':{'patients':[{'$group':{'_id':'$_id.patient'}},{'$count':'value'}],'subjects':[{'$count':'value'}],'rows':[{'$sort':{'steps.0.context.event_at':1,'_id.patient':1,'_id.subject':1}},{'$limit':q['limit']},{'$project':{'_id':0,'patient_id':'$_id.patient','subject_id':'$_id.subject','subject_type':'$_id.subject_type','steps':1}}]}}]
    return stages
