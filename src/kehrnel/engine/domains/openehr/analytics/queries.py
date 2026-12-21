"""Bounded analytical queries over occurrence facts, activity and rollups."""
from datetime import timedelta
from copy import deepcopy
import math
from .projection import utc
from . import terminology
from .applicability import bindings, applies, predicate, grouping_key

DIMENSIONS = {"provider_id": "Provider centre", "provider_role": "Provider role", "template_name": "Composition type", "family": "Template family", "phase": "Care phase", "kind": "Fact type", "day": "Day", "month":"Month", "year":"Year", "all":"Whole filtered dataset", "chronicity": "Patient chronicity snapshot"}
OPS = {"eq": "$eq", "gte": "$gte", "lte": "$lte", "gt": "$gt", "lt": "$lt", "in_codes":"$in"}


def validate_query(value, catalog):
    if not isinstance(value, dict) or set(value) - {"view", "measure", "group_by", "filters", "start", "end", "provider", "chronicity", "kind", "limit", "numeric_field", "engine", "template", "text", "text_fields", "order"}:
        raise ValueError("Unsupported analytical query")
    q = {"view": "activity", "measure": "compositions", "group_by": "provider_id", "filters": [], "limit": 30, "engine": "auto", **deepcopy(value)}
    business_dimension = catalog.variables.get(q["group_by"])
    if q["view"] not in ("activity", "clinical", "records", "patients") or q["measure"] not in ("compositions", "patients", "subjects", "facts", "average") or (q["group_by"] not in DIMENSIONS and (not business_dimension or business_dimension['type'] not in ('coded','text','boolean') or business_dimension.get('multivalued'))):
        raise ValueError("Choose a registered view, measure and dimension")
    if q["view"] == "activity" and q["measure"] in ("subjects", "facts", "average"):
        raise ValueError("Clinical measures require the clinical view")
    if q['view']=='activity' and (q['group_by']=='kind' or q.get('kind')):raise ValueError('Occurrence predicates require the clinical view')
    for variable in [business_dimension]+[catalog.variables.get(f.get('field')) for f in q['filters'] if isinstance(f,dict)] if isinstance(q['filters'],list) else [business_dimension]:
        if variable and variable.get('source')!='patient_metadata' and ((q['view']=='activity')!=(variable.get('source')=='activity')):raise ValueError('Choose variables belonging to the selected activity or clinical grain')
    if q["engine"] not in ("auto", "native", "search", "rollup"):
        raise ValueError("Choose automatic, native, Search or activity rollup execution")
    if type(q["limit"]) is not int or not 1 <= q["limit"] <= 100:
        raise ValueError("Limit must be 1–100")
    for key in ("provider", "chronicity", "kind"):
        if q.get(key) is not None and (not isinstance(q[key], str) or not 1 <= len(q[key]) <= 80 or q[key].startswith("$")):
            raise ValueError("Invalid " + key)
    if q.get('template') is not None and (not isinstance(q['template'],str) or not 1<=len(q['template'])<=256 or q['template'].startswith('$')):
        raise ValueError('Invalid template')
    for key in ("start", "end"):
        if q.get(key):
            q[key] = utc(q[key])
    if q.get("start") and q.get("end") and q["start"] >= q["end"]:
        raise ValueError("Use a half-open interval with start before end")
    if not isinstance(q["filters"], list) or len(q["filters"]) > 8:
        raise ValueError("At most eight business filters are supported")
    for f in q["filters"]:
        if not isinstance(f, dict) or set(f) != {"field", "op", "value"} or f["field"] not in catalog.variables or f["op"] not in OPS:
            raise ValueError("Filter must use a registered business field and operator")
        v = catalog.variables[f["field"]]
        if v['type'] in ('measurement','raw'):
            raise ValueError('A heterogeneous measurement needs a reviewed analyte/unit-specific numeric binding before range queries or averages')
        if v['type']=='coded':
            if f['op'] not in ('eq','in_codes'):raise ValueError('Qualified codes support equality or an explicit code set')
            f['value']=terminology.identities(f['value']) if f['op']=='in_codes' else terminology.identity(f['value'])
        elif f['op']=='in_codes':raise ValueError('Code sets require coded fields')
        elif v["type"] in ("number", "quantity"):
            if isinstance(f["value"], bool) or not isinstance(f["value"], (int, float)) or not math.isfinite(f["value"]):
                raise ValueError("Numeric filters require a finite number")
        elif v["type"] == "boolean":
            if type(f["value"]) is not bool or f["op"] != "eq":
                raise ValueError("Boolean filters require true or false")
        elif v['type']=='date':
            if not isinstance(f['value'],str):
                raise ValueError('Date filters require an ISO date or timestamp')
            f['value']=utc(f['value'])
        elif not isinstance(f["value"], str) or len(f["value"]) > 100 or f["op"] != "eq":
            raise ValueError("Text and coded filters require an exact business value")
    if q["measure"] == "average":
        v = catalog.variables.get(q.get("numeric_field"))
        if not v or v["type"] not in ("number", "quantity"):
            raise ValueError("Average requires a numeric business variable")
    if q['view']=='patients':
        if q['engine'] not in ('auto','native') or q['measure'] not in ('patients','average') or q['group_by'] not in ('all','chronicity') and (not business_dimension or business_dimension.get('source')!='patient_metadata') or any(catalog.variables[f['field']].get('source')!='patient_metadata' for f in q['filters']) or q.get('kind') or q.get('template') or q.get('provider') or q.get('start') or q.get('end') or q.get('text'):
            raise ValueError('Patient charts query the metadata snapshot with patient fields, without clinical dates or text')
        if q['measure']=='average' and catalog.variables[q['numeric_field']].get('source')!='patient_metadata':raise ValueError('Choose a patient numeric field')
    if q.get('order','value_desc') not in ('value_desc','group_asc'):raise ValueError('Choose value or dimension ordering')
    if q.get('text_fields') is not None:
        fields=q['text_fields']
        if not isinstance(fields,list) or not 1<=len(fields)<=32 or len(fields)!=len(set(fields)) or any(k not in catalog.variables or catalog.variables[k].get('source') in ('patient_metadata','activity') or catalog.variables[k]['type'] not in ('text','coded','measurement') for k in fields):raise ValueError('Choose registered clinical text fields')
    if q.get('text'):
        if q['engine'] not in ('auto','search') or not isinstance(q['text'],str) or len(q['text'])>200:raise ValueError('Full-text search requires automatic/Search execution and 1–200 characters')
    if q['engine']=='search' and q['view']=='activity':raise ValueError('Search queries use the clinical fact collection')
    if q['engine']=='rollup':
        if q['view']!='activity' or q['measure']!='compositions' or q['group_by'] not in {'provider_id','provider_role','template_name','family','phase','day','month','year','all'} or q['filters'] or q.get('chronicity') or q.get('kind'):
            raise ValueError('Activity rollups support additive composition counts without patient or clinical predicates; use native aggregation for exact distinct patients')
        if any(q.get(k) and (q[k].hour or q[k].minute or q[k].second or q[k].microsecond) for k in ('start','end')):
            raise ValueError('Activity rollups require whole UTC-day boundaries')
    return q


def base_match(q, prefix="context."):
    m = {}
    if q.get('template'):
        m[prefix+'template_name']=q['template']
    if q.get("provider"):
        m[prefix + "provider_id"] = q["provider"]
    if q.get("start") or q.get("end"):
        m[prefix + "event_at"] = {**({"$gte": q["start"]} if q.get("start") else {}), **({"$lt": q["end"]} if q.get("end") else {})}
    return m


def variable_path(var,key):
    return 'patient.'+var['metadata_field'] if var.get('source')=='patient_metadata' else ('business.' if var.get('source')=='activity' else 'clinical.')+key


def filter_predicate(variable,path,filter):
    if variable['type']=='coded' and filter['op']=='in_codes':return terminology.predicate_any(path,filter['value'],variable.get('multivalued',False))
    return terminology.predicate(path,filter['value'],variable.get('multivalued',False)) if variable['type']=='coded' else {path:{OPS[filter['op']]:filter['value']}}


def patient_match(q,catalog):
    conditions=[]
    for f in q['filters']:
        v=catalog.variables[f['field']]
        if v.get('source')=='patient_metadata':conditions.append(filter_predicate(v,v['metadata_field'],f))
    if q.get('chronicity'):conditions.append({'$or':[{'population.chronicity':q['chronicity']},{'population.tags':q['chronicity']}]})
    return {'$and':conditions} if conditions else {}


def pipeline(q,catalog,patients_collection):
    match=base_match(q)
    scope_key=grouping_key(q,catalog)
    conditions=[predicate(bindings(catalog,scope_key))] if scope_key else []
    if q.get('kind'):match['context.kind']=q['kind']
    for f in q['filters']:
        var=catalog.variables[f['field']]
        if var.get('source')=='patient_metadata' and q['view']!='patients':continue
        path=var['metadata_field'] if q['view']=='patients' else variable_path(var,f['field'])
        conditions.append(filter_predicate(var,path,f))
    if q['view']=='patients' and q.get('chronicity'):
        conditions.append({'$or':[{'population.chronicity':q['chronicity']},{'population.tags':q['chronicity']}]})
    if conditions:match['$and']=conditions
    stages=[{'$match':match}]
    relevant=[catalog.variables[f['field']] for f in q['filters']]+[catalog.variables.get(q['group_by'],{}),catalog.variables.get(q.get('numeric_field'),{})]
    metadata=bool(q.get('chronicity')) or q['group_by']=='chronicity' or any(v.get('source')=='patient_metadata' for v in relevant)
    if q['view']=='patients':stages += [{'$set':{'patient':'$$ROOT'}}]
    elif metadata:
        stages += [{'$lookup':{'from':patients_collection,'localField':'context.patient_id','foreignField':'_id','as':'patient'}},{'$set':{'patient':{'$arrayElemAt':['$patient',0]}}}]
    for f in q['filters']:
        var=catalog.variables[f['field']]
        if var.get('source')=='patient_metadata':stages.append({'$match':filter_predicate(var,variable_path(var,f['field']),f)})
    if q.get('chronicity'):stages.append({'$match':{'$or':[{'patient.population.chronicity':q['chronicity']},{'patient.population.tags':q['chronicity']}]}})
    if q['view']=='records':return stages+[{'$sort':{'context.event_at':-1,'_id':1}},{'$limit':q['limit']}]
    var=catalog.variables.get(q['group_by'])
    if var:
        path='$'+variable_path(var,q['group_by']);group={'$concat':[path+'.system',' · ',path+'.code',{'$cond':[{'$ifNull':[path+'.scope',False]},{'$concat':[' · ',path+'.scope']},'']},{'$cond':[{'$ifNull':[path+'.version',False]},{'$concat':[' · ',path+'.version']},'']}]} if var['type']=='coded' else path
    else:group=date_group(q['group_by']) if q['group_by'] in ('day','month','year','all') else '$patient.population.chronicity' if q['group_by']=='chronicity' else '$context.'+q['group_by']
    if q['measure'] in ('patients','compositions','subjects'):
        identity='$_id' if q['view']=='patients' else '$context.'+{'patients':'patient_id','compositions':'composition_id','subjects':'subject_id'}[q['measure']]
        stages += [{'$group':{'_id':{'group':group,'identity':identity}}},{'$group':{'_id':'$_id.group','value':{'$sum':1}}}]
    elif q['measure']=='average':
        var=catalog.variables[q['numeric_field']];path=variable_path(var,q['numeric_field'])
        stages.append({'$match':{path:{'$type':'number'}}})
        if var.get('source')=='patient_metadata':stages += [{'$group':{'_id':{'group':group,'patient':'$_id' if q['view']=='patients' else '$context.patient_id'},'value':{'$first':'$'+path}}},{'$group':{'_id':'$_id.group','value':{'$avg':'$value'},'observations':{'$sum':1}}}]
        else:stages.append({'$group':{'_id':group,'value':{'$avg':'$'+path},'observations':{'$sum':1}}})
    else:stages.append({'$group':{'_id':group,'value':{'$sum':1}}})
    stages += [{'$sort':{'_id':1} if q.get('order')=='group_asc' else {'value':-1,'_id':1}},{'$limit':q['limit']},{'$project':{'_id':0,'group':{'$ifNull':['$_id','not recorded' if scope_key else 'unknown']},'value':1,'observations':1}}]
    dimension=catalog.variables.get(q['group_by'])
    if dimension and dimension['type']=='coded':
        from .group_labels import add_pipeline_labels
        add_pipeline_labels(stages,variable_path(dimension,q['group_by']))
    return stages


def rollup_pipeline(q):
    group=date_group(q['group_by']) if q['group_by'] in ('day','month','year','all') else '$context.'+q['group_by']
    return [{'$match':base_match(q)},{'$group':{'_id':group,'value':{'$sum':'$metrics.compositions'}}},{'$sort':{'_id':1} if q.get('order')=='group_asc' else {'value':-1,'_id':1}},{'$limit':q['limit']},{'$project':{'_id':0,'group':{'$ifNull':['$_id','unknown']},'value':1}}]


def search_definition(catalog,config=None):
    from .search_planner import SearchSettings
    settings=SearchSettings.from_config(config or {})
    if sum(v.get('source') not in ('patient_metadata','activity') and v['type']!='raw' for v in catalog.variables.values())>settings.max_variables:
        raise ValueError('This catalog needs curated Search profiles by business family; increase the internal profile budget only after sizing the index. Native queries remain available.')
    context={key:{'type':'token'} for key in ('provider_id','provider_role','kind','template_name','patient_id','subject_id','subject_type','composition_id','family','phase','time_basis')}
    context['event_at']={'type':'date'}
    fields = {'_id':{'type':'token'},'lineage':{'type':'document','dynamic':False,'fields':{'anchor_key':{'type':'token'}}},"context": {"type": "document", "dynamic": False, "fields":context}, "clinical": {"type": "document", "dynamic": False, "fields": {}}}
    # A stable union of business variables; no indexed field per template/path.
    for key, v in catalog.variables.items():
        if v.get('source') in ('patient_metadata','activity') or v['type']=='raw':
            continue
        parts, target = key.split("."), fields["clinical"]["fields"]
        for part in parts[:-1]:
            target = target.setdefault(part, {"type": "document", "dynamic": False, "fields": {}})["fields"]
        target[parts[-1]] = {'type':'document','dynamic':False,'fields':{'kind':{'type':'token'},'value':{'type':'number'},'unit':{'type':'token'},'text':[{'type':'string'},{'type':'token'}]}} if v['type']=='measurement' else {"type": "number"} if v["type"] in ("number", "quantity") else {"type": "boolean"} if v["type"] == "boolean" else {"type": "date"} if v["type"] == "date" else {"type": "document", "dynamic": False, "fields": {**{key:{'type':'token'} for key in ('system','code','scope','version','language')},"label": [{"type": "string"},{"type":"token"}]}} if v["type"] == "coded" else [{"type":"token"},{"type":"string"}]
    return {"mappings": {"dynamic": False, "fields": fields},**({'numPartitions':settings.partitions} if settings.partitions>1 else {})}


def search_stage(q, catalog, index_name):
    filters = []
    if q.get("template"):
        filters.append({"equals":{"path":"context.template_name","value":q["template"]}})
    if q.get("provider"):
        filters.append({"equals": {"path": "context.provider_id", "value": q["provider"]}})
    if q.get("kind"):
        filters.append({"equals": {"path": "context.kind", "value": q["kind"]}})
    if q.get("start") or q.get("end"):
        filters.append({"range": {"path": "context.event_at", **({"gte": q["start"]} if q.get("start") else {}), **({"lt": q["end"]} if q.get("end") else {})}})
    for f in q["filters"]:
        v = catalog.variables[f["field"]]
        if v.get('source') in ('patient_metadata','activity') or v['type']=='raw':
            continue
        path = "clinical." + f["field"]
        if v['type']=='coded' and f['op']=='in_codes':
            from .search_planner import push_match,field_types
            filters.extend(push_match(terminology.predicate_any(path,f['value']),field_types(search_definition(catalog)))[0])
        elif v['type']=='coded':filters.extend({'equals':{'path':path+'.'+k,'value':value}} for k,value in terminology.identity(f['value']).items())
        else:filters.append({"equals": {"path": path, "value": f["value"]}} if f["op"] == "eq" else {"range": {"path": path, f["op"]: f["value"]}})
    compound={'filter':filters or [{'exists':{'path':'context.event_at'}}]}
    if q.get('text'):
        paths=['clinical.'+k+('.label' if v['type']=='coded' else '.text' if v['type']=='measurement' else '') for k,v in catalog.variables.items() if (not q.get('text_fields') or k in q['text_fields']) and v.get('source') not in ('patient_metadata','activity') and v['type'] in ('text','coded','measurement')]
        if not paths:raise ValueError('Select a clinical text or coded variable before full-text search')
        compound['must']=[{'text':{'query':q['text'],'path':paths}}]
    return {'$search':{'index':index_name,'compound':compound}}


def reference_execute(rows,patients,q,catalog):
    from collections import defaultdict
    def path(value,key):
        if not key:return value
        parts=key.split('.')
        if isinstance(value,list):return [x for v in value for x in (path(v,key) if isinstance(path(v,key),list) else [path(v,key)]) if x is not None]
        if not isinstance(value,dict):return None
        return path(value.get(parts[0]),'.'.join(parts[1:]))
    def variable(row,key):
        v=catalog.variables[key]
        data=patients.get(row['context']['patient_id'],{}) if v.get('source')=='patient_metadata' else row.get('business' if v.get('source')=='activity' else 'clinical',{})
        result=path(data,v['metadata_field'] if v.get('source')=='patient_metadata' else key)
        return result
    if q['view']=='patients':rows=[{'_id':p['_id'],'context':{'patient_id':p['_id'],'event_at':p['snapshot']['as_of']}} for p in patients.values()]
    scope_key=grouping_key(q,catalog)
    members=bindings(catalog,scope_key) if scope_key else None
    missing_label='not recorded' if scope_key else 'unknown'
    selected=[]
    for row in rows:
        if members is not None and not applies(row,members):continue
        c=row['context'];p=patients.get(c['patient_id'],{});chronic=path(p,'population.chronicity') or 'unknown'
        if any(q.get(k) and c.get(field)!=q[k] for k,field in [('template','template_name'),('provider','provider_id'),('kind','kind')]):continue
        if q.get('start') and c['event_at']<q['start'] or q.get('end') and c['event_at']>=q['end']:continue
        if q.get('chronicity') and q['chronicity']!=chronic and q['chronicity'] not in (path(p,'population.tags') or []):continue
        accepted=True
        for f in q['filters']:
            val=variable(row,f['field']);target=f['value'];op=f['op']
            if catalog.variables[f['field']]['type']=='coded':
                if not (terminology.matches_any(val,target) if op=='in_codes' else terminology.matches(val,target)):accepted=False;break
                continue
            if val is None or not (target in val if isinstance(val,list) and op=='eq' else {'eq':lambda:val==target,'gte':lambda:val>=target,'lte':lambda:val<=target,'gt':lambda:val>target,'lt':lambda:val<target}[op]()):accepted=False;break
        if accepted:selected.append(row)
    if q['view']=='records':return sorted(selected,key=lambda r:r['context']['event_at'],reverse=True)[:q['limit']]
    groups=defaultdict(list)
    for row in selected:
        c=row['context'];v=catalog.variables.get(q['group_by'])
        if v:
            if v['type']=='coded':
                val=variable(row,q['group_by']);group=terminology.label(val) if val else missing_label
            else:group=variable(row,q['group_by'])
        else:group='All' if q['group_by']=='all' else c['event_at'].strftime({'day':'%Y-%m-%d','month':'%Y-%m','year':'%Y'}[q['group_by']]) if q['group_by'] in ('day','month','year') else path(patients.get(c['patient_id'],{}),'population.chronicity') if q['group_by']=='chronicity' else c.get(q['group_by'])
        groups[group if group is not None else missing_label].append(row)
    out=[]
    for group,members in groups.items():
        if q['measure'] in ('patients','subjects','compositions'):value=len({r['context'].get({'patients':'patient_id','subjects':'subject_id','compositions':'composition_id'}[q['measure']]) for r in members})
        elif q['measure']=='average':
            var=catalog.variables[q['numeric_field']]
            if var.get('source')=='patient_metadata':members=list({r['context']['patient_id']:r for r in members}.values())
            values=[variable(r,q['numeric_field']) for r in members];values=[v for v in values if isinstance(v,(int,float)) and not isinstance(v,bool)]
            if not values:continue
            out.append({'group':group,'value':sum(values)/len(values),'observations':len(values)});continue
        else:value=len(members)
        out.append({'group':group,'value':value})
    dimension=catalog.variables.get(q['group_by'])
    if dimension and dimension['type']=='coded':
        from .group_labels import labels_for_values
        for result in out:
            label_rows=groups[result['group']]
            if q['measure']=='average':label_rows=[r for r in label_rows if isinstance(variable(r,q['numeric_field']),(int,float)) and not isinstance(variable(r,q['numeric_field']),bool)]
            result.update(labels_for_values([variable(r,q['group_by']) for r in label_rows],result['group']))
    return sorted(out,key=(lambda r:str(r['group'])) if q.get('order')=='group_asc' else (lambda r:(-r['value'],str(r['group']))))[:q['limit']]


def date_group(dimension):
    return {'$literal':'All'} if dimension=='all' else {'$dateToString':{'format':{'day':'%Y-%m-%d','month':'%Y-%m','year':'%Y'}[dimension],'date':'$context.event_at','timezone':'UTC'}}
