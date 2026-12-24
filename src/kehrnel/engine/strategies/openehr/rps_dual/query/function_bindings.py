"""Existential function operands within a bound alias, without expanding rows."""
from .descendant_bindings import operand_paths,node_prefix,entry_for,correlations_for_path
from .predicate_expressions import any_truth


async def expression(builder,left,right,condition,spec):
    if (spec or {}).get('_function_values') is not None:return None
    spec=spec or {};entries={}
    for path in operand_paths([left,right]):
        parsed=node_prefix(path)
        if parsed and not entry_for(spec,path):
            prefix,parts=parsed
            entries.setdefault(prefix,{'prefix':prefix,'parts':parts,'paths':[]})['paths'].append(path)
    if not entries:return None
    schema=builder.schema_config;pf=schema['path_field'];pi=schema.get('path_instance_field','pi');sep=schema.get('separator',':')
    entries=list(entries.values());virtual={}
    for index,entry in enumerate(entries):
        entry['variable']=f'functionNode{index}';entry['codes']=await builder.format_resolver.get_selector_codes(entry['prefix'])
        for path in entry['paths']:
            _,data=await builder.format_resolver.translate_aql_path(path)
            virtual[path]='$$'+entry['variable']+'.'+data
    result=await builder._build_function_condition_expr(condition,{**spec,'_function_values':virtual})
    for entry in reversed(entries):
        alias=entry['parts'][0];pattern,_=await builder.format_resolver.translate_aql_path(entry['prefix'])
        candidates=builder._matching_nodes_expr({'$ifNull':['$'+schema['composition_array'],[]]},path_field=pf,path_regex_pattern=pattern if entry['codes'] else '(?!)',name_predicates=await builder.format_resolver.name_predicates(entry['prefix']))
        checks=[]
        correlated=builder._build_candidate_correlation_expr(spec,alias,candidate_path_expr='$$node.'+pf,candidate_instance_expr='$$node.'+pi)
        if correlated:checks.append(correlated)
        checks.extend(await correlations_for_path(builder,spec,entry['prefix'],'$$node.'+pf,'$$node.'+pi))
        # Earlier maps bind their variables outside this expression. Shared
        # identified prefixes require the same complete positional suffix.
        for other in entries[:entries.index(entry)]:
            if other['parts'][0]!=alias:continue
            common=[]
            for l,r in zip(entry['parts'][1:],other['parts'][1:]):
                if l!=r:break
                common.append(l)
            depth=sum('[' in part for part in common)
            if not depth:continue
            ref='$$'+other['variable']
            def suffix(path,instances,count):
                parts={'$split':[{'$ifNull':[path,'']},sep]}
                start=count-depth
                return {'$slice':[parts,start,{'$size':parts}]},{'$slice':[builder._normalized_instance_array_expr(path,instances),start,{'$size':parts}]}
            lp,li=suffix('$$node.'+pf,'$$node.'+pi,len(entry['codes']))
            rp,ri=suffix(ref+'.'+pf,ref+'.'+pi,len(other['codes']))
            checks.append({'$or':[{'$ne':[{'$type':ref+'.'+pf},'string']},{'$and':[{'$eq':[lp,rp]},{'$eq':[li,ri]}]}]})
        if checks:candidates={'$filter':{'input':candidates,'as':'node','cond':{'$and':checks}}}
        optional={'$let':{'vars':{'functionCandidates':candidates},'in':{'$cond':[{'$gt':[{'$size':'$$functionCandidates'},0]},'$$functionCandidates',[{}]]}}}
        result=any_truth({'$map':{'input':optional,'as':entry['variable'],'in':result}})
    return result
