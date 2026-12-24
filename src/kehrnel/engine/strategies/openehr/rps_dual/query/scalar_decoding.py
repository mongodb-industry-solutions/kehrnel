"""Expose canonical identifiers and RM types, never their persistence tokens."""
from .transformers.format_resolver import split_aql_path


def requires_decoding(path):
    return isinstance(path,str) and path.endswith(("/archetype_node_id", "/_type", "/archetype_details/archetype_id/value"))


def canonical_scalar(builder, path, expression):
    if not requires_decoding(path):return expression
    parts=split_aql_path(path)
    tail=[part.split('[',1)[0] for part in parts[1:]]
    identifier=bool(tail) and (tail[-1]=='archetype_node_id' or tail[-3:]==['archetype_details','archetype_id','value'])
    rm_type=bool(tail) and tail[-1]=='_type'
    if not identifier and not rm_type:return expression
    if rm_type:
        mapping=builder.schema_config.get('value_shortcuts') or {}
    else:
        resolver=builder.format_resolver.archetype_resolver
        mapping={**resolver._archetype_to_code_cache,**resolver._at_code_to_int_cache} if resolver else {}
    branches=[{'case':{'$eq':['$$encodedScalar',{'$literal':encoded}]},'then':{'$literal':canonical}}
              for canonical,encoded in mapping.items()]
    # Ordinary canonical strings also occur in literal and older layouts.
    pattern=r'^[A-Z][A-Z0-9_]{2,}$' if rm_type else r'^(?:at[0-9]+(?:\.[0-9]+)*|.+\.v[0-9].*)$'
    valid={'$regexMatch':{'input':{'$cond':[{'$eq':[{'$type':'$$encodedScalar'},'string']},'$$encodedScalar','']},'regex':pattern}}
    # A dynamic invalid conversion is evaluated only for an unresolved token.
    # It fails closed without requiring JavaScript or persistent metadata.
    unresolved={'$convert':{'input':{'$concat':[{'$toString':'$$encodedScalar'},'__unresolved_RPS_dictionary_token']},'to':'int'}}
    fallback={'$cond':[{'$eq':['$$encodedScalar',None]},None,{'$cond':[valid,'$$encodedScalar',unresolved]}]}
    return {'$let':{'vars':{'encodedScalar':{'$ifNull':[expression,None]}},'in':{'$switch':{'branches':branches or [{'case':False,'then':None}],'default':fallback}}}}
