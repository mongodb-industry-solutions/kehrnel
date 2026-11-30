"""A variable belongs to a mapped fact boundary, not every fact in its template."""
from .source import digest


def bindings(catalog, key):
    value = catalog.value if hasattr(catalog, 'value') else catalog
    return {(t['template_name'], g['kind'], digest({'anchor': g['anchor'], 'kind': g['kind']})[:24])
            for t in value['templates'] for g in t['groups']
            if any(b['key'] == key for b in g['fields'])}


def applies(fact, members):
    c, lineage = fact['context'], fact.get('lineage', {})
    anchor = lineage.get('anchor_key')
    if anchor is None and 'anchor_path' in lineage:
        anchor = digest({'anchor': lineage['anchor_path'], 'kind': c['kind']})[:24]
    return (c['template_name'], c['kind'], anchor) in members


def predicate(members):
    clauses = [{'context.template_name': t, 'context.kind': k, 'lineage.anchor_key': a}
               for t, k, a in sorted(members)]
    return {'$or': clauses} if clauses else {'_id': {'$in': []}}


def grouping_key(q, catalog):
    v = catalog.variables.get(q['group_by'])
    return q['group_by'] if q['view'] == 'clinical' and v and v.get('source') not in ('activity', 'patient_metadata') else None
