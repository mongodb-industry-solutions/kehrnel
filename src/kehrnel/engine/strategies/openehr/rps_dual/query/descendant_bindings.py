"""Transient row bindings for selected repeated descendants.

Bind only SELECT/function/aggregate operands (and their ORDER BY values). WHERE
paths that are not selected remain existence predicates under their bound alias.
No extra occurrence metadata is persisted.
"""
import re
from .transformers.format_resolver import split_aql_path


def node_prefix(path):
    if not isinstance(path, str) or '/' not in path:
        return None
    parts = split_aql_path(path)
    indices = [i for i, part in enumerate(parts[1:], 1) if '[' in part]
    if not indices:
        return None
    end = indices[-1]
    return '/'.join(parts[:end + 1]), parts[:end + 1]


def operand_paths(value):
    if isinstance(value, dict):
        kind = value.get('type')
        if kind == 'aggregateFunctionCall':
            argument = re.sub(r'^DISTINCT\s+', '', str((value.get('function') or {}).get('args') or '').strip(), flags=re.I)
            if '/' in argument:
                yield argument
            return
        if kind == 'functionCall':
            function = value.get('function') or {}
            arguments = function.get('arguments')
            if arguments is None:
                from kehrnel.engine.domains.openehr.aql.aql_to_ast import AQLToASTParser
                parser = AQLToASTParser('')
                arguments = [parser._parse_column_value(argument) for argument in parser._split_by_commas(str(function.get('args') or ''))]
            yield from operand_paths(arguments)
            return
        path = value.get('path')
        if isinstance(path, str) and '/' in path and '(' not in path:
            yield path
        for key, child in value.items():
            if key not in {'path', 'function'}:
                yield from operand_paths(child)
    elif isinstance(value, list):
        for child in value:
            yield from operand_paths(child)


def selected_prefixes(ast):
    result = {}
    columns = list((ast.get('select', {}).get('columns') or {}).values())
    values = [column.get('value', {}) for column in columns]
    # The established multi-source aggregate contract summarizes each source
    # independently per alias row. Expanding them together multiplies measures.
    aggregates = [v for v in values if v.get('type') == 'aggregateFunctionCall']
    aggregate_paths = list(operand_paths(aggregates))
    aggregate_prefixes = {node_prefix(path)[0] for path in aggregate_paths if node_prefix(path)}
    bind_aggregates = bool(aggregates) and len(aggregate_prefixes) == 1 and len(aggregate_paths) == len(aggregates)
    for value in values:
        if value.get('type') == 'aggregateFunctionCall' and not bind_aggregates:
            continue
        for path in operand_paths(value):
            parsed = node_prefix(path)
            if parsed:
                result.setdefault(parsed[0], parsed[1])
    for path in operand_paths(ast.get('orderBy', {})):
        parsed = node_prefix(path)
        if parsed:
            result.setdefault(parsed[0], parsed[1])
    return result


async def prepare_spec(builder, ast):
    prefixes = selected_prefixes(ast)
    if not prefixes or builder.format != 'shortened' or not builder._supports_exact_row_correlation():
        return None
    from .bindings import build_binding_spec
    spec = await build_binding_spec(builder, ast)
    entries = []
    for prefix, parts in prefixes.items():
        alias = parts[0]
        if alias not in spec['slots']:
            continue
        entries.append({'prefix': prefix, 'parts': parts, 'alias': alias,
                        'slot': f'd{len(entries)}', 'codes': await builder.format_resolver.get_selector_codes(prefix),
                        'keys': [builder.format_resolver.shortcut_map.get(part.split('[', 1)[0], part.split('[', 1)[0]) for part in parts[1:]], 'anchor_slot': spec['slots'][alias]})
    if not entries:
        return None
    spec['descendants'] = entries
    return spec


def entry_for(spec, path):
    parsed = node_prefix(path)
    if parsed:
        return next((e for e in (spec or {}).get('descendants', []) if e['prefix'] == parsed[0]), None)
    return None


def node_ref(entry):
    return '$__descendant_nodes.' + entry['slot']


def identity_key(path, instances):
    return {'$concat': [path, '#', {'$reduce': {'input': instances, 'initialValue': '',
        'in': {'$concat': ['$$value', ',', {'$toString': '$$this'}]}}}]}


def joined(parts, separator):
    return {'$reduce': {'input': parts, 'initialValue': '', 'in': {'$cond': [
        {'$eq': ['$$value', '']}, '$$this', {'$concat': ['$$value', separator, '$$this']} ]}}}


def attribute_route(builder, path, instance, anchor, *, depth=None):
    """Resolve local kp edges by full identity, without rescanning every node."""
    schema = builder.schema_config
    pf, pi, sep = schema['path_field'], schema.get('path_instance_field', 'pi'), schema.get('separator', ':')
    anchor_path = {'$ifNull': [anchor + '.' + pf, '']}
    anchor_pi = builder._normalized_instance_array_expr(anchor_path, anchor + '.' + pi)
    return {'$let': {'vars': {
        'routeParts': {'$split': [path, sep]},
        'routePi': builder._normalized_instance_array_expr(path, instance),
        'routeAnchorDepth': {'$size': {'$split': [anchor_path, sep]}},
    }, 'in': {'$let': {'vars': {'routeResult': {'$reduce': {
        'input': {'$range': [0, {'$max': [0, {'$subtract': [{'$size': '$$routeParts'}, '$$routeAnchorDepth']}]}]},
        'initialValue': {'keys': [], 'identity': identity_key(anchor_path, anchor_pi)},
        'in': {'$let': {'vars': {'routeStart': {'$subtract': [
            {'$subtract': [{'$size': '$$routeParts'}, '$$routeAnchorDepth']}, {'$add': ['$$this', 1]}]}},
            'in': {'$let': {'vars': {'routeKey': identity_key(
                joined({'$slice': ['$$routeParts', '$$routeStart', {'$size': '$$routeParts'}]}, sep),
                {'$slice': ['$$routePi', '$$routeStart', {'$size': '$$routeParts'}]})},
                'in': {'$let': {'vars': {'routeKeys': {'$concatArrays': ['$$value.keys', {'$ifNull': [
                    {'$getField': {'field': '$$routeKey', 'input': '$__attribute_routes'}}, []]}]}},
                    'in': {'keys': '$$routeKeys', 'identity': {'$cond': [
                        {'$lte': [{'$size': '$$routeKeys'}, depth if depth is not None else 2147483647]},
                        '$$routeKey', '$$value.identity']}}}}}}}},
    }}}, 'in': '$$routeResult.identity' if depth is not None else '$$routeResult.keys'}}}}


def shared_conditions(builder, entry, other, path, instance):
    if entry['alias'] != other['alias']:
        return []
    common = []
    for left, right in zip(entry['parts'][1:], other['parts'][1:]):
        if left != right:
            break
        common.append(left)
    if not common:
        return []
    schema = builder.schema_config
    pf, pi = schema['path_field'], schema.get('path_instance_field', 'pi')
    ref = node_ref(other)
    anchor = '$__binding_nodes.' + other['anchor_slot']
    left = attribute_route(builder, path, instance, anchor, depth=len(common))
    right = attribute_route(builder, {'$ifNull': [ref + '.' + pf, '']}, ref + '.' + pi, anchor, depth=len(common))
    absent = {'$or': [
        {'$in': [{'$type': ref}, ['missing', 'null']]},
        {'$eq': [{'$type': ref + '.kp'}, 'missing']},
    ]}
    return [{'$or': [absent, {'$eq': [left, right]}]}]


async def correlations_for_path(builder, spec, aql_path, path, instance):
    parsed = node_prefix(aql_path)
    if not parsed:
        return []
    entry = {'parts': parsed[1], 'alias': parsed[1][0],
             'codes': await builder.format_resolver.get_selector_codes(parsed[0])}
    result = []
    for other in (spec or {}).get('descendants', []):
        result.extend(shared_conditions(builder, entry, other, path, instance))
    return result


async def stages(builder, spec):
    if not spec.get("descendants"):
        return []
    from .bindings import ancestry_match
    schema = builder.schema_config
    pf, pi, sep = schema['path_field'], schema.get('path_instance_field', 'pi'), schema.get('separator', ':')
    route_nodes = {'$filter': {'input': {'$ifNull': ['$' + schema['composition_array'], []]},
        'as': 'routeNode', 'cond': {'$eq': [{'$type': '$$routeNode.' + pf}, 'string']}}}
    route_map = {'$arrayToObject': {'$map': {'input': route_nodes, 'as': 'routeNode', 'in': {
        'k': identity_key('$$routeNode.' + pf, builder._normalized_instance_array_expr('$$routeNode.' + pf, '$$routeNode.' + pi)),
        'v': {'$ifNull': ['$$routeNode.kp', []]},
    }}}}
    result, previous = [{'$set': {'__attribute_routes': route_map}}], []
    for entry in spec.get('descendants', []):
        anchor = '$__binding_nodes.' + spec['slots'][entry['alias']]
        nodes = {'$ifNull': ['$' + schema['composition_array'], []]}
        pattern, _ = await builder.format_resolver.translate_aql_path(entry['prefix'])
        pattern = pattern if entry['codes'] else '(?!)'
        candidates = builder._matching_nodes_expr(nodes, path_field=pf, path_regex_pattern=pattern,
                     name_predicates=await builder.format_resolver.name_predicates(entry['prefix']))
        checks = [ancestry_match(builder, '$$node.' + pf, '$$node.' + pi, anchor + '.' + pf, anchor + '.' + pi)]
        keys = entry['keys']
        # kp carries attribute ancestry, distinguishing data/protocol and items/content.
        checks.append({'$or': [
            {'$eq': [{'$type': '$$node.kp'}, 'missing']},
            {'$eq': [attribute_route(builder, '$$node.' + pf, '$$node.' + pi, anchor), {'$literal': keys}]}]})
        for other in previous:
            checks.extend(shared_conditions(builder, entry, other, '$$node.' + pf, '$$node.' + pi))
        target = '__descendant_nodes.' + entry['slot']
        result.extend([{'$set': {target: {'$filter': {'input': candidates, 'as': 'node', 'cond': {'$and': checks}}}}},
                       {'$unwind': {'path': '$' + target, 'preserveNullAndEmptyArrays': True}}])
        previous.append(entry)
    return result
