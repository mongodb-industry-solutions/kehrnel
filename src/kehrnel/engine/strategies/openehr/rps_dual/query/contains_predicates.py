"""Normalize structural selectors separately from occurrence-local predicates."""
from copy import deepcopy
import re


NODE_PATHS = {
    "name/value", "name/defining_code/code_string",
    "name/defining_code/terminology_id/value", "language/code_string", "encoding/code_string",
}


def predicate_children(predicate):
    children = predicate.get("conditions", {})
    return list(children.values()) if isinstance(children, dict) else list(children)


def conjunction(predicates):
    predicates = [p for p in predicates if p]
    if not predicates:
        return None
    if len(predicates) == 1:
        return predicates[0]
    return {"operator": "AND", "conditions": {str(i): p for i, p in enumerate(predicates)}}


def split_predicate(predicate):
    if not predicate:
        return None, None
    if predicate.get("operator") == "AND":
        pieces = [split_predicate(child) for child in predicate_children(predicate)]
        selectors = [selector for selector, _ in pieces if selector]
        if len(selectors) > 1:
            raise NotImplementedError("CONTAINS requires a single archetype selector per binding")
        return (selectors[0] if selectors else None), conjunction([p for _, p in pieces])
    if predicate.get("path") == "archetype_node_id" and predicate.get("operator") == "=":
        return predicate, None
    return None, predicate


def validate_node_predicate(predicate):
    if not predicate:
        return
    if predicate.get("operator") in {"AND", "OR"}:
        children = predicate_children(predicate)
        if not children:
            raise NotImplementedError("Empty CONTAINS predicate")
        for child in children:
            validate_node_predicate(child)
        return
    if predicate.get("path") not in NODE_PATHS or predicate.get("operator") not in {"=", "!=", "<>", ">", ">=", "<", "<="}:
        raise NotImplementedError("CONTAINS node predicates support scalar name/code, language and encoding comparisons; other paths require WHERE")
    if not isinstance(predicate.get("value"), str):
        raise NotImplementedError("CONTAINS name/code, language and encoding predicates require string values")


def normalize_contains_predicates(ast):
    result = deepcopy(ast)
    source_predicate = (result.get("from") or {}).get("predicate")
    if source_predicate and not (source_predicate.get("path") == "ehr_id/value" and source_predicate.get("operator") == "="):
        raise NotImplementedError("FROM EHR predicates currently support ehr_id/value equality; use WHERE for other constraints")
    def visit(node):
        if not isinstance(node, dict):
            return
        if node.get("rmType") not in {None, "VERSION"}:
            selector, constraint = split_predicate(node.get("predicate"))
            constraint = conjunction([node.get("nodePredicate"), constraint])
            validate_node_predicate(constraint)
            node["predicate"] = selector
            if constraint:
                node["nodePredicate"] = constraint
        visit(node.get("contains"))
        for child in (node.get("children") or {}).values():
            visit(child)
    visit(result.get("contains"))
    return result


async def build_contains_filter(builder, ast, spec):
    """Check node predicates and anti-existence after positive row expansion.

    A negative subtree is correlated to its bound parent's complete ancestry,
    including occurrence indices. It never excludes a whole composition just
    because a different observation contains the excluded child.
    """
    current = ast.get("contains")
    checks = []
    while isinstance(current, dict):
        if current.get("nodePredicate") or current.get("containsNegated"):
            checks.append(current)
        if current.get("containsNegated"):
            break
        current = current.get("contains")
    if not checks:
        return None
    if builder.format != "shortened" or not builder._supports_exact_row_correlation():
        raise NotImplementedError("Exact CONTAINS node predicates and NOT CONTAINS require shortened nodes with full pi chains")

    schema = builder.schema_config
    pf, pi = schema["path_field"], schema.get("path_instance_field", "pi")
    separator = schema.get("separator", ":")
    nodes = {"$ifNull": [f"${schema['composition_array']}", []]}
    serial = 0

    def node_constraint(predicate, variable):
        if predicate.get("operator") in {"AND", "OR"}:
            return {"$" + predicate["operator"].lower(): [node_constraint(p, variable) for p in predicate_children(predicate)]}
        field = f"$${variable}.{builder.format_resolver._data_path(predicate['path'].split('/'))}"
        op = {"=": "$eq", "!=": "$ne", "<>": "$ne", ">": "$gt", ">=": "$gte", "<": "$lt", "<=": "$lte"}[predicate["operator"]]
        return {"$and": [
            {"$eq": [{"$type": field}, "string"]},
            {op: [field, {"$literal": predicate["value"]}]},
        ]}

    def descendant(variable, parent):
        child_path, parent_path = f"$${variable}.{pf}", f"$${parent}.{pf}"
        child_parts, parent_parts = {"$split": [child_path, separator]}, {"$split": [parent_path, separator]}
        length, parent_length = {"$size": child_parts}, {"$size": parent_parts}
        start = {"$subtract": [length, parent_length]}
        return {"$and": [
            {"$gt": [length, parent_length]},
            {"$eq": [{"$slice": [child_parts, start, parent_length]}, parent_parts]},
            {"$eq": [
                {"$slice": [builder._normalized_instance_array_expr(child_path, f"$${variable}.{pi}"), start, parent_length]},
                builder._normalized_instance_array_expr(parent_path, f"$${parent}.{pi}"),
            ]},
        ]}

    async def exists(node, *, parent=None, bound=False):
        nonlocal serial
        if node.get("children"):
            return {"$" + node["operator"].lower(): [
                await exists(child, parent=parent) for child in node["children"].values()
            ]}
        variable = f"contains{serial}"
        serial += 1
        selector = node.get("predicate")
        if selector:
            code = await builder.format_resolver.archetype_resolver.get_archetype_code(selector["value"])
            if code is None:
                raise NotImplementedError("Unable to resolve CONTAINS archetype against the active dictionary")
            pattern = "^" + re.escape(str(code))
            if node.get("rmType") != "COMPOSITION":
                pattern += rf"(?:{re.escape(separator)}[^{re.escape(separator)}]+)*"
            pattern += "$"
        else:
            pattern = builder._root_path_regex()
        conditions = [{"$regexMatch": {"input": builder._safe_string_expr(f"$${variable}.{pf}"), "regex": pattern}}]
        if parent:
            conditions.append(descendant(variable, parent))
        if bound:
            correlation = builder._build_candidate_correlation_expr(spec, node.get("alias"),
                candidate_path_expr=f"$${variable}.{pf}", candidate_instance_expr=f"$${variable}.{pi}")
            if correlation:
                conditions.append(correlation)
        if node.get("nodePredicate"):
            conditions.append(node_constraint(node["nodePredicate"], variable))
        # For a positive binding its ordinary children already have rows. For
        # the negative subtree, existence must include its complete child chain.
        if node.get("contains") and (not bound or node.get("containsNegated")):
            child = await exists(node["contains"], parent=variable)
            conditions.append({"$not": [child]} if node.get("containsNegated") else child)
        return {"$gt": [{"$size": {"$filter": {
            "input": nodes, "as": variable, "cond": {"$and": conditions}, "limit": 1,
        }}}, 0]}

    expressions = [await exists(node, bound=True) for node in checks]
    return {"$match": {"$expr": {"$and": expressions}}}
