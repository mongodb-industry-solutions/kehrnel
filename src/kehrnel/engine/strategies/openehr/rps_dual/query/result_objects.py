"""Canonical RM projections at the execution boundary.

The aggregation carries the source snapshot and exact node occurrence for object
cells. It never fetches a newer composition after the query has executed.
"""
from ..ingest.encoding import PathCodec
from ..ingest.unflattener import CompositionUnflattener
from .transformers.format_resolver import split_aql_path

MARKER = "__kehrnel_rm_projection_v1"


def may_return_object(path):
    parts = split_aql_path(path)
    if len(parts) == 1:
        return True
    leaf = parts[-1]
    if leaf == "id" and parts[-2] in {"identifiers", "value"}:
        return False
    if leaf == "value":
        # ELEMENT.value is a DATA_VALUE; the value attribute of a DATA_VALUE
        # or identifier is primitive. Untyped collection navigation is retained.
        return len(parts) == 2 or parts[-2].split("[", 1)[0] in {"items", "data", "events", "content"}
    return leaf not in {"magnitude", "units", "code_string", "archetype_node_id",
                        "location", "namespace", "type", "_type", "precision",
                        "accuracy", "accuracy_is_percent", "is_integral", "numerator",
                        "denominator", "size", "uri"}


async def object_projection(builder, path, expression, fanout, ast):
    if builder.format != "shortened" or not may_return_object(path):
        return expression
    if path.split("/", 1)[0] == builder.ehr_alias:
        return expression
    # VERSION commit-time compatibility paths resolve to scalar metadata even
    # when the optional /value suffix is omitted.
    if builder.format_resolver.resolve_document_field(path):
        return expression
    # Grouping/sorting a transport reference is not canonical RM equality.
    # Fail explicitly until those operations run on reconstructed objects.
    if ast.get("select", {}).get("distinct") or ast.get("groupBy") or any(
        c.get("value", {}).get("type") == "aggregateFunctionCall"
        for c in ast.get("select", {}).get("columns", {}).values()
    ):
        raise NotImplementedError("DISTINCT and grouping of RM object projections are not supported")
    order = ast.get("orderBy") or {}
    order = order.get("columns", order)
    if any(c.get("path") == path for c in order.values() if isinstance(c, dict)):
        raise NotImplementedError("Ordering by an RM object is not supported; select a scalar sort path")
    source = await builder._resolve_projection_source(path, fanout)
    if not source:
        return expression
    _, data_path = await builder.format_resolver.translate_aql_path(path)
    if source["kind"] == "filtered":
        source = dict(source)
        if fanout and path.split("/", 1)[0] in fanout.get("aliases", []):
            correlation = builder._build_candidate_correlation_expr(
                fanout, path.split("/", 1)[0],
                candidate_path_expr="$$node." + builder.schema_config["path_field"],
                candidate_instance_expr="$$node." + builder.schema_config.get("path_instance_field", "pi"))
            if correlation:
                source["nodes_expr"] = {"$filter": {"input": source["nodes_expr"], "as": "node", "cond": correlation}}
        node_expr = builder._first_matching_node_value(
            source["nodes_expr"], path_field=source["path_field"],
            path_regex_pattern=source["path_regex_pattern"], data_path=data_path,
            name_predicates=source.get("name_predicates"))
        node_expr["$let"]["in"] = "$$node"
    else:
        direct = source.get("expr")
        if isinstance(direct, dict) and "$ifNull" in direct:
            direct = direct["$ifNull"][0]
        suffix = "." + data_path
        if not isinstance(direct, str) or not direct.endswith(suffix):
            return expression
        node_expr = direct[:-len(suffix)]
    nodes = (builder._full_composition_nodes_expr() if hasattr(builder, "_full_composition_nodes_expr")
             else "$" + builder.schema_config["composition_array"])
    schema = builder.schema_config
    return {"$let": {"vars": {"rmNode": node_expr, "rmValue": expression}, "in": {
        "$cond": [{"$in": [{"$type": "$$rmValue"}, ["object", "array", "missing"]]},
            {MARKER: {"$literal": True}, "nodes": nodes,
             "path": {"$ifNull": ["$$rmNode." + schema["path_field"], None]},
             "instance": {"$ifNull": ["$$rmNode." + schema.get("path_instance_field", "pi"), None]},
             "tail": {"$literal": data_path.split(".")[1:]}}, "$$rmValue"]}}}


def share_object_source(projection):
    """Carry a single snapshot per row even when several RM objects are selected."""
    references = []
    def visit(value):
        if isinstance(value, dict):
            if value.get(MARKER) == {"$literal": True}:
                references.append(value)
            else:
                for child in value.values():
                    visit(child)
        elif isinstance(value, list):
            for child in value:
                visit(child)
    visit(projection)
    if not references:
        return
    name = "__kehrnel_rm_source"
    while name in projection:
        name += "_"
    nodes = references[0]["nodes"]
    for reference in references:
        reference.pop("nodes")
        reference["source"] = {"$literal": name}
    projection[name] = {MARKER: {"$literal": "source"}, "nodes": nodes}


def decode_object_rows(rows, schema, shortcuts, codes, value_shortcuts=None):
    value_shortcuts = value_shortcuts or {}
    shortcuts = {k:v for k,v in shortcuts.items() if k not in value_shortcuts}
    codec = PathCodec(ar_codes={k:v for k,v in codes.items() if not k.startswith("at")},
                      at_codes={k:v for k,v in codes.items() if k.startswith("at")},
                      separator=schema.get("separator", ":"), shortcuts=shortcuts)
    decoder = CompositionUnflattener(codec=codec, shortcuts=shortcuts, value_shortcuts=value_shortcuts,
        nodes_field=schema.get("composition_array", "cn"), path_field=schema.get("path_field", "p"),
        data_field=schema.get("data_field", "data"), pi_field=schema.get("path_instance_field", "pi"))
    inverse = {v:k for k,v in shortcuts.items()}
    def descend(value, tail):
        if not tail:
            return value
        if isinstance(value, list):
            return [descend(item, tail) for item in value]
        if not isinstance(value, dict):
            return None
        return descend(value.get(inverse.get(tail[0], tail[0])), tail[1:])
    def decode(cell, row):
        if not isinstance(cell, dict) or cell.get(MARKER) is not True:
            return cell
        if cell.get("path") is None:
            return None
        nodes = cell.get("nodes") if "nodes" in cell else row[cell["source"]]["nodes"]
        value = decoder.unflatten({decoder.nodes_field: nodes},
            node_path=cell["path"], node_instance=cell.get("instance"))
        return descend(value, cell["tail"])
    return [{key: decode(value, row) for key,value in row.items()
             if not (isinstance(value, dict) and value.get(MARKER) == "source")}
            for row in rows]
