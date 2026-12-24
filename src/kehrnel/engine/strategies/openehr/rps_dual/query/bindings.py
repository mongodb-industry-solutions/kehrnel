"""Independent occurrence bindings for positive CONTAINS trees.

AND forms the product of its operands beneath one bound parent. OR forms the
product of optional operands, retaining nulls for absent *complete* branches.
No partial child chain is allowed to leak out of a failed OR operand.
"""
import re
from copy import deepcopy


def has_positive_branches(node):
    if not isinstance(node, dict):
        return False
    if node.get("children"):
        return True
    return not node.get("containsNegated") and has_positive_branches(node.get("contains"))


def ancestry_match(builder, child_path, child_pi, parent_path, parent_pi, *, strict=False):
    """Compare complete path and occurrence suffixes, including scalar edges."""
    separator = builder.schema_config.get("separator", ":")
    child = {"$split": [child_path, separator]}
    parent = {"$split": [parent_path, separator]}
    length, parent_length = {"$size": child}, {"$size": parent}
    start = {"$subtract": [length, parent_length]}
    return {"$cond": [
        {"$and": [{"$eq": [{"$type": parent_path}, "string"]},
                  {"$eq": [{"$type": child_path}, "string"]}]},
        {"$and": [
            {"$gt" if strict else "$gte": [length, parent_length]},
            {"$eq": [{"$slice": [child, start, parent_length]}, parent]},
            {"$eq": [
                {"$slice": [builder._normalized_instance_array_expr(child_path, child_pi), start, parent_length]},
                builder._normalized_instance_array_expr(parent_path, parent_pi),
            ]},
        ]}, False,
    ]}


async def build_binding_spec(builder, ast):
    if builder.format != "shortened" or not builder._supports_exact_row_correlation():
        raise NotImplementedError("Branched CONTAINS requires shortened nodes with full pi chains")
    tree = deepcopy(ast["contains"])
    slots, codes = {}, {}
    serial = 0

    async def visit(node, negative=False):
        nonlocal serial
        if node.get("children"):
            for child in node["children"].values():
                await visit(child, negative)
            return
        if node.get("rmType") != "VERSION":
            node["binding_slot"] = f"b{serial}"
            serial += 1
            selector = node.get("predicate")
            if selector:
                code = await builder.format_resolver.archetype_resolver.get_archetype_code(selector["value"])
                if code is None:
                    # No record can carry this selector in the active immutable
                    # dictionary snapshot. Preserve empty/optional branch semantics.
                    node["binding_unresolved"] = True
                else:
                    node["binding_code"] = str(code)
            alias = node.get("alias")
            if alias and not negative:
                slots[alias] = node["binding_slot"]
                if selector and "binding_code" in node:
                    codes[alias] = node["binding_code"]
        if node.get("contains"):
            await visit(node["contains"], negative or bool(node.get("containsNegated")))
    await visit(tree)
    return {"mode":"bindings", "tree":tree, "slots":slots,
            "aliases":list(slots), "full_aliases":list(slots), "full_alias_codes":codes}


def build_binding_stages(builder, spec):
    from .contains_predicates import predicate_children
    schema = builder.schema_config
    pf, pi = schema["path_field"], schema.get("path_instance_field", "pi")
    separator = schema.get("separator", ":")
    nodes = {"$ifNull": [f"${schema['composition_array']}", []]}
    serial = 0

    def variable():
        nonlocal serial
        serial += 1
        return f"binding{serial}"

    def constraint(predicate, ref):
        if predicate.get("operator") in {"AND", "OR"}:
            return {"$" + predicate["operator"].lower(): [constraint(p, ref) for p in predicate_children(predicate)]}
        field = ref + "." + builder.format_resolver._data_path(predicate["path"].split("/"))
        op = {"=":"$eq", "!=":"$ne", "<>":"$ne", ">":"$gt", ">=":"$gte", "<":"$lt", "<=":"$lte"}[predicate["operator"]]
        return {"$and": [{"$eq": [{"$type": field}, "string"]}, {op: [field, {"$literal": predicate["value"]}]}]}

    def null_row(node):
        result = {}
        if node.get("binding_slot"):
            result[node["binding_slot"]] = None
        for child in (node.get("children") or {}).values():
            result.update(null_row(child))
        if node.get("contains") and not node.get("containsNegated"):
            result.update(null_row(node["contains"]))
        return result

    def product(arrays):
        result = [{}]
        for array in arrays:
            left, right = variable(), variable()
            result = {"$reduce": {"input":result, "initialValue":[], "in":{
                "$let": {"vars":{left:"$$this"}, "in":{"$concatArrays":["$$value", {
                    "$map":{"input":array, "as":right, "in":{"$mergeObjects":[f"$${left}", f"$${right}"]}}
                }]}}
            }}}
        return result

    def rows(node, parent=None):
        if node.get("children"):
            children = list(node["children"].values())
            names = [variable() for _ in children]
            operands = {name:rows(child, parent) for name, child in zip(names, children)}
            arrays = [f"$${name}" for name in names]
            if node["operator"] == "OR":
                optional = [{"$cond":[{"$gt":[{"$size":array},0]}, array, [null_row(child)]]}
                            for array, child in zip(arrays, children)]
                result = {"$cond":[{"$or":[{"$gt":[{"$size":array},0]} for array in arrays]}, product(optional), []]}
            else:
                result = product(arrays)
            return {"$let":{"vars":operands, "in":result}}
        if node.get("rmType") == "VERSION":
            return rows(node["contains"], parent)
        name = variable()
        ref = f"$${name}"
        code = node.get("binding_code")
        pattern = "(?!)" if node.get("binding_unresolved") else "^" + re.escape(code) if code is not None else builder._root_path_regex()
        if code is not None:
            if node["rmType"] != "COMPOSITION":
                pattern += rf"(?:{re.escape(separator)}[^{re.escape(separator)}]+)*"
            pattern += "$"
        conditions = [{"$regexMatch":{"input":builder._safe_string_expr(f"{ref}.{pf}"), "regex":pattern}}]
        if parent:
            conditions.append(ancestry_match(builder, f"{ref}.{pf}", f"{ref}.{pi}", f"{parent}.{pf}", f"{parent}.{pi}", strict=True))
        if node.get("nodePredicate"):
            conditions.append(constraint(node["nodePredicate"], ref))
        child = node.get("contains")
        if child and node.get("containsNegated"):
            conditions.append({"$eq":[{"$size":rows(child, ref)}, 0]})
        matches = {"$filter":{"input":nodes, "as":name, "cond":{"$and":conditions}}}
        own = {node["binding_slot"]:ref}
        if not child or node.get("containsNegated"):
            return {"$map":{"input":matches, "as":name, "in":own}}
        child_row = variable()
        descendants = {"$map":{"input":rows(child, ref), "as":child_row,
                                "in":{"$mergeObjects":[own, f"$${child_row}"]}}}
        return {"$reduce":{"input":matches, "initialValue":[], "in":{
            "$let":{"vars":{name:"$$this"}, "in":{"$concatArrays":["$$value", descendants]}}
        }}}

    return [
        {"$set":{"__binding_nodes":rows(spec["tree"])}},
        {"$unwind":"$__binding_nodes"},
        {"$set":{
            "__fanout_paths":{alias:{"$ifNull":[f"$__binding_nodes.{slot}.{pf}",None]} for alias,slot in spec["slots"].items()},
            "__fanout_instances":{alias:{"$ifNull":[f"$__binding_nodes.{slot}.{pi}",None]} for alias,slot in spec["slots"].items()},
        }},
    ]
