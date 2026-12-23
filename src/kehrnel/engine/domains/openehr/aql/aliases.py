"""Compiler-only binding for optional EHR aliases in valid AQL."""
from copy import deepcopy


def with_ehr_alias(ast):
    if (ast.get("from") or {}).get("rmType") != "EHR" or ast["from"].get("alias"):
        return ast
    # Never collide with a user alias, and never change the caller's AST.
    aliases = set()
    def collect(node):
        if isinstance(node, dict):
            if node.get("alias"):
                aliases.add(node["alias"])
            for value in node.values():
                collect(value)
        elif isinstance(node, list):
            for value in node:
                collect(value)
    collect(ast)
    alias = "__kehrnel_ehr"
    while alias in aliases:
        alias += "_"
    result = deepcopy(ast)
    result["from"]["alias"] = alias
    return result
