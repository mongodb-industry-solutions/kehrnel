"""Reject syntax whose semantics cannot be preserved by this strategy."""
import re

def validate_semantics(ast):
    from .contains_clause import count_negated_contains_edges
    if count_negated_contains_edges(ast.get("contains")) > 1:
        raise NotImplementedError("Multiple NOT CONTAINS edges are not supported yet.")
    negative_aliases = set()
    def walk(node, ancestor_archetypes=frozenset(), negated=False):
        if not isinstance(node, dict):
            return
        if node.get("children"):
            raise NotImplementedError("Branched CONTAINS requires independent alias-row bindings; it is not yet supported.")
        if negated and node.get("alias"):
            negative_aliases.add(node["alias"])
        if node.get("containsNegated") and node.get("rmType") == "VERSION":
            raise NotImplementedError("NOT CONTAINS under VERSION requires version-history semantics")
        predicate = node.get("predicate")
        if node.get("rmType") not in {None, "COMPOSITION", "VERSION"} and not predicate:
            raise NotImplementedError("Unconstrained RM aliases require type-based row bindings; use an archetype predicate")
        if isinstance(predicate, dict):
            if node.get("rmType") == "VERSION":
                raise NotImplementedError("VERSION predicates require a version-history query store; they are not yet supported.")
            if predicate.get("path") == "archetype_node_id":
                value = predicate.get("value")
                # Legacy IR uses dictionary names as well as full archetype IDs.
                # Reject predicate syntax the parser has collapsed into one ID.
                if not isinstance(value, str) or not re.fullmatch(r"[A-Za-z0-9_.-]+", value):
                    raise NotImplementedError("CONTAINS requires a fixed archetype identifier; invalid or dynamic selectors are not supported")
                if re.fullmatch(r"at[0-9]+(?:\.[0-9]+)*", value):
                    raise NotImplementedError("AT-code class bindings in CONTAINS are not yet supported; use an archetype binding with an identified path")
                if value in ancestor_archetypes:
                    raise NotImplementedError("Recursive CONTAINS bindings of the same archetype require depth-aware ancestry matching; they are not yet supported.")
                ancestor_archetypes = ancestor_archetypes | {value}
        walk(node.get("contains"), ancestor_archetypes, negated or bool(node.get("containsNegated")))
    walk(ast.get("contains"))
    def references(value):
        if isinstance(value, dict):
            for key, child in value.items():
                if key in {"path", "args"} and isinstance(child, str) and child.split("/", 1)[0] in negative_aliases:
                    raise NotImplementedError("Aliases inside NOT CONTAINS cannot be referenced outside their negative binding")
                references(child)
        elif isinstance(value, list):
            for child in value:
                references(child)
    for section in ("select", "where", "orderBy", "let"):
        references(ast.get(section))
