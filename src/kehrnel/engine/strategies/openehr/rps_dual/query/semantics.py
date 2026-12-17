"""Reject syntax whose semantics cannot be preserved by this strategy."""
import re

def validate_semantics(ast):
    def walk(node, ancestor_archetypes=frozenset()):
        if not isinstance(node, dict):
            return
        if node.get("children"):
            raise NotImplementedError("Branched CONTAINS requires independent alias-row bindings; it is not yet supported.")
        if node.get("containsNegated") and node.get("rmType") not in {"COMPOSITION", "VERSION"}:
            raise NotImplementedError("NOT CONTAINS beneath a repeated alias requires an instance-scoped anti-join; it is not yet supported.")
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
                    raise NotImplementedError("Named or compound CONTAINS predicates are not supported; no predicate was discarded.")
                if value in ancestor_archetypes:
                    raise NotImplementedError("Recursive CONTAINS bindings of the same archetype require depth-aware ancestry matching; they are not yet supported.")
                ancestor_archetypes = ancestor_archetypes | {value}
        for key, value in node.items():
            if isinstance(value, dict):
                walk(value, ancestor_archetypes)
    walk(ast.get("contains"))
