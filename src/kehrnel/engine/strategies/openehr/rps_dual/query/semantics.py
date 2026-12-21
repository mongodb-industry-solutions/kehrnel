"""Reject syntax whose semantics cannot be preserved by this strategy."""
import re

def validate_semantics(ast):
    negative_aliases = set()
    aliases = {(ast.get("from") or {}).get("alias")}
    def walk(node, ancestor_archetypes=frozenset(), negated=False, in_composition=False):
        if not isinstance(node, dict):
            return
        if node.get("children"):
            if not in_composition:
                raise NotImplementedError("Cross-composition CONTAINS joins are not supported; bind siblings beneath one COMPOSITION")
            if node.get("operator") not in {"AND", "OR"}:
                raise NotImplementedError("CONTAINS groups require AND or OR")
            for child in node["children"].values():
                walk(child, ancestor_archetypes, negated, in_composition)
            return
        alias = node.get("alias")
        if alias:
            if alias in aliases:
                raise ValueError(f"Duplicate FROM/CONTAINS alias '{alias}'")
            aliases.add(alias)
        if in_composition and node.get("rmType") in {"COMPOSITION", "VERSION", "EHR"}:
            raise NotImplementedError("Nested COMPOSITION/VERSION/EHR bindings are not supported")
        in_composition = in_composition or node.get("rmType") == "COMPOSITION"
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
        walk(node.get("contains"), ancestor_archetypes, negated or bool(node.get("containsNegated")), in_composition)
    walk(ast.get("contains"))
    from kehrnel.engine.domains.openehr.aql.aql_to_ast import AQLToASTParser
    parser = AQLToASTParser("")

    def expression_aliases(text):
        text = re.sub(r"^DISTINCT\s+", "", text.strip(), flags=re.I)
        function = re.fullmatch(r"\w+\s*\((.*)\)", text, re.DOTALL)
        if function:
            for argument in parser._split_by_commas(function.group(1)):
                yield from expression_aliases(argument)
        elif not text.startswith(("'", '"')):
            yield text.split("/", 1)[0]

    def references(value):
        if isinstance(value, dict):
            for key, child in value.items():
                if key in {"path", "args"} and isinstance(child, str):
                    expressions = parser._split_by_commas(child) if key == "args" else [child]
                    if any(alias in negative_aliases for expr in expressions for alias in expression_aliases(expr)):
                        raise NotImplementedError("Aliases inside NOT CONTAINS cannot be referenced outside their negative binding")
                references(child)
        elif isinstance(value, list):
            for child in value:
                references(child)
    if negative_aliases:
        for section in ("select", "where", "orderBy", "let"):
            references(ast.get(section))
