"""Boolean grouping must survive parsing before either query engine sees it."""
import pytest

from kehrnel.engine.domains.openehr.aql.aql_to_ast import parse_aql_to_ast
from kehrnel.engine.strategies.openehr.rps_dual.query.contains_predicates import normalize_contains_predicates
from kehrnel.engine.strategies.openehr.rps_dual.query.semantics import validate_semantics


@pytest.mark.parametrize("expression", [
    "c/x=1 AND c/y=2 OR c/z=3",
    "(c/x=1 AND c/y=2) OR(c/z=3)",
    "((c/x=1 AND c/y=2) OR(c/z=3))",
])
def test_and_binds_before_or(expression):
    ast = parse_aql_to_ast(f"SELECT c/uid/value FROM EHR e CONTAINS COMPOSITION c WHERE {expression}")
    where = ast["where"]
    assert where["operator"] == "OR"
    assert where["conditions"]["0"]["operator"] == "AND"
    assert where["conditions"]["1"]["path"] == "c/z"


def test_negative_groups_preserve_parent_and_nested_edge():
    query = """SELECT c/uid/value FROM EHR e CONTAINS COMPOSITION c
        NOT CONTAINS ((CLUSTER a[openEHR-EHR-CLUSTER.a.v1]
        NOT CONTAINS CLUSTER b[openEHR-EHR-CLUSTER.b.v1])
        AND CLUSTER d[openEHR-EHR-CLUSTER.d.v1]
        OR CLUSTER f[openEHR-EHR-CLUSTER.f.v1])"""
    ast = normalize_contains_predicates(parse_aql_to_ast(query))
    validate_semantics(ast)
    root = ast["contains"]
    assert root["containsNegated"]
    group = root["contains"]
    assert group["operator"] == "OR"
    branch = group["children"]["0"]
    assert branch["operator"] == "AND"
    assert branch["children"]["0"]["containsNegated"]
    assert branch["children"]["0"]["contains"]["alias"] == "b"
    for reference in ("b/name/value", "COUNT(b)", "d/name/value", "COUNT(DISTINCT b/name/value)",
                      "CONCAT('prefix', b/name/value)", "LENGTH(CONCAT('prefix', b/name/value))"):
        with pytest.raises(NotImplementedError, match="negative binding"):
            validate_semantics(normalize_contains_predicates(parse_aql_to_ast(query.replace("c/uid/value", reference))))
    validate_semantics(normalize_contains_predicates(parse_aql_to_ast(query.replace("c/uid/value", "CONCAT(c/name/value, 'b/name/value')"))))


def test_explicit_grouping_changes_precedence():
    ast = parse_aql_to_ast("SELECT c/uid/value FROM EHR e CONTAINS COMPOSITION c WHERE (c/x=1 OR c/y=2) AND c/z=3")
    assert ast["where"]["operator"] == "AND"
    assert ast["where"]["conditions"]["0"]["operator"] == "OR"


@pytest.mark.parametrize("source, error, message", [
    ("COMPOSITION c AND COMPOSITION d", NotImplementedError, "Cross-composition"),
    ("COMPOSITION c CONTAINS COMPOSITION d", NotImplementedError, "Nested COMPOSITION"),
    ("COMPOSITION c CONTAINS (CLUSTER a[openEHR-EHR-CLUSTER.test.v1] AND CLUSTER a[openEHR-EHR-CLUSTER.test.v1])", ValueError, "Duplicate"),
])
def test_sibling_admission_rejects_ambiguous_or_cross_document_bindings(source, error, message):
    with pytest.raises(error, match=message):
        validate_semantics(parse_aql_to_ast("SELECT c/uid/value FROM EHR e CONTAINS " + source))


@pytest.mark.asyncio
@pytest.mark.parametrize("format, instance_mode", [("full","chain"),("shortened","scalar")])
async def test_sibling_bindings_require_full_occurrence_storage(format, instance_mode):
    from types import SimpleNamespace
    from kehrnel.engine.strategies.openehr.rps_dual.query.bindings import build_binding_spec
    builder = SimpleNamespace(format=format, _supports_exact_row_correlation=lambda:instance_mode=="chain")
    with pytest.raises(NotImplementedError, match="full pi chains"):
        await build_binding_spec(builder, {})
