"""AQL 1.1 lexical and scalar-expression boundaries, independent of MongoDB."""
import pytest

from kehrnel.engine.domains.openehr.aql.aql_to_ast import AQLToASTParser, ParseError, parse_aql_to_ast
from kehrnel.engine.strategies.openehr.rps_dual.query.transformers.pipeline_builder import PipelineBuilder
from kehrnel.engine.strategies.openehr.rps_dual.query.transformers.search_pipeline_builder import SearchPipelineBuilder

SOURCE = "FROM EHR e CONTAINS COMPOSITION c"


def test_comments_keywords_escapes_and_whitespace_in_literals():
    ast = parse_aql_to_ast("""-- Query comment
        SELECT ' FROM  WHERE ORDER BY LIMIT -- literal ' AS text, '' AS empty,
               'can\\'t' AS escaped, '$field' AS dollar
        FROM EHR e CONTAINS COMPOSITION c -- Ignore WHERE c/x = 9
        WHERE CONTAINS('x = LIKE MATCHES', '= LIKE') = true
    """)
    assert [col['value']['value'] for col in ast['select']['columns'].values()] == [
        ' FROM  WHERE ORDER BY LIMIT -- literal ', '', "can't", '$field',
    ]
    assert ast['where']['path'] == "CONTAINS('x = LIKE MATCHES', '= LIKE')"
    assert ast['where']['value'] is True


@pytest.mark.parametrize('text, expected', [('TRUE', True), ('false', False), ('NULL', None), ('1e2', 100.0), ('-.5', -.5), ("'007'", '007'), ("'2026-12-17'", '2026-12-17')])
def test_scalar_literals_keep_their_types(text, expected):
    value = parse_aql_to_ast(f'SELECT {text} AS v {SOURCE}')['select']['columns']['0']['value']
    assert value['type'] == 'literal'
    assert value['value'] == expected
    assert type(value['value']) is type(expected)


@pytest.mark.parametrize('text', ['1e999', '9' * 400, "'unterminated", "'raw\nnewline'"])
def test_invalid_literals_fail_before_database_access(text):
    with pytest.raises(ParseError):
        parse_aql_to_ast(f'SELECT {text} AS v {SOURCE}')


def test_comparison_operators_and_rhs_functions_are_not_lost():
    ast = parse_aql_to_ast(f"SELECT c/uid/value {SOURCE} WHERE LENGTH('>=') <> LENGTH('x')")
    assert ast['where']['operator'] == '<>'
    assert ast['where']['value']['type'] == 'functionCall'
    assert ast['where']['path'] == "LENGTH('>=')"


@pytest.mark.parametrize('parameter', ['limit', 'from', 'where', 'and', 'or', 'some_LIMIT'])
def test_keywords_in_parameters_and_paths_do_not_start_clauses(parameter):
    ast = parse_aql_to_ast(f'SELECT c/limit/value AS limit_value {SOURCE} WHERE c/from/value>${parameter} LIMIT 3')
    assert ast['where']['path'] == 'c/from/value'
    assert ast['where']['value'] == '$' + parameter
    assert ast['limit'] == 3


@pytest.mark.asyncio
@pytest.mark.parametrize('function, error', [
    ('ABS()', ValueError), ('MOD(1)', ValueError), ('ROUND(1,2,3)', ValueError),
    ('NOW(1)', ValueError), ('CONTAINS(1)', ValueError), ('POSITION(1)', ValueError),
    ("CONCAT_WS(',')", ValueError), ('CONCAT(1,)', ValueError),
    ('ABS($value)', NotImplementedError), ('ABS(COUNT(*))', NotImplementedError),
    ("TERMINOLOGY('expand','service','uri')", NotImplementedError),
])
async def test_unsupported_scalar_forms_fail_explicitly(function, error):
    builder = PipelineBuilder('e', 'c', {'format': 'shortened'}, None, {})
    with pytest.raises(error):
        await builder._build_value_projection_expr(AQLToASTParser('')._parse_column_value(function), None)


@pytest.mark.asyncio
async def test_search_never_uses_function_text_to_exclude_candidates():
    # No resolver: attempting to turn a function into an index path must fail.
    builder = object.__new__(SearchPipelineBuilder)
    ast = parse_aql_to_ast(f"SELECT c/uid/value {SOURCE} WHERE LENGTH(c/name/value)>3")
    assert await builder._handle_direct_condition_search(ast['where']) is None


@pytest.mark.asyncio
async def test_function_predicates_require_an_exact_evaluator():
    builder = PipelineBuilder('e', 'c', {'format':'full'}, None, {})
    ast = parse_aql_to_ast(f"SELECT c/uid/value {SOURCE} WHERE LENGTH('x')=2")
    with pytest.raises(NotImplementedError, match='full occurrence identity'):
        await builder.build_row_exact_match_stage(ast)
