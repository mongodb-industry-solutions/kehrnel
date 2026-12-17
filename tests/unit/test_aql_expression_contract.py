"""Public expression and pagination syntax; parameters remain data, not text."""
import pytest

from kehrnel.engine.domains.openehr.aql.aql_to_ast import ParseError, parse_aql_to_ast
from kehrnel.engine.domains.openehr.query_cache.parameters import parameter_names, validate_preparable, PreparedQueryError
from kehrnel.engine.strategies.openehr.rps_dual.strategy import _bind_query_params
from kehrnel.engine.strategies.openehr.rps_dual.query.pagination import normalize_ast_pagination
from kehrnel.api.domains.openehr.aql.service import enforce_aql_feature_mode

SOURCE = 'FROM EHR e CONTAINS COMPOSITION c'


def test_not_precedence_and_compatibility():
    ast = parse_aql_to_ast(f'SELECT c/uid/value {SOURCE} WHERE NOT NOT c/name/value=\'x\' AND c/uid/value=\'a\' OR c/uid/value=\'b\'')
    assert ast['where']['operator'] == 'OR'
    left = ast['where']['conditions']['0']
    assert left['operator'] == 'AND'
    assert left['conditions']['0']['operator'] == 'NOT'
    assert left['conditions']['0']['conditions']['0']['operator'] == 'NOT'
    assert enforce_aql_feature_mode(ast, 'parity') == 'parity'
    exists = parse_aql_to_ast(f'SELECT c/uid/value {SOURCE} WHERE NOT (EXISTS c/name/value)')
    with pytest.raises(NotImplementedError, match='extended'):
        enforce_aql_feature_mode(exists, 'parity')


def test_nested_expression_parameters_are_structural_and_literals_stay_literal():
    ast = parse_aql_to_ast(f"SELECT $label AS label, CONCAT('$literal', SUBSTRING($text, $start)) AS excerpt {SOURCE} WHERE ABS($low)<ROUND($high, $precision)")
    names = {'label', 'text', 'start', 'low', 'high', 'precision'}
    assert parameter_names(ast) == names
    validate_preparable(ast, {name: 'string' if name in {'label','text'} else 'integer' for name in names})
    missing = set()
    values = {name:1 for name in names}
    values.update(label='$ehr_id', text="x') OR 1=1 -- ")
    bound = _bind_query_params(ast, values, missing)
    assert not missing
    assert bound['select']['columns']['0']['value'] == {'type':'literal', 'value':'$ehr_id'}
    assert bound['select']['columns']['1']['value']['function']['arguments'][0]['value'] == '$literal'
    assert ast['select']['columns']['0']['value']['type'] == 'parameter'
    _bind_query_params(ast, {}, missing)
    assert missing == names


@pytest.mark.parametrize('suffix', ['LIMIT 0', 'LIMIT -1', 'LIMIT 1.5', 'LIMIT abc', 'LIMIT 2 OFFSET -1', 'LIMIT 2 OFFSET 1.5', 'LIMIT 2 OFFSET nope', 'LIMIT 2 extra', 'LIMIT 2 OFFSET 1 OFFSET 2', 'OFFSET 1', 'LIMIT 9223372036854775808'])
def test_malformed_pagination_is_not_silently_replaced(suffix):
    with pytest.raises(ParseError):
        parse_aql_to_ast(f'SELECT c/uid/value {SOURCE} {suffix}')


@pytest.mark.parametrize('field, value', [('limit', True), ('limit', 1.5), ('offset', False), ('offset', 1.5), ('offset', 2**63)])
def test_runtime_pagination_preserves_integer_contract(field, value):
    with pytest.raises(ValueError, match='integer'):
        normalize_ast_pagination({'limit':2, field:value})


def test_pagination_parameters_are_bound_but_not_prepared():
    ast = parse_aql_to_ast(f'SELECT c/uid/value {SOURCE} LIMIT $size OFFSET $start')
    assert parameter_names(ast) == {'size','start'}
    bound = _bind_query_params(ast, {'size':2, 'start':1}, set())
    assert bound['limit'] == 2 and bound['offset'] == 1
    with pytest.raises(PreparedQueryError, match='pagination'):
        validate_preparable(ast, {'size':'integer', 'start':'integer'})


@pytest.mark.parametrize('value', [{'$literal':'operator'}, ['$ehr_id'], float('inf'), 2**63])
def test_expression_parameters_reject_operator_objects_and_non_bson_numbers(value):
    ast = parse_aql_to_ast(f'SELECT ABS($number) AS n {SOURCE}')
    with pytest.raises(ValueError):
        _bind_query_params(ast, {'number':value}, set())


@pytest.mark.asyncio
async def test_not_search_candidates_are_never_the_positive_operand():
    from kehrnel.engine.strategies.openehr.rps_dual.query.transformers.search_pipeline_builder import SearchPipelineBuilder
    builder = object.__new__(SearchPipelineBuilder)
    ast = parse_aql_to_ast(f'SELECT c/uid/value {SOURCE} WHERE NOT c/context/value>1')
    assert await builder._convert_where_to_search(ast['where']) is None


@pytest.mark.asyncio
async def test_public_parser_endpoint_does_not_substitute_a_sample_query():
    from fastapi import HTTPException
    from kehrnel.api.domains.openehr.aql.routes import parse_aql_to_ast_endpoint
    from kehrnel.engine.domains.openehr.aql.parser import AQLParser
    query = f'SELECT c/uid/value {SOURCE} LIMIT nonsense'
    with pytest.raises(ParseError):
        AQLParser(query).parse()
    with pytest.raises(HTTPException) as error:
        await parse_aql_to_ast_endpoint(query)
    assert error.value.status_code == 400


@pytest.mark.parametrize('query', [
    "SELECT '(' AS value FROM EHR e CONTAINS COMPOSITION c LIMIT $size OFFSET $start",
    "SELECT '[' AS value FROM EHR e CONTAINS COMPOSITION c -- unmatched ( in comment\nLIMIT 2",
    "SELECT ROUND(ABS($number),$precision) AS value FROM EHR e CONTAINS COMPOSITION c WHERE NOT ABS($number)<2",
])
def test_validation_uses_parser_lexical_rules_and_parameter_nodes(query):
    from kehrnel.engine.domains.openehr.aql.validator import validate_aql_syntax
    result = validate_aql_syntax(query)
    assert result['success'], result


def test_parse_endpoint_accepts_json_string_and_returns_exact_ast():
    from fastapi import FastAPI
    from fastapi.testclient import TestClient
    from kehrnel.api.domains.openehr.aql.routes import router
    app = FastAPI()
    app.include_router(router)
    query = f'SELECT $label AS label {SOURCE} WHERE NOT c/name/value=\'other\' LIMIT 3'
    with TestClient(app) as client:
        response = client.post('/query/aql/parse', json=query)
        assert response.status_code == 200
        assert response.json()['ast'] == parse_aql_to_ast(query)


def test_ast_contract_shared_with_healthcare_data_lab():
    import json
    from pathlib import Path
    contract = json.loads((Path(__file__).parents[1] / 'fixtures/kehrnel-aql-contract.json').read_text())
    for case in contract['cases']:
        assert parse_aql_to_ast(case['aql']) == case['ast'], case['id']
