"""Stored-query acceptance: field values, ordering, limits and isolation.
Synthetic records only; the five supplied query texts are preserved in fixtures.
"""
import os, json, copy, re
from pathlib import Path
import pytest
from uuid import uuid4
from bson import BSON
from motor.motor_asyncio import AsyncIOMotorClient
from kehrnel.engine.core.types import StrategyContext
from kehrnel.engine.strategies.openehr.rps_dual.strategy import RPSDualStrategy, MANIFEST
from kehrnel.engine.strategies.openehr.rps_dual.ingest.flattener import CompositionFlattener
from kehrnel.engine.domains.openehr.aql.aql_to_ast import AQLToASTParser
ARRAYS = {'content', 'items', 'activities'}

def set_path(root, path, value):
    parts = path.split('/')[1:]
    node = root
    for part in parts[:-1]:
        match = re.fullmatch('([^\\[]+)(?:\\[([^\\]]+)\\])?', part)
        key, code = match.groups()
        if key in ARRAYS:
            items = node.setdefault(key, [])
            child = next((item for item in items if item.get('archetype_node_id') == code), None)
            if child is None:
                child = {'archetype_node_id': code, '_type': 'CLUSTER' if key == 'items' else 'ADMIN_ENTRY', 'name': {'_type': 'DV_TEXT', 'value': code}}
                items.append(child)
            node = child
        else:
            node = node.setdefault(key, {})
            if code:
                node['archetype_node_id'] = code
            if key == 'other_context':
                node.setdefault('archetype_node_id', 'at0001')
                node.setdefault('_type', 'ITEM_TREE')
    node[parts[-1]] = value

def make_fixture(query):
    ast = AQLToASTParser(query['q']).parse()
    columns = list(ast['select']['columns'].values())
    c = {'_type': 'COMPOSITION', 'archetype_node_id': 'openEHR-EHR-COMPOSITION.test.v1', 'name': {'_type': 'DV_TEXT', 'value': 'Synthetic'}, 'uid': {'_type': 'OBJECT_VERSION_ID', 'value': 'synthetic::test::1'}, 'archetype_details': {'template_id': {'value': 'ExampleSynthetic'}}, 'context': {'_type': 'EVENT_CONTEXT', 'start_time': {'_type': 'DV_DATE_TIME', 'value': '2026-12-20T10:00:00Z'}}, 'composer': {'_type': 'PARTY_IDENTIFIED', 'name': 'Synthetic clinician'}}
    d = {'_type': 'EVALUATION', 'archetype_node_id': 'openEHR-EHR-EVALUATION.problem_diagnosis.v1', 'name': {'_type': 'DV_TEXT', 'value': 'Synthetic diagnosis'}}
    q = {'_type': 'CLUSTER', 'archetype_node_id': 'openEHR-EHR-CLUSTER.problem_qualifier.v2', 'name': {'_type': 'DV_TEXT', 'value': 'Qualifier'}}
    expected = []
    for i, column in enumerate(columns):
        path = column['value']['path']
        alias = column.get('alias') or path
        value = f'synthetic-{i}'
        if path == 'c/uid/value':
            value = 'synthetic::test::1'
        elif path == 'c/context/start_time/value':
            value = '2026-12-20T10:00:00Z'
        elif path == 'c/archetype_details/template_id/value':
            value = 'ExampleSynthetic'
        elif path == 'c/composer/name':
            value = 'Synthetic clinician'
        set_path({'c': c, 'd': d, 'q': q}[path.split('/')[0]], path, value)
        expected.append(value)
    if 'all_diagnoses' in query['name']:
        d['data']['items'].append(q)
        section = {'_type': 'SECTION', 'archetype_node_id': 'openEHR-EHR-SECTION.adhoc.v1', 'name': {'_type': 'DV_TEXT', 'value': 'Consulta'}, 'items': [d]}
        distractor = copy.deepcopy(section)
        distractor['name']['value'] = 'Different section'
        distractor['items'][0]['name']['value'] = 'Must not leak'
        c['content'] = [section, distractor]
    if 'compositions_by_template' in query['name']:
        set_path(c, 'c/content[openEHR-EHR-ADMIN_ENTRY.care_process_orchestration.v0]/data[at0001]/items[at0008]/items[at0013]/items[at0019]/value/defining_code/code_string', '300000004')
    return (c, expected)
URI = os.getenv('AQL_TEST_MONGO_URI')
QUERIES = json.loads((Path(__file__).parents[1] / 'fixtures/stored-query-acceptance.json').read_text())

@pytest.mark.skipif(not URI, reason='Requires disposable local AQL_TEST_MONGO_URI')
@pytest.mark.parametrize('separator', ['.', ':'])
@pytest.mark.parametrize('query', QUERIES, ids=lambda query: query['name'])
@pytest.mark.asyncio
async def test_example_stored_query_values_order_and_isolation(query, separator):
    client = AsyncIOMotorClient(URI, serverSelectionTimeoutMS=3000)
    c, expected = make_fixture(query)
    db = client['example_query_test_' + uuid4().hex]
    try:
        flattener = CompositionFlattener(None, {'apply_shortcuts': True, 'paths': {'separator': separator}}, '', mappings_content={})
        flattener.shortcut_keys = {'archetype_node_id': 'ani', 'name': 'n', 'value': 'v', 'context': 'cx', 'start_time': 'st'}
        flattener.shortcut_vals = {'DV_TEXT': 'dvt', 'DV_DATE_TIME': 'ddt', 'CLUSTER': 'cl', 'EVALUATION': 'ev'}
        flattener._refresh_codec()
        records = []
        for ehr_id, uid, time in [('ehr-example', 'synthetic::test::1', '2026-12-20T10:00:00Z'), ('ehr-example', 'older::test::1', '2026-12-19T10:00:00Z'), ('ehr-other', 'wrong-ehr::test::1', '2026-12-21T10:00:00Z')]:
            document = copy.deepcopy(c)
            document['uid']['value'] = uid
            document['context']['start_time']['value'] = time
            base, _ = flattener.transform_composition({'_id': uid, 'ehr_id': ehr_id, 'canonicalJSON': document})
            records.append(BSON.encode(base).decode())
        await db.compositions_rps.insert_many(records)
        await db['_codes'].insert_one({'_id': 'ar_code', 'items': {**flattener.path_codec.ar_codes, **flattener.path_codec.at_codes}})
        await db['_shortcuts'].insert_one({'_id': 'shortcuts', 'keys': flattener.shortcut_keys, 'values': flattener.shortcut_vals})

        class Storage:

            def __init__(self):
                self.db = db

            async def find_one(self, n, w):
                return await db[n].find_one(w)

            async def aggregate(self, n, p):
                return await db[n].aggregate(p, maxTimeMS=15000).to_list(1000)
        config = copy.deepcopy(MANIFEST.default_config)
        config.setdefault('paths', {})['separator'] = flattener.path_codec.separator
        ctx = StrategyContext(environment_id=db.name, config=config, adapters={'storage': Storage()}, manifest=MANIFEST, meta={})
        strategy = RPSDualStrategy()
        params = {'ehrId': 'ehr-example', 'ehr_id': 'ehr-example', 'template_id': 'ExampleSynthetic'}

        async def run(p):
            plan = await strategy.compile_query(ctx, 'openehr', {'raw_aql': query['q'], 'params': p})
            assert plan.engine == 'mongo_pipeline', 'Patient queries must not require Atlas Search'
            assert not any('$search' in stage for stage in plan.plan['pipeline'])
            return await strategy.execute_query(ctx, plan)
        result = await run(params)
        from datetime import datetime
        result.result_set['rows'] = [[v.isoformat() + 'Z' if isinstance(v, datetime) and v.tzinfo is None else v for v in row] for row in result.result_set['rows']]
        older = [value.replace('synthetic::test::1', 'older::test::1').replace('2026-12-20T10:00:00Z', '2026-12-19T10:00:00Z') if isinstance(value, str) else value for value in expected]
        expected_rows = [expected] if 'latest_composition' in query['name'] else [expected, older]
        assert result.result_set['rows'] == expected_rows, f"Values differ: {result.result_set['rows']} != {expected_rows}"
        empty = await run({**params, 'ehrId': 'ehr-missing', 'ehr_id': 'ehr-missing'})
        assert empty.rows == [], 'EHR filter leaked other records'
        if '$template_id' in query['q']:
            wrong_template = await run({**params, 'template_id': 'MissingTemplate'})
            assert wrong_template.rows == [], 'Template filter leaked other records'
        assert set(result.result_set) == {'meta', 'q', 'columns', 'rows'}
    finally:
        await client.drop_database(db.name)
        client.close()
