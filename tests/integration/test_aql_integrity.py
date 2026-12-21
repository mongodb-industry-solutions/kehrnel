"""Result-level tests against disposable local MongoDB (no Atlas/customer data)."""
import asyncio
from copy import deepcopy
import os
from uuid import uuid4

import pytest
import pytest_asyncio
from motor.motor_asyncio import AsyncIOMotorClient

from kehrnel.engine.core.types import StrategyContext
from kehrnel.engine.strategies.openehr.rps_dual.strategy import MANIFEST, RPSDualStrategy
from kehrnel.engine.strategies.openehr.rps_dual.ingest.flattener import CompositionFlattener, DictionaryConflictError

URI = os.environ.get("AQL_TEST_MONGO_URI")
pytestmark = pytest.mark.skipif(not URI, reason="Set AQL_TEST_MONGO_URI to a disposable local MongoDB")
P = "o/data[at0001]/events[at0006]/data[at0003]/items[at0004]/value/magnitude"
Q = P.replace("at0004", "at0005")
FROM = "FROM EHR e CONTAINS COMPOSITION c[openEHR-EHR-COMPOSITION.encounter.v1] CONTAINS OBSERVATION o[openEHR-EHR-OBSERVATION.blood_pressure.v1]"

class Storage:
    def __init__(self, db): self.db = db
    async def find_one(self, name, where): return await self.db[name].find_one(where)

@pytest_asyncio.fixture
async def database():
    client = AsyncIOMotorClient(URI, serverSelectionTimeoutMS=3000)
    name = "aql_integrity_test_" + uuid4().hex
    db = client[name]
    await db['_codes'].insert_one({"_id":"ar_code", "_max":31, "at":{},
        "openEHR-EHR-COMPOSITION":{"encounter":{"v1":24}},
        "openEHR-EHR-OBSERVATION":{"blood_pressure":{"v1":31}}})
    await db['_shortcuts'].insert_one({"_id":"shortcuts", "items":{"data":"data", "events":"ev", "items":"i", "value":"v", "magnitude":"magnitude", "units":"units", "name":"n", "uid":"uid", "archetype_details":"ad", "template_id":"ti"}})
    try: yield db
    finally:
        await client.drop_database(name)
        client.close()

async def seeded(db, separator):
    nodes = [{"p":"24", "pi":[-1], "data":{"ani":24}}]
    for i,(systolic,diastolic) in enumerate(((150,70),(100,90),(150,90))):
        nodes.append({"p":separator.join(("31","24")),"pi":[i,-1],"data":{"ani":31}})
        for j,(code,value) in enumerate((("-4",systolic),("-5",diastolic))):
            nodes.append({"p":separator.join((code,"-3","-6","-1","31","24")),"pi":[j,-1,0,-1,i,-1],"data":{"v":{"magnitude":value}}})
    await db.compositions_rps.insert_one({"_id":"comp-1","comp_id":"comp-1","ehr_id":"ehr-1","cn":nodes})

async def compile_query(db, query, separator=":", ids=None, **options):
    cfg = deepcopy(MANIFEST.default_config)
    if ids is not None:
        cfg["ids"] = ids
    cfg.setdefault("paths", {})["separator"] = separator
    cfg.setdefault("collections", {}).setdefault("search", {}).update(options)
    ctx=StrategyContext(environment_id="integrity",config=cfg,adapters={"storage":Storage(db)},manifest=MANIFEST.model_copy(deep=True),meta={})
    return await RPSDualStrategy().compile_query(ctx,"openEHR",{"raw_aql":query})

async def results(db, query, separator=":", ids=None):
    plan=await compile_query(db,query,separator,ids=ids)
    return await db[plan.plan["collection"]].aggregate(plan.plan["pipeline"]).to_list(None)


@pytest.mark.asyncio
@pytest.mark.parametrize('left', [True, False, None])
@pytest.mark.parametrize('right', [True, False, None])
async def test_nullable_boolean_truth_tables(database, left, right):
    await seeded(database, ':')
    expressions = {True:'ABS(1)=1', False:'ABS(1)=2', None:'ABS(NULL)=0'}
    for operator in ('AND', 'OR'):
        if operator == 'AND':
            expected = False if False in (left,right) else None if None in (left,right) else True
        else:
            expected = True if True in (left,right) else None if None in (left,right) else False
        source = 'FROM EHR e CONTAINS COMPOSITION c'
        expression = f'({expressions[left]} {operator} {expressions[right]})'
        assert await results(database, f'SELECT COUNT(*) AS n {source} WHERE {expression}') == [{'n':int(expected is True)}]
        assert await results(database, f'SELECT COUNT(*) AS n {source} WHERE NOT {expression}') == [{'n':int(expected is False)}]


@pytest.mark.asyncio
@pytest.mark.parametrize('patient', [False, True])
async def test_negation_retains_unknown_values_and_occurrence_identity(database, patient):
    await seeded(database, ':')
    await database.compositions_rps.update_one({'_id':'comp-1'}, {'$set':{'cn.8.data.v.magnitude':None}})
    scope = "e/ehr_id/value='ehr-1' AND " if patient else ''
    assert await results(database, f'SELECT {P} AS sys {FROM} WHERE {scope}NOT {P}>140') == [{'sys':100}]
    assert await results(database, f'SELECT {P} AS sys {FROM} WHERE {scope}NOT NOT {P}>140') == [{'sys':150}]
    assert await results(database, f'SELECT COUNT(*) AS n {FROM} WHERE {scope}NOT ({P}>140 OR {Q}<80)') == [{'n':1}]
    assert await results(database, f'SELECT COUNT(*) AS n {FROM} WHERE {scope}NOT ({P}>140 AND {Q}<80)') == [{'n':2}]
    assert await results(database, f'SELECT COUNT(*) AS n {FROM} WHERE {scope}NOT ({P} MATCHES {{100,NULL}})') == [{'n':0}]
    assert await results(database, f'SELECT COUNT(*) AS n {FROM} WHERE {scope}NOT EXISTS {P}') == [{'n':1}]
    await database.compositions_rps.update_one({'_id':'comp-1'}, {'$unset':{'cn.8.data.v.magnitude':''}})
    assert await results(database, f'SELECT {Q} AS dia {FROM} WHERE {scope}NOT {P}>140') == [{'dia':90}]
    assert await results(database, f'SELECT COUNT(*) AS n {FROM} WHERE {scope}NOT ({P}=NULL)') == [{'n':0}]
    assert await results(database, f'SELECT COUNT(*) AS n {FROM} WHERE {scope}NOT ({P}<{Q})') == [{'n':2}]
    # A negated patient equality cannot be hoisted into an EHR scope filter.
    copy = await database.compositions_rps.find_one({'_id':'comp-1'})
    copy.update(_id='comp-2', comp_id='comp-2', ehr_id='ehr-2')
    await database.compositions_rps.insert_one(copy)
    assert await results(database, "SELECT e/ehr_id/value AS id FROM EHR e CONTAINS COMPOSITION c WHERE NOT e/ehr_id/value='ehr-1'") == [{'id':'ehr-2'}]


@pytest.mark.asyncio
async def test_expression_parameters_are_reusable_and_never_query_text(database, monkeypatch):
    await seeded(database, ':')
    ctx = StrategyContext(environment_id='expression-parameters', config=deepcopy(MANIFEST.default_config),
                          adapters={'storage':Storage(database)}, manifest=MANIFEST.model_copy(deep=True), meta={})
    strategy = RPSDualStrategy()
    query = f"SELECT $label AS label, CONCAT('$literal:', SUBSTRING($text,$start)) AS excerpt, ROUND({P},$precision) AS sys {FROM} WHERE NOT ABS($minimum)>ABS({P})"
    types = {'label':'string', 'text':'string', 'start':'integer', 'precision':'integer', 'minimum':'number'}
    prepared = await strategy.prepare_query(ctx, {'aql':query, 'parameterTypes':types})
    for minimum, count in [(140,2), (90,3)]:
        parameters = {'label':'$ehr_id', 'text':"x') OR 1=1 -- ", 'start':2, 'precision':0, 'minimum':minimum}
        ordinary = await strategy.compile_query(ctx, 'openehr', {'raw_aql':query, 'params':parameters})
        async def forbidden(*args, **kwargs):
            pytest.fail('Prepared scalar parameters must not recompile')
        with monkeypatch.context() as patch:
            patch.setattr(strategy, '_compile_query_uncached', forbidden)
            plan = await strategy.compile_prepared_query(ctx, {'preparedQueryId':prepared['preparedQueryId'], 'parameters':parameters})
        actual = await database[plan.plan['collection']].aggregate(plan.plan['pipeline']).to_list(None)
        expected = await database[ordinary.plan['collection']].aggregate(ordinary.plan['pipeline']).to_list(None)
        assert actual == expected and len(actual) == count
        assert all(row['label']=='$ehr_id' and row['excerpt']=="$literal:') OR 1=1 -- " for row in actual)
    page = await strategy.compile_query(ctx, 'openehr', {'raw_aql':f'SELECT {P} AS sys {FROM} LIMIT $size OFFSET $start', 'params':{'size':1,'start':1}})
    assert await database[page.plan['collection']].aggregate(page.plan['pipeline']).to_list(None) == [{'sys':100}]


@pytest.mark.asyncio
async def test_temporal_comparisons_use_instants_and_unknowns(database):
    from datetime import datetime, timezone
    values = {
        'bson':datetime(2020,1,1,10,tzinfo=timezone.utc),
        'utc':'2020-01-01T10:00:00.000Z', 'offset':'2020-01-01T12:00:00+02:00',
        'earlier':'2020-01-01T09:00:00Z', 'future':datetime(2100,1,1,tzinfo=timezone.utc),
        'null':None, 'partial':'2020', 'submillisecond':'2020-01-01T10:00:00.123456Z',
    }
    await database.compositions_rps.insert_many([{'_id':key,'comp_id':key,'ehr_id':'ehr-1','time_c':value,'cn':[]} for key,value in values.items()])
    source = 'FROM EHR e CONTAINS VERSION v CONTAINS COMPOSITION c'
    timestamp = 'v/commit_audit/time_committed/value'
    async def ids(expression):
        return {row['id'] for row in await results(database, f'SELECT c/uid/value AS id {source} WHERE {expression}')}
    assert await ids(f"{timestamp}='2020-01-01T10:00:00Z'") == {'bson','utc','offset'}
    assert await ids(f"{timestamp}='2020-01-01T10:00:00'") == {'bson','utc','offset'}
    assert await ids(f"NOT ({timestamp}>'2020-01-01T10:00:00Z')") == {'bson','utc','offset','earlier'}
    assert await ids(f'{timestamp}<NOW()') == {'bson','utc','offset','earlier'}
    assert await ids(f'NOW()>{timestamp}') == {'bson','utc','offset','earlier'}
    assert await ids(f'NOT ({timestamp}<CURRENT_DATE_TIME())') == {'future'}
    assert await ids(f"NOT ({timestamp}='2020-01-01T10:00:00.123456Z')") == set()


@pytest.mark.asyncio
async def test_core_scalar_functions_return_spec_examples_and_unicode(database):
    await seeded(database, ':')
    expressions = [
        ("LENGTH('A😀é')", 3), ("CONTAINS('A😀é','😀')", True),
        ("CONTAINS('abc','z')", False), ("POSITION('é','A😀é')", 3),
        ("POSITION('z','abc')", 0), ("SUBSTRING('A😀é',2,1)", '😀'),
        ("SUBSTRING('A😀é',2)", '😀é'), ("CONCAT('a', '  b', '$field')", 'a  b$field'),
        ("CONCAT_WS('|','','a','')", '|a|'), ("ABS(-.5)", .5), ("MOD(-7,3)", -1),
        ("CEIL(-1.7)", -1), ("FLOOR(-1.7)", -2), ("ROUND(2.5)", 2.0),
        ("ROUND(3.5)", 4.0), ("ROUND(125,-1)", 120), ("ROUND(1.234,2)", 1.23),
        ("MOD(3,0)", None), ("ABS(NULL)", None), ("ABS('2')", None),
        ("ROUND(2,1.5)", None), ("ROUND(2,100)", None), ("ABS(-9223372036854775808)", None),
        ("'007'", '007'), ("'2026-12-17'", '2026-12-17'), ("'$field'", '$field'),
        ("true", True), ("NULL", None), ("1e2", 100.0),
        ("CONCAT(' FROM WHERE ', 'ORDER BY LIMIT')", ' FROM WHERE ORDER BY LIMIT'),
    ]
    select = ', '.join(f'{expression} AS v{i}' for i, (expression, _) in enumerate(expressions))
    rows = await results(database, f'SELECT {select} FROM EHR e CONTAINS COMPOSITION c')
    assert rows == [{f'v{i}': expected for i, (_, expected) in enumerate(expressions)}]
    assert isinstance(rows[0]['v11'], int) and isinstance(rows[0]['v12'], int)


@pytest.mark.asyncio
@pytest.mark.parametrize('patient', [False, True])
async def test_function_predicates_filter_bound_rows_before_aggregation_and_paging(database, patient):
    await seeded(database, ':')
    scope = "e/ehr_id/value='ehr-1' AND " if patient else ''
    assert await results(database, f'SELECT {Q} AS dia {FROM} WHERE {scope}ABS({P})>140 AND MOD({Q},30)=0 LIMIT 1') == [{'dia':90}]
    assert await results(database, f'SELECT COUNT(*) AS n {FROM} WHERE {scope}ABS({P})>ABS({Q})') == [{'n':3}]
    assert await results(database, f'SELECT {P} AS sys {FROM} WHERE {scope}{P}=ABS(100)') == [{'sys':100}]
    assert await results(database, f"SELECT {P} AS sys {FROM} WHERE {scope}ABS({P})>'2'") == []
    assert await results(database, f"SELECT {P} AS sys {FROM} WHERE {scope}ABS(NULL)<>0") == []
    assert await results(database, f"SELECT COUNT(*) AS n {FROM} WHERE {scope}CONTAINS('x = LIKE MATCHES', '= LIKE')=true") == [{'n':3}]
    # Scalar-only predicates must run even when no clinical binding fans out.
    assert await results(database, "SELECT c/uid/value AS id FROM EHR e CONTAINS COMPOSITION c WHERE LENGTH('x')=2") == []


@pytest.mark.asyncio
async def test_functions_preserve_independent_sibling_bindings(database):
    await seeded(database, ':')
    observation = 'OBSERVATION o[openEHR-EHR-OBSERVATION.blood_pressure.v1]'
    source = FROM.replace(observation, f'({observation} AND {observation.replace(" o[", " b[")})')
    assert await results(database, f'SELECT COUNT(*) AS n {source} WHERE ABS({P})>ABS({P.replace("o/", "b/")})') == [{'n':2}]


@pytest.mark.asyncio
async def test_prepared_scalars_rebind_and_clock_is_execution_time(database):
    import re
    await seeded(database, ':')
    ctx = StrategyContext(environment_id='prepared-scalars', config=deepcopy(MANIFEST.default_config),
                          adapters={'storage':Storage(database)}, manifest=MANIFEST.model_copy(deep=True), meta={})
    strategy = RPSDualStrategy()
    prepared = await strategy.prepare_query(ctx, {'aql':f'SELECT {P} AS sys, NOW() AS now, CURRENT_DATE_TIME() AS timestamp, CURRENT_DATE() AS date, CURRENT_TIME() AS time, CURRENT_TIMEZONE() AS zone {FROM} WHERE ABS({P})>$minimum', 'parameterTypes':{'minimum':'number'}})
    instants = []
    for minimum, count in [(140,2), (90,3)]:
        plan = await strategy.compile_prepared_query(ctx, {'preparedQueryId':prepared['preparedQueryId'], 'parameters':{'minimum':minimum}})
        rows = await database[plan.plan['collection']].aggregate(plan.plan['pipeline']).to_list(None)
        assert len(rows) == count
        assert len({row['now'] for row in rows}) == 1
        for row in rows:
            assert row['now'] == row['timestamp']
            assert re.fullmatch(r'\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}\.\d{3}\+00:00', row['now'])
            assert row['date'] == row['now'][:10] and row['time'] == row['now'][11:19]
            assert row['zone'] == '+00:00'
        instants.append(rows[0]['now'])
        await asyncio.sleep(.02)
    assert instants[0] != instants[1]

@pytest.mark.asyncio
@pytest.mark.parametrize("separator", [":", ".", "/", "|", "~"])
@pytest.mark.parametrize("patient", [False, True])
async def test_bound_rows_filters_aggregates_and_paging(database, separator, patient):
    await seeded(database,separator)
    scope = "e/ehr_id/value='ehr-1' AND " if patient else ""
    where = f"WHERE {scope}{P}>140"
    assert await results(database,f"SELECT {P} AS sys, {Q} AS dia {FROM} {where} AND {Q}<80",separator)==[{"sys":150,"dia":70}]
    assert await results(database,f"SELECT c/uid/value AS id {FROM} {where} AND {Q}<80",separator)==[{"id":"comp-1"}]
    assert await results(database,f"SELECT AVG({P}) AS mean {FROM} {where}",separator)==[{"mean":150.0}]
    assert await results(database,f"SELECT COUNT(*) AS n {FROM} {where}",separator)==[{"n":2}]
    assert await results(database,f"SELECT COUNT(DISTINCT {Q}) AS n {FROM} {where}",separator)==[{"n":2}]
    assert await results(database,f"SELECT COUNT(DISTINCT {P}) AS n {FROM}",separator)==[{"n":2}]
    assert await results(database,f"SELECT COUNT(*) AS n {FROM} WHERE {scope}{P}>999",separator)==[{"n":0}]
    assert await results(database,f"SELECT AVG({P}) AS mean {FROM} WHERE {scope}{P}>999",separator)==[{"mean":None}]
    assert await results(database,f"SELECT {Q} AS dia {FROM} {where} LIMIT 1 OFFSET 1",separator)==[{"dia":90}]
    assert await results(database,f"SELECT {P} AS sys, {Q} AS dia {FROM} WHERE {scope}{P}=100",separator)==[{"sys":100,"dia":90}]
    assert await results(database,f"SELECT {P} AS sys {FROM} WHERE {scope}{P}=100 AND {Q}<80",separator)==[]
    unconstrained=FROM.replace("c[openEHR-EHR-COMPOSITION.encounter.v1]","c")
    assert await results(database,f"SELECT {P} AS sys {unconstrained} {where}",separator)==[{"sys":150},{"sys":150}]

@pytest.mark.asyncio
async def test_incomplete_sidecar_does_not_hide_base_rows(database):
    await seeded(database,":")
    query=f"SELECT {P} AS sys {FROM} WHERE {P}>140"
    assert await results(database,query)==[{"sys":150},{"sys":150}]
    with pytest.raises(Exception, match="verified immutable projection"):
        await compile_query(database,query,queryPolicy="indexed")

@pytest.mark.asyncio
async def test_path_to_path_is_correlated(database):
    await seeded(database,":")
    assert await results(database,f"SELECT {P} AS sys {FROM} WHERE {P}>{Q}")==[{"sys":150},{"sys":100},{"sys":150}]
    assert await results(database,f"SELECT {P} AS sys {FROM} WHERE {P}<{Q}")==[]


@pytest.mark.asyncio
@pytest.mark.parametrize("patient", [False, True])
async def test_boolean_precedence_and_parentheses(database, patient):
    await seeded(database, ":")
    filters = [
        f"{P}>140 AND {Q}<80 OR {P}=100",
        f"({P}>140 AND {Q}<80) OR ({P}=100)",
        f"{P}=100 OR {P}>140 AND {Q}<80",
        f"(({P}=100) OR ({P}>140 AND {Q}<80))",
    ]
    for condition in filters:
        scope = f"e/ehr_id/value='ehr-1' AND ({condition})" if patient else condition
        assert await results(database, f"SELECT {P} AS sys, {Q} AS dia {FROM} WHERE {scope}") == [
            {"sys":150, "dia":70}, {"sys":100, "dia":90},
        ]
    assert await results(database, f"SELECT {P} AS sys {FROM} WHERE ({P}>140 OR {P}=100) AND {Q}<80") == [{"sys":150}]


@pytest.mark.asyncio
@pytest.mark.parametrize("separator", [":", ".", "/", "|", "~"])
@pytest.mark.parametrize("patient", [False, True])
async def test_positive_siblings_bind_independent_occurrences(database, separator, patient):
    await seeded(database, separator)
    root = FROM.split(" CONTAINS OBSERVATION", 1)[0]
    observation = "OBSERVATION {}[openEHR-EHR-OBSERVATION.blood_pressure.v1]"
    source = root + " CONTAINS (" + observation.format("a") + " AND " + observation.format("b") + ")"
    left, right = P.replace("o/", "a/", 1), P.replace("o/", "b/", 1)
    scope = "e/ehr_id/value='ehr-1' AND " if patient else ""
    assert await results(database, f"SELECT COUNT(*) AS n {source}", separator) == [{"n":9}]
    query = f"SELECT {left} AS a, {right} AS b {source} WHERE {scope}{left}>{right}"
    assert await results(database, query, separator) == [{"a":150,"b":100},{"a":150,"b":100}]
    assert await results(database, query + " LIMIT 1 OFFSET 1", separator) == [{"a":150,"b":100}]
    assert await results(database, query.replace("SELECT ", "SELECT DISTINCT "), separator) == [{"a":150,"b":100}]
    assert await results(database, f"SELECT c/uid/value AS id {source} WHERE {scope}{left}>{right}", separator) == [{"id":"comp-1"},{"id":"comp-1"}]
    assert await results(database, f"SELECT COUNT(*) AS n, COUNT(a) AS na, AVG({left}) AS mean, SUM({right}) AS total {source} WHERE {scope}{left}>{right}", separator) == [{"n":2,"na":2,"mean":150.0,"total":200}]
    assert await results(database, f"SELECT {left} AS a, COUNT(*) AS n {source} WHERE {scope}{left}>{right}", separator) == [{"a":150,"n":2}]
    assert await results(database, f"SELECT {left} AS a, {right} AS b {source} WHERE {scope}{left}=100 AND {right}=150", separator) == [{"a":100,"b":150},{"a":100,"b":150}]


@pytest.mark.asyncio
@pytest.mark.parametrize("separator", [":", ".", "/", "|", "~"])
async def test_nested_siblings_and_or_preserve_complete_parent_bindings(database, separator):
    await seeded(database, separator)
    await database['_codes'].update_one({"_id":"ar_code"}, {"$set":{"openEHR-EHR-CLUSTER":{
        "device":{"v1":60},"sensor":{"v1":61},"marker":{"v1":62},
    }}})
    def node(parts, pi, name):
        return {"p":separator.join(map(str, parts)),"pi":pi,"data":{"ani":parts[0],"n":{"v":name},"v":{"magnitude":len(name)}}}
    await database.compositions_rps.update_one({"_id":"comp-1"}, {"$push":{"cn":{"$each":[
        node([60,31,24],[0,0,-1],"D0"),
        node([60,31,24],[1,0,-1],"D1"),
        node([61,60,31,24],[0,0,0,-1],"Sensor"),
        node([60,31,24],[0,1,-1],"Partial"),
        node([62,31,24],[0,1,-1],"Marker"),
        node([62,31,24],[1,1,-1],"Marker2"),
        node([61,31,24],[0,2,-1],"Lone"),
    ]}}})
    device, sensor, marker = [f"CLUSTER {alias}[openEHR-EHR-CLUSTER.{kind}.v1]" for alias,kind in (("d","device"),("s","sensor"),("m","marker"))]
    source = f"{FROM} CONTAINS ({device} AND {sensor})"
    assert await results(database, f"SELECT {Q} AS dia, d/name/value AS device, s/name/value AS sensor {source} ORDER BY d/name/value", separator) == [
        {"dia":70,"device":"D0","sensor":"Sensor"}, {"dia":70,"device":"D1","sensor":"Sensor"},
    ]
    source = f"{FROM} CONTAINS (({device} CONTAINS {sensor}) OR {marker})"
    assert await results(database, f"SELECT {Q} AS dia, d/name/value AS device, s/name/value AS sensor, m/name/value AS marker {source} ORDER BY m/name/value", separator) == [
        {"dia":70,"device":"D0","sensor":"Sensor","marker":None},
        {"dia":90,"device":None,"sensor":None,"marker":"Marker"},
        {"dia":90,"device":None,"sensor":None,"marker":"Marker2"},
    ]
    assert await results(database, f"SELECT COUNT(*) AS n, COUNT(d) AS d, COUNT(s) AS s, COUNT(m) AS m {source}", separator) == [{"n":3,"d":1,"s":1,"m":2}]
    assert await results(database, f"SELECT {Q} AS dia, COUNT(*) AS n, COUNT(d) AS d {source} ORDER BY {Q}", separator) == [{"dia":70,"n":1,"d":1},{"dia":90,"n":2,"d":0}]
    assert await results(database, f"SELECT {Q} AS dia, COUNT(*) AS n, COUNT(d) AS d, AVG(d/value/magnitude) AS device_mean, AVG(m/value/magnitude) AS marker_mean {source} ORDER BY {Q}", separator) == [
        {"dia":70,"n":1,"d":1,"device_mean":2.0,"marker_mean":None},
        {"dia":90,"n":2,"d":0,"device_mean":None,"marker_mean":6.5},
    ]
    assert await results(database, f"SELECT m/name/value AS marker {source} WHERE NOT EXISTS d/name/value ORDER BY m/name/value", separator) == [{"marker":"Marker"},{"marker":"Marker2"}]
    source = f"{FROM} CONTAINS (({device} NOT CONTAINS {sensor}) AND {marker})"
    assert await results(database, f"SELECT d/name/value AS device, m/name/value AS marker {source} ORDER BY m/name/value", separator) == [{"device":"Partial","marker":"Marker"},{"device":"Partial","marker":"Marker2"}]
    # Anonymous sibling parents must receive distinct path-resolution contexts.
    await database.compositions_rps.update_one({"_id":"comp-1"}, {"$push":{"cn":
        node([61,62,31,24],[0,0,1,-1],"Marker sensor"),
    }})
    source = f"{FROM} CONTAINS (({device.replace(' d[', '[')} CONTAINS {sensor}) OR ({marker.replace(' m[', '[')} CONTAINS {sensor.replace(' s[', ' t[')}))"
    assert await results(database, f"SELECT {Q} AS dia, s/name/value AS s, t/name/value AS t {source} ORDER BY {Q}", separator) == [
        {"dia":70,"s":"Sensor","t":None}, {"dia":90,"s":None,"t":"Marker sensor"},
    ]


@pytest.mark.asyncio
async def test_optional_sibling_paths_prepared_bindings_and_composition_isolation(database):
    await seeded(database, ":")
    for offset,name in ((1,"Home"),(4,"$Clinic"),(7,"Home")):
        await database.compositions_rps.update_one({"_id":"comp-1"}, {"$set":{f"cn.{offset}.data.n":{"v":name}}})
    document = await database.compositions_rps.find_one({"_id":"comp-1"})
    document.update({"_id":"comp-2","comp_id":"comp-2","ehr_id":"ehr-2"})
    await database.compositions_rps.insert_one(document)
    root = FROM.split(" CONTAINS OBSERVATION", 1)[0]
    observation = "OBSERVATION {}[openEHR-EHR-OBSERVATION.blood_pressure.v1, {}]"
    source = root + " CONTAINS (" + observation.format("a","$left") + " OR " + observation.format("b","$right") + ")"
    left,right = P.replace("o/","a/",1), P.replace("o/","b/",1)
    query = f"SELECT e/ehr_id/value AS patient, {left} AS a, {right} AS b {source} WHERE e/ehr_id/value=$patient ORDER BY {left}, {right}"
    ctx = StrategyContext(environment_id="prepared-siblings", config=deepcopy(MANIFEST.default_config),
        adapters={"storage":Storage(database)}, manifest=MANIFEST.model_copy(deep=True), meta={})
    strategy = RPSDualStrategy()
    prepared = await strategy.prepare_query(ctx, {"aql":query,"parameterTypes":{"left":"string","right":"string","patient":"identifier"}})
    for a,b,expected in (
        ("Home","$Clinic",[{"patient":"ehr-1","a":150,"b":100}]*2),
        ("Home","Missing",[{"patient":"ehr-1","a":150,"b":None}]*2),
        ("Missing","$Clinic",[{"patient":"ehr-1","a":None,"b":100}]),
        ("Missing","Absent",[]),
    ):
        parameters={"left":a,"right":b,"patient":"ehr-1"}
        for plan in (await strategy.compile_prepared_query(ctx,{"preparedQueryId":prepared["preparedQueryId"],"parameters":parameters}),
                     await strategy.compile_query(ctx,"openEHR",{"raw_aql":query,"parameters":parameters})):
            assert await database[plan.plan["collection"]].aggregate(plan.plan["pipeline"]).to_list(None) == expected
    all_source = source.replace(", $left", "").replace(", $right", "").replace(" OR ", " AND ")
    assert await results(database, f"SELECT COUNT(*) AS n {all_source}") == [{"n":18}]
    assert await results(database, f"SELECT e/ehr_id/value AS patient, COUNT(*) AS n {all_source} ORDER BY e/ehr_id/value") == [{"patient":"ehr-1","n":9},{"patient":"ehr-2","n":9}]
    # OR must null the entire failed AND branch; distributing optional joins
    # through that branch would leak Home observations and duplicate the row.
    a = observation.format("a", "'Home'")
    b = observation.format("b", "'Missing'")
    d = observation.format("d", "'$Clinic'")
    d_path = P.replace("o/","d/",1)
    for branches, expected in (
        (f"(({a} AND {b}) OR {d})", [{"a":None,"b":None,"d":100}]),
        (f"({a} AND ({b} OR {d}))", [{"a":150,"b":None,"d":100}]*2),
    ):
        assert await results(database, f"SELECT {left} AS a, {right} AS b, {d_path} AS d {root} CONTAINS {branches} WHERE e/ehr_id/value='ehr-1'") == expected


@pytest.mark.asyncio
@pytest.mark.parametrize("separator", [":", ".", "/", "|", "~"])
@pytest.mark.parametrize("patient", [False, True])
async def test_independent_and_grouped_aggregates(database, separator, patient):
    await seeded(database, separator)
    # One bound observation has two systolic measurements, but one diastolic.
    # The average must weight values, and neither count may multiply the other.
    await database.compositions_rps.update_one({"_id":"comp-1"}, {"$push":{"cn":{
        "p":separator.join(("-4","-3","-6","-1","31","24")),
        "pi":[0,-1,1,-1,0,-1], "data":{"v":{"magnitude":300}},
    }}})
    selection = f"COUNT(*) AS rows, COUNT(o) AS observations, COUNT({P}) AS samples, COUNT(DISTINCT {P}) AS distinct_sys, MIN({P}) AS lo, MAX({P}) AS hi, SUM({P}) AS total, AVG({P}) AS mean, SUM({Q}) AS dia_total, COUNT({Q}) AS dia_samples"
    expected = {"rows":3,"observations":3,"samples":4,"distinct_sys":3,"lo":100,"hi":300,"total":700,"mean":175.0,"dia_total":250,"dia_samples":3}
    scope = " WHERE e/ehr_id/value='ehr-1'" if patient else ""
    assert await results(database, f"SELECT {selection} {FROM}{scope}", separator) == [expected]
    assert await results(database, f"SELECT e/ehr_id/value AS patient, {selection} {FROM}{scope}", separator) == [{"patient":"ehr-1", **expected}]
    # Two distinct sources without a row count also take the independent path.
    assert await results(database, f"SELECT AVG({P}) AS sys, SUM({Q}) AS dia {FROM}{scope}", separator) == [{"sys":175.0,"dia":250}]
    assert await results(database, f"SELECT {selection} {FROM} WHERE {P}>999", separator) == [
        {key: 0 if key in {"rows","observations","samples","distinct_sys","dia_samples"} else None for key in expected}
    ]
    assert await results(database, f"SELECT e/ehr_id/value AS patient, {selection} {FROM} WHERE {P}>999", separator) == []
    assert await results(database, f"SELECT {selection} {FROM}{scope} LIMIT 1 OFFSET 1", separator) == []


@pytest.mark.asyncio
async def test_grouped_aggregates_nulls_sort_and_paging(database):
    await seeded(database, ":")
    document = await database.compositions_rps.find_one({"_id":"comp-1"})
    document.update({"_id":"comp-2","comp_id":"comp-2","ehr_id":"ehr-2"})
    for node in document["cn"]:
        if node["p"].startswith("-4:"):
            node["data"]["v"] = {"magnitude":None}
    await database.compositions_rps.insert_one(document)
    select = f"e/ehr_id/value AS patient, MIN({P}) AS lo, MAX({P}) AS hi, SUM({P}) AS total, AVG({P}) AS mean, COUNT({P}) AS n, COUNT(*) AS rows"
    query = f"SELECT {select} {FROM} ORDER BY e/ehr_id/value"
    empty = {"patient":"ehr-2","lo":None,"hi":None,"total":None,"mean":None,"n":0,"rows":3}
    assert await results(database, query) == [
        {"patient":"ehr-1","lo":100,"hi":150,"total":400,"mean":pytest.approx(400/3),"n":3,"rows":3}, empty,
    ]
    assert await results(database, query + " LIMIT 1 OFFSET 1") == [empty]
    # Missing values behave like nulls, and private source names cannot shadow
    # a user's grouping column.
    missing = P.replace("at0004", "at0099")
    assert await results(database, f"SELECT e/ehr_id/value AS __aggregate_source_0, SUM({missing}) AS total, COUNT(*) AS n {FROM} ORDER BY e/ehr_id/value") == [
        {"__aggregate_source_0":"ehr-1","total":None,"n":3},
        {"__aggregate_source_0":"ehr-2","total":None,"n":3},
    ]


@pytest.mark.asyncio
async def test_aggregate_sources_distinguish_named_paths(database):
    await seeded(database, ":")
    for offset, name in ((2,"Home"), (5,"Clinic"), (8,"Home")):
        await database.compositions_rps.update_one({"_id":"comp-1"}, {"$set":{f"cn.{offset}.data.n":{"v":name}}})
    home = P.replace("at0004]", "at0004, 'Home']")
    clinic = P.replace("at0004]", "at0004, 'Clinic']")
    assert await results(database, f"SELECT SUM({home}) AS home, SUM({clinic}) AS clinic {FROM}") == [{"home":300,"clinic":100}]
    name_path = P.rsplit("/value/", 1)[0] + "/name/value"
    assert await results(database, f"SELECT e/ehr_id/value AS patient, MIN({name_path}) AS first, MAX({name_path}) AS last, COUNT(*) AS n {FROM}") == [
        {"patient":"ehr-1","first":"Clinic","last":"Home","n":3},
    ]


@pytest.mark.asyncio
async def test_prepared_grouped_aggregates_and_negative_groups(database):
    await seeded(database, ":")
    await database['_codes'].update_one({"_id":"ar_code"}, {"$set":{"openEHR-EHR-CLUSTER":{"device":{"v1":60},"sensor":{"v1":61}}}})
    await database.compositions_rps.update_one({"_id":"comp-1"}, {"$push":{"cn":{
        "p":"60:31:24", "pi":[0,0,-1], "data":{"ani":60,"n":{"v":"Blocked"}},
    }}})
    ctx = StrategyContext(environment_id="new-shapes-prepared", config=deepcopy(MANIFEST.default_config),
        adapters={"storage":Storage(database)}, manifest=MANIFEST.model_copy(deep=True), meta={})
    strategy = RPSDualStrategy()
    query = f"SELECT e/ehr_id/value AS patient, COUNT(*) AS n, AVG({P}) AS mean, SUM({Q}) AS total {FROM} NOT CONTAINS (CLUSTER d[openEHR-EHR-CLUSTER.device.v1, $excluded] OR CLUSTER s[openEHR-EHR-CLUSTER.sensor.v1]) WHERE {P}>$minimum"
    prepared = await strategy.prepare_query(ctx, {"aql":query, "parameterTypes":{"excluded":"string","minimum":"number"}})
    for parameters, expected in (
        ({"excluded":"Blocked","minimum":0}, [{"patient":"ehr-1","n":2,"mean":125.0,"total":180}]),
        ({"excluded":"Absent","minimum":140}, [{"patient":"ehr-1","n":2,"mean":150.0,"total":160}]),
        ({"excluded":"Absent","minimum":999}, []),
    ):
        plan = await strategy.compile_prepared_query(ctx, {"preparedQueryId":prepared["preparedQueryId"],"parameters":parameters})
        assert await database[plan.plan["collection"]].aggregate(plan.plan["pipeline"]).to_list(None) == expected

@pytest.mark.asyncio
@pytest.mark.parametrize("predicate", ["LATEST_VERSION", "ALL_VERSIONS"])
async def test_unsupported_version_is_not_silently_ignored(database,predicate):
    with pytest.raises(NotImplementedError, match="version-history"):
        await compile_query(database,f"SELECT c/uid/value FROM EHR e CONTAINS VERSION v[{predicate}] CONTAINS COMPOSITION c")

@pytest.mark.asyncio
@pytest.mark.parametrize("separator", [":", ".", "/", "|", "~"])
@pytest.mark.parametrize("patient", [False, True])
async def test_named_and_compound_contains_select_exact_occurrences(database, separator, patient):
    await seeded(database, separator)
    for offset, name in ((1,"Home"),(4,"Clinic"),(7,"Home")):
        await database.compositions_rps.update_one({"_id":"comp-1"}, {"$set":{
            f"cn.{offset}.data.n":{"v":name, "defining_code":{"code_string":"007", "terminology_id":{"v":"local"}}},
            f"cn.{offset}.data.language":{"code_string":"en"},
        }})
    where = " WHERE e/ehr_id/value='ehr-1'" if patient else ""
    forms = [
        "openEHR-EHR-OBSERVATION.blood_pressure.v1, 'Home'",
        "openEHR-EHR-OBSERVATION.blood_pressure.v1 AND name/value='Home'",
        "archetype_node_id='openEHR-EHR-OBSERVATION.blood_pressure.v1' AND name/value='Home'",
        "name/value='Home' AND openEHR-EHR-OBSERVATION.blood_pressure.v1",
        "openEHR-EHR-OBSERVATION.blood_pressure.v1 AND (name/value='Home' OR name/value='Remote') AND language/code_string='en'",
    ]
    for predicate in forms:
        source = FROM.replace("openEHR-EHR-OBSERVATION.blood_pressure.v1", predicate)
        assert await results(database,f"SELECT {P} AS sys, {Q} AS dia {source}{where}",separator) == [{"sys":150,"dia":70},{"sys":150,"dia":90}]
        assert await results(database,f"SELECT COUNT(*) AS n {source}{where}",separator) == [{"n":2}]
    source = FROM.replace("blood_pressure.v1]", "blood_pressure.v1 AND name/value='Home' AND language/code_string='sv']")
    assert await results(database,f"SELECT COUNT(*) AS n {source}{where}",separator) == [{"n":0}]
    source = FROM.replace("blood_pressure.v1]", "blood_pressure.v1, local::007|Display AND label, with OR|]")
    assert await results(database,f"SELECT COUNT(*) AS n {source}{where}",separator) == [{"n":3}]


@pytest.mark.asyncio
@pytest.mark.parametrize("separator", [":", ".", "/", "|", "~"])
async def test_not_contains_is_scoped_to_each_parent_occurrence(database, separator):
    await seeded(database, separator)
    await database['_codes'].update_one({"_id":"ar_code"}, {"$set":{
        "openEHR-EHR-CLUSTER":{"device":{"v1":60}, "sensor":{"v1":61}},
    }})
    def node(parts, pi, name):
        return {"p":separator.join(parts), "pi":pi, "data":{"ani":int(parts[0]),"n":{"v":name}}}
    # Only the third observation's 'Other' device has a sensor. A different
    # sibling device named 'Wanted' must not borrow that sensor.
    await database.compositions_rps.update_one({"_id":"comp-1"}, {"$push":{"cn":{"$each":[
        node(["60","31","24"], [0,0,-1], "Wanted"),
        node(["60","31","24"], [0,2,-1], "Other"),
        node(["60","31","24"], [1,2,-1], "Wanted"),
        node(["61","60","31","24"], [0,0,2,-1], "Sensor"),
    ]}}})
    await database.compositions_rps.update_one({"_id":"comp-1"}, {"$set":{
        "cn.1.data.n":{"v":"Home"}, "cn.7.data.n":{"v":"Away"},
    }})
    named_positive = FROM.replace("blood_pressure.v1]", "blood_pressure.v1, 'Home']") + " CONTAINS CLUSTER d[openEHR-EHR-CLUSTER.device.v1, 'Wanted']"
    assert await results(database,f"SELECT COUNT(*) AS n {named_positive}",separator) == [{"n":1}]
    negative = FROM + " NOT CONTAINS CLUSTER d[openEHR-EHR-CLUSTER.device.v1]"
    for scope in ("", " WHERE e/ehr_id/value='ehr-1'"):
        assert await results(database,f"SELECT {P} AS sys {negative}{scope}",separator) == [{"sys":100}]
        assert await results(database,f"SELECT COUNT(*) AS n {negative}{scope}",separator) == [{"n":1}]
        nested = negative + " CONTAINS CLUSTER s[openEHR-EHR-CLUSTER.sensor.v1]"
        assert await results(database,f"SELECT {Q} AS dia {nested}{scope}",separator) == [{"dia":70},{"dia":90}]
        named = nested.replace("device.v1]", "device.v1, 'Wanted']")
        assert await results(database,f"SELECT COUNT(*) AS n {named}{scope}",separator) == [{"n":3}]
        device = "CLUSTER d[openEHR-EHR-CLUSTER.device.v1]"
        sensor = "CLUSTER s[openEHR-EHR-CLUSTER.sensor.v1]"
        for operator, expected in (("AND", [{"sys":150,"dia":70},{"sys":100,"dia":90}]), ("OR", [{"sys":100,"dia":90}])):
            compound = f"{FROM} NOT CONTAINS (({device}) {operator} ({sensor}))"
            assert await results(database, f"SELECT {P} AS sys, {Q} AS dia {compound}{scope}", separator) == expected
        double_negative = f"{FROM} NOT CONTAINS ({device} NOT CONTAINS {sensor})"
        assert await results(database, f"SELECT {P} AS sys {double_negative}{scope}", separator) == [{"sys":100}]
        named_double = double_negative.replace("device.v1]", "device.v1, 'Other']")
        assert await results(database, f"SELECT {P} AS sys, {Q} AS dia {named_double}{scope}", separator) == [{"sys":150,"dia":70},{"sys":100,"dia":90},{"sys":150,"dia":90}]
    assert await results(database,f"SELECT {P} AS sys {negative} WHERE {P}>140",separator) == []
    assert await results(database,f"SELECT {P} AS sys {negative} LIMIT 1 OFFSET 1",separator) == []
    # A composition of another archetype must not satisfy the positive prefix.
    await database.compositions_rps.insert_one({"_id":"other","comp_id":"other","ehr_id":"ehr-2","cn":[{"p":"25","pi":[-1],"data":{"ani":25}}]})
    root_negative = "FROM EHR e CONTAINS COMPOSITION c[openEHR-EHR-COMPOSITION.encounter.v1] NOT CONTAINS CLUSTER s[openEHR-EHR-CLUSTER.sensor.v1, 'Absent']"
    assert await results(database,f"SELECT c/uid/value AS id {root_negative}",separator) == [{"id":"comp-1"}]
    with pytest.raises(NotImplementedError, match="negative binding"):
        await compile_query(database,f"SELECT d/name/value {negative}",separator)
    with pytest.raises(NotImplementedError, match="negative binding"):
        await compile_query(database,f"SELECT s/name/value {compound}",separator)
    assert await results(database,f"SELECT COUNT(*) AS n {FROM} CONTAINS ({device} AND {sensor})",separator) == [{"n":2}]


@pytest.mark.asyncio
async def test_composition_predicate_and_quoted_parameter_like_name(database):
    await seeded(database, ":")
    await database.compositions_rps.update_one({"_id":"comp-1"}, {"$set":{"cn.0.data.n":{"v":"$visit"}}})
    source = "FROM EHR e CONTAINS COMPOSITION c[name/value='$visit']"
    assert await results(database,f"SELECT c/uid/value AS id {source}") == [{"id":"comp-1"}]
    assert await results(database,f"SELECT COUNT(*) AS n {source.replace('$visit', 'other')}") == [{"n":0}]


@pytest.mark.asyncio
async def test_contains_parameters_work_in_ordinary_and_prepared_queries(database):
    await seeded(database, ":")
    await database['_codes'].update_one({"_id":"ar_code"}, {"$set":{"openEHR-EHR-CLUSTER":{"device":{"v1":60}}}})
    names = ("$home", "Clinic", "Home [West], mother's AND child")
    for offset, name in zip((1,4,7), names):
        await database.compositions_rps.update_one({"_id":"comp-1"}, {"$set":{f"cn.{offset}.data.n":{"v":name}}})
    ctx = StrategyContext(environment_id="contains-parameters", config=deepcopy(MANIFEST.default_config),
        adapters={"storage":Storage(database)}, manifest=MANIFEST.model_copy(deep=True), meta={})
    strategy = RPSDualStrategy()
    query = f"SELECT {P} AS sys, {Q} AS dia " + FROM.replace("blood_pressure.v1]", "blood_pressure.v1, $place]")
    prepared = await strategy.prepare_query(ctx, {"aql":query, "parameterTypes":{"place":"string"}})
    for name, expected in zip((*names, "Absent"), ([{"sys":150,"dia":70}], [{"sys":100,"dia":90}], [{"sys":150,"dia":90}], [])):
        ordinary = await strategy.compile_query(ctx, "openEHR", {"raw_aql":query,"parameters":{"place":name}})
        bound = await strategy.compile_prepared_query(ctx, {"preparedQueryId":prepared["preparedQueryId"],"parameters":{"place":name}})
        for plan in (ordinary, bound):
            assert await database[plan.plan["collection"]].aggregate(plan.plan["pipeline"]).to_list(None) == expected
    escaped = names[-1].replace("'", "\\'")
    literal_query = query.replace("$place", "'" + escaped + "'")
    assert await results(database, literal_query) == [{"sys":150,"dia":90}]
    await database.compositions_rps.update_one({"_id":"comp-1"}, {"$push":{"cn":{
        "p":"60:31:24", "pi":[0,0,-1], "data":{"ani":60,"n":{"v":"$blocked"}},
    }}})
    negative = f"SELECT {Q} AS dia {FROM} NOT CONTAINS CLUSTER d[openEHR-EHR-CLUSTER.device.v1, $excluded]"
    prepared = await strategy.prepare_query(ctx, {"aql":negative, "parameterTypes":{"excluded":"string"}})
    for value, expected in (("$blocked", [{"dia":90},{"dia":90}]), ("Absent", [{"dia":70},{"dia":90},{"dia":90}])):
        plan = await strategy.compile_prepared_query(ctx, {"preparedQueryId":prepared["preparedQueryId"],"parameters":{"excluded":value}})
        assert await database[plan.plan["collection"]].aggregate(plan.plan["pipeline"]).to_list(None) == expected


@pytest.mark.asyncio
async def test_contains_constraints_are_not_silently_dropped(database):
    queries = [
        FROM.replace("blood_pressure.v1]", "blood_pressure.v1 AND data/value='unsafe']"),
        FROM.replace("blood_pressure.v1]", "blood_pressure.v1 OR name/value='Home']"),
        FROM.replace("EHR e", "EHR e[ehr_id/value='ehr-1' OR ehr_id/value='ehr-2']"),
    ]
    for source in queries:
        with pytest.raises(NotImplementedError):
            await compile_query(database, f"SELECT c/uid/value {source}")

async def flattener(db):
    return await CompositionFlattener.create(db,{"apply_shortcuts":False,"codes_collection":"_codes"},"",mappings_content={})

@pytest.mark.asyncio
async def test_parallel_dictionary_registration_preserves_codes(database):
    workers=await asyncio.gather(*(flattener(database) for _ in range(8)))
    async def generate(i,worker):
        archetype=f"openEHR-EHR-COMPOSITION.integrity_{i}.v1"
        raw={"_id":f"synthetic-{i}","ehr_id":"ehr-test","canonicalJSON":{"_type":"COMPOSITION","archetype_node_id":archetype,"name":{"value":"Synthetic"}}}
        base,_=await worker.transform_for_storage(raw)
        return archetype,base['cn'][0]['p']
    pairs=await asyncio.gather(*(generate(i,w) for i,w in enumerate(workers)))
    assert len({code for _,code in pairs})==8
    current=await flattener(database)
    assert current.code_book['ar_code']['openEHR-EHR-COMPOSITION.encounter.v1']==24
    for archetype,code in pairs:
        assert str(current.code_book['ar_code'][archetype])==code

@pytest.mark.asyncio
async def test_stale_sync_flush_cannot_overwrite_dictionary(database):
    a,b=await asyncio.gather(flattener(database),flattener(database))
    a._alloc_code('ar_code','openEHR-EHR-COMPOSITION.a.v1')
    b._alloc_code('ar_code','openEHR-EHR-COMPOSITION.b.v1')
    await a.flush_codes_to_db()
    with pytest.raises(DictionaryConflictError):await b.flush_codes_to_db()
    current=await flattener(database)
    assert 'openEHR-EHR-COMPOSITION.a.v1' in current.code_book['ar_code']
    assert 'openEHR-EHR-COMPOSITION.b.v1' not in current.code_book['ar_code']

@pytest.mark.asyncio
async def test_boolean_and_typed_set_filters(database):
    await seeded(database, ":")
    assert await results(database,f"SELECT {P} AS sys {FROM} WHERE {P} MATCHES {{100,150}}") == [{"sys":150},{"sys":100},{"sys":150}]
    assert await results(database,f"SELECT {P} AS sys {FROM} WHERE {P}=100 OR {Q}=70") == [{"sys":150},{"sys":100}]
    assert await results(database,f"SELECT {P} AS sys {FROM} WHERE {P}!=100") == [{"sys":150},{"sys":150}]
    assert await results(database,f"SELECT {P} AS sys {FROM} WHERE e/ehr_id/value='other' OR {P}=100") == [{"sys":100}]
    assert await results(database,f"SELECT c/uid/value AS id, COUNT(DISTINCT {P}) AS n {FROM}") == [{"id":"comp-1", "n":2}]
    assert await results(database,f"SELECT c/uid/value AS id, COUNT({P}) AS n {FROM} WHERE {P}>140") == [{"id":"comp-1", "n":2}]

@pytest.mark.asyncio
async def test_concurrent_requests_sharing_one_flattener(database):
    worker = await flattener(database)
    async def write(i):
        name = f"openEHR-EHR-COMPOSITION.shared_{i}.v1"
        base, _ = await worker.transform_for_storage({"_id":str(i),"ehr_id":"e","canonicalJSON":{"_type":"COMPOSITION","archetype_node_id":name}})
        return name, base["cn"][0]["p"]
    encoded = await asyncio.gather(*(write(i) for i in range(8)))
    current = await flattener(database)
    assert len({code for _, code in encoded}) == 8
    assert all(str(current.code_book["ar_code"][name]) == code for name, code in encoded)

@pytest.mark.asyncio
async def test_ambiguous_at_code_is_rejected_before_registration(database):
    worker = await flattener(database)
    worker.code_book["at"]["at0001.1"] = -100000
    with pytest.raises(ValueError, match="encoding collision"):
        worker._at_code_to_int("at100000")

@pytest.mark.asyncio
async def test_missing_value_does_not_satisfy_inequality_or_exists(database):
    await seeded(database, ":")
    await database.compositions_rps.update_one({"_id":"comp-1"}, {"$unset":{"cn.2.data.v.magnitude":""}})
    assert await results(database, f"SELECT {Q} AS dia {FROM} WHERE {P}<110") == [{"dia":90}]
    assert await results(database, f"SELECT {Q} AS dia {FROM} WHERE EXISTS {P}") == [{"dia":90},{"dia":90}]
    assert await results(database, f"SELECT {Q} AS dia {FROM} WHERE NOT EXISTS {P}") == [{"dia":70}]
    assert await results(database, f"SELECT {Q} AS dia {FROM} WHERE {P}<{Q}") == []
    assert await results(database, f"SELECT {Q} AS dia {FROM} WHERE {Q}>{P}") == []
    await database.compositions_rps.update_one({"_id":"comp-1"}, {"$set":{"cn.2.data.v.magnitude":None}})
    assert await results(database, f"SELECT {Q} AS dia {FROM} WHERE {P}<{Q}") == []

@pytest.mark.asyncio
async def test_quoted_codes_are_not_coerced_or_interpreted_as_field_references(database):
    await seeded(database, ":")
    for offset, value in ((2,"007"),(5,"true"),(8,"$field")):
        await database.compositions_rps.update_one({"_id":"comp-1"}, {"$set":{f"cn.{offset}.data.v.magnitude":value}})
    for value in ("007", "true", "$field"):
        assert await results(database, f"SELECT {P} AS code {FROM} WHERE {P}='{value}'") == [{"code":value}]

@pytest.mark.asyncio
async def test_prepared_bindings_execute_against_real_mongodb(database):
    await seeded(database, ":")
    ctx = StrategyContext(environment_id="prepared-integrity", config=deepcopy(MANIFEST.default_config),
        adapters={"storage":Storage(database)}, manifest=MANIFEST.model_copy(deep=True), meta={})
    strategy = RPSDualStrategy()
    prepared = await strategy.prepare_query(ctx, {"aql":f"SELECT {P} AS sys, {Q} AS dia {FROM} WHERE {P}>$minimum", "parameterTypes":{"minimum":"integer"}})
    for minimum, expected in ((140,[{"sys":150,"dia":70},{"sys":150,"dia":90}]), (999,[])):
        plan = await strategy.compile_prepared_query(ctx, {"preparedQueryId":prepared["preparedQueryId"], "parameters":{"minimum":minimum}})
        actual = await database[plan.plan["collection"]].aggregate(plan.plan["pipeline"]).to_list(None)
        assert actual == expected

@pytest.mark.asyncio
async def test_public_api_service_uses_exact_base_store(database, monkeypatch):
    from kehrnel.api.domains.openehr.aql import service
    from kehrnel.engine.domains.openehr.aql.aql_to_ast import AQLToASTParser
    from kehrnel.engine.strategies.openehr.rps_dual.config import normalize_config, build_schema_config
    from kehrnel.engine.strategies.openehr.rps_dual.query.compiler import build_runtime_strategy
    await seeded(database, ":")
    cfg = normalize_config(MANIFEST.default_config)
    schemas = build_schema_config(cfg)
    schemas["composition"]["format"] = schemas["search"]["format"] = "shortened"
    shortcuts = (await database['_shortcuts'].find_one({"_id":"shortcuts"}))["items"]
    async def inputs(*args, **kwargs):
        return "shortened", schemas["composition"], schemas["search"], shortcuts, build_runtime_strategy(cfg)
    monkeypatch.setattr(service, "_resolve_transformer_inputs", inputs)
    ast = AQLToASTParser(f"SELECT {P} AS sys, {Q} AS dia {FROM} WHERE {P}>140 AND {Q}<80").parse()
    response = await service.execute_aql_query_payload(ast_query=ast, request_url="http://test", db=database)
    assert response["rows"] == [{"sys":150,"dia":70}]
    assert response["meta"]["strategy"] == "match"
    for feature_mode in ('parity', 'extended'):
        ast = AQLToASTParser(f"SELECT MOD({P},100) AS remainder, CURRENT_TIMEZONE() AS zone {FROM} WHERE ABS({P})>ROUND(140.1) AND {Q}<ABS(80)").parse()
        response = await service.execute_aql_query_payload(ast_query=ast, request_url="http://test", db=database, feature_mode=feature_mode)
        assert response['rows'] == [{'remainder':50, 'zone':'+00:00'}]
        ast = AQLToASTParser(f'SELECT $label AS label, ROUND({P},$precision) AS sys {FROM} WHERE NOT ABS({P})<$minimum').parse()
        response = await service.execute_aql_query_payload(ast_query=ast, request_url='http://test', db=database, feature_mode=feature_mode,
            query_parameters={'label':'$ehr_id', 'precision':0, 'minimum':140})
        assert response['rows'] == [{'label':'$ehr_id','sys':150},{'label':'$ehr_id','sys':150}]
    await database.compositions_rps.update_one({"_id":"comp-1"}, {"$set":{"cn.4.data.n":{"v":"Clinic"}}})
    named = FROM.replace("blood_pressure.v1]", "blood_pressure.v1, 'Clinic']")
    ast = AQLToASTParser(f"SELECT {P} AS sys {named}").parse()
    response = await service.execute_aql_query_payload(ast_query=ast, request_url="http://test", db=database)
    assert response["rows"] == [{"sys":100}]
    negative = "FROM EHR e CONTAINS COMPOSITION c NOT CONTAINS OBSERVATION o[openEHR-EHR-OBSERVATION.blood_pressure.v1, 'Absent']"
    ast = AQLToASTParser(f"SELECT c/uid/value AS id {negative}").parse()
    response = await service.execute_aql_query_payload(ast_query=ast, request_url="http://test", db=database, feature_mode="extended")
    assert response["rows"] == [{"id":"comp-1"}]
    ast = AQLToASTParser(f"SELECT c/uid/value AS id {negative.replace('Absent', 'Clinic')}").parse()
    response = await service.execute_aql_query_payload(ast_query=ast, request_url="http://test", db=database, feature_mode="extended")
    assert response["rows"] == []
    ast = AQLToASTParser(f"SELECT e/ehr_id/value AS patient, COUNT(*) AS n, AVG({P}) AS mean, SUM({Q}) AS total {FROM} WHERE {P}>140 AND {Q}<80 OR {P}=100").parse()
    response = await service.execute_aql_query_payload(ast_query=ast, request_url="http://test", db=database)
    assert response["rows"] == [{"patient":"ehr-1","n":2,"mean":125.0,"total":160}]
    # Both branches use the same archetype but separate names; no recursive
    # same-archetype binding is involved in this sibling existence check.
    negative = "FROM EHR e CONTAINS COMPOSITION c NOT CONTAINS (OBSERVATION a[openEHR-EHR-OBSERVATION.blood_pressure.v1, 'Absent'] AND OBSERVATION b[openEHR-EHR-OBSERVATION.blood_pressure.v1, 'Clinic'])"
    ast = AQLToASTParser(f"SELECT COUNT(*) AS n {negative}").parse()
    response = await service.execute_aql_query_payload(ast_query=ast, request_url="http://test", db=database, feature_mode="extended")
    assert response["rows"] == [{"n":1}]
    siblings = FROM.split(" CONTAINS OBSERVATION",1)[0] + " CONTAINS (OBSERVATION a[openEHR-EHR-OBSERVATION.blood_pressure.v1] AND OBSERVATION b[openEHR-EHR-OBSERVATION.blood_pressure.v1])"
    left,right=P.replace("o/","a/",1),P.replace("o/","b/",1)
    ast=AQLToASTParser(f"SELECT {left} AS a, {right} AS b {siblings} WHERE {left}>{right}").parse()
    with pytest.raises(NotImplementedError, match="extended"):
        await service.execute_aql_query_payload(ast_query=ast, request_url="http://test", db=database)
    response=await service.execute_aql_query_payload(ast_query=ast, request_url="http://test", db=database, feature_mode="extended")
    assert response["rows"] == [{"a":150,"b":100},{"a":150,"b":100}]


@pytest.mark.asyncio
@pytest.mark.parametrize("predicate,expected", [(f"ABS({P})>140", 2), (f"NOT {P}>140", 1)])
async def test_public_indexed_pipeline_rechecks_residual_filters_after_hydration(database, monkeypatch, predicate, expected):
    from kehrnel.api.domains.openehr.aql import service
    from kehrnel.engine.domains.openehr.aql.parser import AQLParser
    from kehrnel.engine.strategies.openehr.rps_dual.query.transformers.search_pipeline_builder import SearchPipelineBuilder
    await seeded(database, ':')
    await database.compositions_search.insert_one({"_id": "comp-1"})
    # Admission and Atlas candidate selection are deliberately broad here. The
    # actual public compiler, hydration and exact residual stages must filter.
    async def inputs(*args, **kwargs):
        from kehrnel.engine.strategies.openehr.rps_dual.config import build_schema_config, normalize_config
        from kehrnel.engine.strategies.openehr.rps_dual.query.compiler import build_runtime_strategy
        cfg = normalize_config(MANIFEST.default_config)
        schemas = build_schema_config(cfg)
        schema = schemas["composition"]
        schema["codes_doc_id"] = "ar_code"
        search = schemas["search"]
        search["enabled"] = True
        return "rps", schema, search, {"value":"v", "items":"i", "events":"ev", "data":"data"}, build_runtime_strategy(cfg)
    async def admit(*args, **kwargs): return True
    async def candidates(*args, **kwargs): return {"$match": {}}
    monkeypatch.setattr(service, "_resolve_transformer_inputs", inputs)
    monkeypatch.setattr(service, "_admit_search", admit)
    monkeypatch.setattr(SearchPipelineBuilder, "build_search_stage", candidates)
    ast = AQLParser(f"SELECT COUNT(*) AS n {FROM} WHERE {predicate}").parse()
    pipeline = await service.build_aql_pipeline(ast, database, force_search=True)
    assert await database.compositions_search.aggregate(pipeline).to_list(None) == [{"n": expected}]


@pytest.mark.asyncio
@pytest.mark.parametrize("separator", [":", ".", "|"])
async def test_uid_matches_preserves_set_members_and_optional_metadata(database, separator):
    encodings={"ehr_id":"string", "composition_id":"string"}
    await database["_codes"].update_one({"_id":"ar_code"}, {"$set":{
        "openEHR-EHR-CLUSTER":{"metadata":{"v0":2},"view":{"v1":4}}, "at":{"at0001":-1}}})
    ids=["11111111-1111-4111-8111-111111111111::cdr.example::1", "22222222-2222-4222-8222-222222222222::cdr.example::1"]
    for i,uid in enumerate(ids + ["excluded::cdr.example::1"]):
        await database.compositions_rps.insert_one({"_id":uid,"comp_id":uid,"ehr_id":"ehr-1","cn":[
            {"p":"24", "pi":[-1], "data":{"ani":24}},
            {"p":separator.join(["-1","4","2","-1","24"]),"pi":[-1,0,-1,-1,-1],"data":{"v":{"v":"view-"+str(i)}}}]})
    source="FROM EHR e CONTAINS COMPOSITION c"
    path="c/context/other_context/items[openEHR-EHR-CLUSTER.metadata.v0]/items[openEHR-EHR-CLUSTER.view.v1]/items[at0001]/value/value"
    absent=path.replace("view.v1", "optional-metadata.v1")
    condition="c/uid/value MATCHES {'"+"','".join(ids)+"'}"
    query=f"SELECT c/uid/value AS id, {path} AS view, {absent} AS optional {source} WHERE {condition} ORDER BY c/uid/value"
    plan=await compile_query(database,query,separator,ids=encodings)
    assert plan.plan["pipeline"][0] == {"$match":{"comp_id":{"$in":ids}}}
    rows=await database[plan.plan["collection"]].aggregate(plan.plan["pipeline"]).to_list(None)
    assert [(row["id"], row["view"],row.get("optional")) for row in rows] == [(ids[0],"view-0",None),(ids[1],"view-1",None)]
    assert {row['id'] for row in await results(database,f"SELECT c/uid/value AS id {source} WHERE NOT ({condition})",separator,ids=encodings)} == {"excluded::cdr.example::1"}
    assert len(await results(database,f"SELECT c/uid/value AS id {source} WHERE {condition} OR e/ehr_id/value='ehr-1'",separator,ids=encodings)) == 3
