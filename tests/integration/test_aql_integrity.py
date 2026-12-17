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

async def compile_query(db, query, separator=":", **options):
    cfg = deepcopy(MANIFEST.default_config)
    cfg.setdefault("paths", {})["separator"] = separator
    cfg.setdefault("collections", {}).setdefault("search", {}).update(options)
    ctx=StrategyContext(environment_id="integrity",config=cfg,adapters={"storage":Storage(db)},manifest=MANIFEST.model_copy(deep=True),meta={})
    return await RPSDualStrategy().compile_query(ctx,"openEHR",{"raw_aql":query})

async def results(db, query, separator=":"):
    plan=await compile_query(db,query,separator)
    return await db[plan.plan["collection"]].aggregate(plan.plan["pipeline"]).to_list(None)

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
@pytest.mark.parametrize("predicate", ["LATEST_VERSION", "ALL_VERSIONS"])
async def test_unsupported_version_is_not_silently_ignored(database,predicate):
    with pytest.raises(NotImplementedError, match="version-history"):
        await compile_query(database,f"SELECT c/uid/value FROM EHR e CONTAINS VERSION v[{predicate}] CONTAINS COMPOSITION c")

@pytest.mark.asyncio
async def test_named_contains_is_not_silently_ignored(database):
    named = FROM.replace("blood_pressure.v1]", "blood_pressure.v1, 'Home']")
    with pytest.raises(NotImplementedError, match="Named or compound"):
        await compile_query(database,f"SELECT c/uid/value {named}")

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
