"""Aggregation + reconstruction contract against disposable local MongoDB."""
from copy import deepcopy
import os
from uuid import uuid4

import pytest
import pytest_asyncio
from motor.motor_asyncio import AsyncIOMotorClient
from kehrnel.engine.core.types import StrategyContext
from kehrnel.engine.strategies.openehr.rps_dual.strategy import RPSDualStrategy, MANIFEST
from kehrnel.engine.strategies.openehr.rps_dual.config import normalize_config
from kehrnel.engine.strategies.openehr.rps_dual.query.compiler import build_runtime_strategy
from kehrnel.api.domains.openehr.aql.service import execute_aql_query_payload
from kehrnel.engine.domains.openehr.aql.aql_to_ast import AQLToASTParser
from tests.unit.test_openehr_query_result_objects import flattened

URI = os.getenv("AQL_TEST_MONGO_URI")
pytestmark = pytest.mark.skipif(not URI, reason="Requires disposable local AQL_TEST_MONGO_URI")


@pytest_asyncio.fixture
async def fixture():
    client = AsyncIOMotorClient(URI, serverSelectionTimeoutMS=3000)
    db = client["aql_rm_objects_" + uuid4().hex]
    original,base,f,codes,schema = flattened()
    await db["_codes"].insert_one({"_id":"ar_code","items":codes})
    await db["_shortcuts"].insert_one({"_id":"shortcuts","keys":f.shortcut_keys,"values":f.shortcut_vals})
    await db.compositions_rps.insert_one(base)
    class Storage:
        def __init__(self): self.db = db
        async def find_one(self, name, where): return await db[name].find_one(where)
        async def aggregate(self, name, pipeline): return await db[name].aggregate(pipeline).to_list(None)
    cfg = deepcopy(MANIFEST.default_config)
    cfg.setdefault("paths",{})["separator"] = f.path_codec.separator
    ctx = StrategyContext(environment_id=db.name,config=cfg,adapters={"storage":Storage()},manifest=MANIFEST,meta={})
    try:
        yield original,db,ctx
    finally:
        await client.drop_database(db.name)
        client.close()


@pytest.mark.asyncio
async def test_compiled_aggregation_reconstructs_full_composition_and_embedded_objects(fixture):
    original,db,ctx = fixture
    strategy = RPSDualStrategy()
    q = "SELECT c AS whole, c/name AS title, c/uid AS uid, c/context/start_time AS time, c/content AS content, c/context/location AS missing FROM EHR e CONTAINS COMPOSITION c WHERE e/ehr_id/value='ehr'"
    plan = await strategy.compile_query(ctx,"openehr",{"raw_aql":q})
    result = await strategy.execute_query(ctx,plan)
    assert result.result_set["rows"] == [[original,original["name"],original["uid"],original["context"]["start_time"],original["content"],None]]
    assert all(not key.startswith("__kehrnel") for key in result.rows[0])
    # The standard REST AQL service must use the same reconstruction.
    schema = plan.explain["schema"]
    schema["composition"]["value_shortcuts"] = plan.plan["result_contract"]["value_shortcuts"]
    payload = await execute_aql_query_payload(ast_query=AQLToASTParser(q).parse(),request_url="http://test/query/aql",db=db,
        _resolved_inputs=("shortened",schema["composition"],schema["search"],plan.plan["result_contract"]["shortcuts"],build_runtime_strategy(normalize_config(ctx.config))))
    assert payload["rows"] == result.rows


@pytest.mark.asyncio
async def test_repeated_locatables_and_typed_element_values_follow_bound_occurrence(fixture):
    original,db,ctx = fixture
    strategy = RPSDualStrategy()
    q = "SELECT o AS observation, o/data[at0001]/items[at0002]/value AS quantity FROM EHR e CONTAINS COMPOSITION c[openEHR-EHR-COMPOSITION.test.v1] CONTAINS OBSERVATION o[openEHR-EHR-OBSERVATION.test.v1]"
    plan = await strategy.compile_query(ctx,"openehr",{"raw_aql":q})
    result = await strategy.execute_query(ctx,plan)
    assert result.result_set["rows"] == [[o,o["data"]["items"][0]["value"]] for o in original["content"]]


@pytest.mark.asyncio
async def test_source_helper_never_overwrites_a_selected_alias(fixture):
    original,db,ctx = fixture
    strategy = RPSDualStrategy()
    q = "SELECT c AS __kehrnel_rm_source, c/name/value AS label FROM EHR e CONTAINS COMPOSITION c"
    result = await strategy.execute_query(ctx,await strategy.compile_query(ctx,"openehr",{"raw_aql":q}))
    assert result.result_set["rows"] == [[original,"Test"]]
    assert set(result.rows[0]) == {"__kehrnel_rm_source","label"}


@pytest.mark.asyncio
async def test_search_hydration_reconstructs_canonical_objects(fixture, monkeypatch):
    from kehrnel.api.domains.openehr.aql import service
    from kehrnel.engine.strategies.openehr.rps_dual.query.transformers.search_pipeline_builder import SearchPipelineBuilder
    original,db,ctx = fixture
    stored = await db.compositions_rps.find_one({})
    await db.compositions_search.insert_one({"_id":stored["comp_id"], "sn":stored["cn"]})
    async def admit(*args, **kwargs): return True
    async def candidates(*args, **kwargs): return {"$match":{}}
    monkeypatch.setattr(service,"_admit_search",admit)
    monkeypatch.setattr(SearchPipelineBuilder,"build_search_stage",candidates)
    q = "SELECT c AS composition, c/name AS title FROM EHR e CONTAINS COMPOSITION c"
    plan = await RPSDualStrategy().compile_query(ctx,"openehr",{"raw_aql":q})
    schema = plan.explain["schema"]
    schema["composition"]["value_shortcuts"] = plan.plan["result_contract"]["value_shortcuts"]
    payload = await execute_aql_query_payload(ast_query=AQLToASTParser(q).parse(),request_url="http://test/query/aql",db=db,force_search=True,
        _resolved_inputs=("shortened",schema["composition"],schema["search"],plan.plan["result_contract"]["shortcuts"],build_runtime_strategy(normalize_config(ctx.config))))
    assert payload["rows"] == [{"composition":original,"title":original["name"]}]


@pytest.mark.asyncio
@pytest.mark.parametrize("query", [
    "SELECT DISTINCT c FROM EHR e CONTAINS COMPOSITION c",
    "SELECT c FROM EHR e CONTAINS COMPOSITION c ORDER BY c",
])
async def test_object_operations_without_canonical_comparison_fail_explicitly(fixture,query):
    _,_,ctx = fixture
    with pytest.raises(NotImplementedError, match="RM object"):
        await RPSDualStrategy().compile_query(ctx,"openehr",{"raw_aql":query})



@pytest.mark.asyncio
async def test_unaliased_object_and_scalar_cells_survive_public_unnamed_ehr_query(fixture):
    original, db, ctx = fixture
    strategy = RPSDualStrategy()
    q = "SELECT c/name, c/name/value, c/context/start_time/value FROM EHR[ehr_id/value='ehr'] CONTAINS COMPOSITION c"
    ast = AQLToASTParser(q).parse()
    before = deepcopy(ast)
    plan = await strategy.compile_query(ctx, "openehr", {"raw_aql": q})
    result = await strategy.execute_query(ctx, plan)
    assert [c["name"] for c in result.result_set["columns"]] == ["c_name", "c_name_2", "c_context"]
    assert result.result_set["rows"] == [[original["name"], "Test", original["context"]["start_time"]["value"]]]
    schema = plan.explain["schema"]
    schema["composition"]["value_shortcuts"] = plan.plan["result_contract"]["value_shortcuts"]
    payload = await execute_aql_query_payload(ast_query=ast, request_url="http://test/query/aql", db=db,
        _resolved_inputs=("shortened", schema["composition"], schema["search"], plan.plan["result_contract"]["shortcuts"], build_runtime_strategy(normalize_config(ctx.config))))
    assert payload["rows"] == result.rows
    assert ast == before


@pytest.mark.asyncio
async def test_search_hydration_keeps_unaliased_distinct_and_unselected_sort_paths(fixture, monkeypatch):
    from kehrnel.api.domains.openehr.aql import service
    from kehrnel.engine.strategies.openehr.rps_dual.query.transformers.search_pipeline_builder import SearchPipelineBuilder
    original, db, ctx = fixture
    stored = await db.compositions_rps.find_one({})
    # Keep the fixture's indexed identity consistent with its canonical UID.
    stored["comp_id"] = original["uid"]["value"]
    await db.compositions_rps.update_one({}, {"$set": {"comp_id": stored["comp_id"]}})
    await db.compositions_search.insert_one({"_id": stored["comp_id"]})
    async def admit(*args, **kwargs): return True
    async def candidates(*args, **kwargs): return {"$match": {}}
    monkeypatch.setattr(service, "_admit_search", admit)
    monkeypatch.setattr(SearchPipelineBuilder, "build_search_stage", candidates)
    for q, expected in [
        ("SELECT DISTINCT c/uid/value FROM EHR e CONTAINS COMPOSITION c", [{"c_uid": original["uid"]["value"]}]),
        ("SELECT o/name/value AS label FROM EHR e CONTAINS COMPOSITION c CONTAINS OBSERVATION o[openEHR-EHR-OBSERVATION.test.v1] ORDER BY o/data[at0001]/items[at0002]/value/magnitude DESC LIMIT 1", [{"label": "Observation 1"}]),
    ]:
        plan = await RPSDualStrategy().compile_query(ctx, "openehr", {"raw_aql": q})
        schema = plan.explain["schema"]
        schema["composition"]["value_shortcuts"] = plan.plan["result_contract"]["value_shortcuts"]
        payload = await execute_aql_query_payload(ast_query=AQLToASTParser(q).parse(), request_url="http://test/query/aql", db=db, force_search=True,
            _resolved_inputs=("shortened", schema["composition"], schema["search"], plan.plan["result_contract"]["shortcuts"], build_runtime_strategy(normalize_config(ctx.config))))
        assert payload["rows"] == expected
