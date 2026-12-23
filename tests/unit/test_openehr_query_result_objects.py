from copy import deepcopy

from bson import BSON
import pytest

from kehrnel.engine.core.types import StrategyContext, QueryPlan
from kehrnel.engine.domains.openehr.query_result import result_set, result_columns
from kehrnel.engine.domains.openehr.aql.aql_to_ast import AQLToASTParser
from kehrnel.engine.strategies.openehr.rps_dual.ingest.flattener import CompositionFlattener
from kehrnel.engine.strategies.openehr.rps_dual.query.result_objects import decode_object_rows, MARKER
from kehrnel.engine.strategies.openehr.rps_dual.query.executor import execute
from kehrnel.engine.strategies.openehr.rps_dual.strategy import RPSDualStrategy, MANIFEST
from tests.unit.test_rps_dual_raw_aql_strategy_compile import _build_fake_lab_db, _FakeStorage


def flattened():
    original = {"_type": "COMPOSITION", "archetype_node_id": "openEHR-EHR-COMPOSITION.test.v1",
        "uid": {"_type": "OBJECT_VERSION_ID", "value": "comp::server::1"},
        "name": {"_type": "DV_TEXT", "value": "Test"},
        "context": {"start_time": {"_type": "DV_DATE_TIME", "value": "2026-12-17T14:15:16.123456+05:30"}},
        "content": [{"_type": "OBSERVATION", "archetype_node_id": "openEHR-EHR-OBSERVATION.test.v1",
            "name": {"_type": "DV_TEXT", "value": f"Observation {i}"},
            "data": {"_type": "ITEM_TREE", "archetype_node_id": "at0001", "items": [
                {"_type": "ELEMENT", "archetype_node_id": "at0002", "name": {"_type": "DV_TEXT", "value": "Reading"},
                 "value": {"_type": "DV_QUANTITY", "magnitude": i + 1.5, "units": "mg"}}]}}
            for i in range(2)]}
    flattener = CompositionFlattener(None, {"apply_shortcuts": True}, "", mappings_content={})
    flattener.shortcut_keys = {"archetype_node_id":"ani", "name":"n", "value":"v", "context":"cx", "start_time":"st"}
    flattener.shortcut_vals = {"DV_DATE_TIME":"ddt", "DV_QUANTITY":"dq", "OBSERVATION":"obs"}
    flattener._refresh_codec()
    base, _ = flattener.transform_composition({"_id":"comp", "ehr_id":"ehr", "canonicalJSON":deepcopy(original)})
    base = BSON.encode(base).decode()
    codes = {**flattener.path_codec.ar_codes, **flattener.path_codec.at_codes}
    schema = {"composition_array":flattener.cf_nodes, "path_field":flattener.cf_path,
              "data_field":flattener.cf_data, "path_instance_field":flattener.cf_pi,
              "separator":flattener.path_codec.separator}
    return original, base, flattener, codes, schema


def cell(base, f, node, tail=()):
    return {MARKER:True, "nodes":base[f.cf_nodes], "path":node[f.cf_path],
            "instance":node.get(f.cf_pi), "tail":list(tail)}


def test_full_composition_and_repeated_locatables_roundtrip_through_bson():
    original, base, f, codes, schema = flattened()
    before = deepcopy(base)
    nodes = base[f.cf_nodes]
    root = next(n for n in nodes if len(n[f.cf_path].split(f.path_codec.separator)) == 1)
    observations = [n for n in nodes if n[f.cf_data].get("_type") == "obs"]
    rows = [{"composition": cell(base,f,root), "observation":cell(base,f,n),
             "time":cell(base,f,root,["cx","st"]), "children":cell(base,f,root,["content"]),
             "missing":cell(base,f,root,["nonexistent"]), "number":0, "flag":False} for n in observations]
    decoded = decode_object_rows(rows,schema,f.shortcut_keys,codes,f.shortcut_vals)
    assert len(decoded) == 2
    for index, row in enumerate(decoded):
        assert row["composition"] == original
        assert row["observation"] == original["content"][index]
        assert row["time"] == original["context"]["start_time"]
        assert row["children"] == original["content"]
        assert row["missing"] is None
        assert row["number"] == 0 and row["flag"] is False
    assert base == before
    assert MARKER not in str(decoded) and "_rps_original_value" not in str(decoded)


def test_selected_data_value_is_canonical_and_absent_anchor_is_null():
    original, base, f, codes, schema = flattened()
    element = next(n for n in base[f.cf_nodes] if n[f.cf_data].get("_type") == "ELEMENT")
    missing = {MARKER:True, "path":None}
    result = decode_object_rows([{"value":cell(base,f,element,["v"]), "missing":missing}],schema,f.shortcut_keys,codes,f.shortcut_vals)
    assert result == [{"value":original["content"][0]["data"]["items"][0]["value"], "missing":None}]


def test_invalid_selected_occurrence_fails_instead_of_returning_another_sibling():
    _,base,f,codes,schema = flattened()
    target = next(n for n in base[f.cf_nodes] if n[f.cf_data].get("_type") == "obs")
    selected = cell(base,f,target)
    selected["instance"] = [999] * len(target[f.cf_path].split(f.path_codec.separator))
    with pytest.raises(ValueError, match="Selected RM node"):
        decode_object_rows([{"o":selected}],schema,f.shortcut_keys,codes,f.shortcut_vals)


@pytest.mark.asyncio
@pytest.mark.parametrize("path", ["c", "c/name", "c/uid", "c/context", "c/content", "c/context/start_time"])
async def test_object_projection_compiles_snapshot_and_occurrence(path):
    ctx = StrategyContext(environment_id="objects",config=deepcopy(MANIFEST.default_config),
        adapters={"storage":_FakeStorage(_build_fake_lab_db())},manifest=MANIFEST,meta={})
    plan = await RPSDualStrategy().compile_query(ctx,"openehr",{"raw_aql":f"SELECT {path} AS selected FROM EHR e CONTAINS COMPOSITION c LIMIT 2"})
    projection = next(stage["$project"]["selected"] for stage in plan.plan["pipeline"] if "$project" in stage)
    assert MARKER in str(projection)
    assert "$$rmNode.pi" in str(projection)
    assert plan.plan["result_contract"]["ast"]["select"]["columns"]["0"]["value"]["path"] == path


@pytest.mark.asyncio
async def test_runtime_public_contract_preserves_objects_column_order_and_nulls():
    original,base,f,codes,schema = flattened()
    root = next(n for n in base[f.cf_nodes] if len(n[f.cf_path].split(f.path_codec.separator)) == 1)
    class Storage:
        async def aggregate(self, collection, pipeline): return [{"whole":cell(base,f,root),"count":0}]
    q = "SELECT c AS whole, c/context/location AS missing, 0 AS count FROM EHR e CONTAINS COMPOSITION c"
    ast = AQLToASTParser(q).parse()
    result = await execute(StrategyContext(environment_id="e", config={}, adapters={"storage":Storage()}),
        QueryPlan(engine="mongo_pipeline",plan={"collection":"compositions","pipeline":[],"result_contract":{
            "q":q,"executed_aql":q,"ast":ast,"schema":schema,"shortcuts":f.shortcut_keys,
            "value_shortcuts":f.shortcut_vals,"codes":codes}}))
    public = result.result_set
    assert set(public) == {"meta","q","columns","rows"}
    assert public["rows"] == [[original,None,0]]
    assert [c["path"] for c in public["columns"]] == ["c","c/context/location",None]
    assert public["meta"]["_type"] == "RESULTSET"
    assert "explain" not in public


def test_empty_result_keeps_select_columns():
    q="SELECT c/uid/value AS id, c AS composition FROM EHR e CONTAINS COMPOSITION c"
    result=result_set(q=q,executed_aql=q,columns=result_columns(AQLToASTParser(q).parse()),rows=[])
    assert result["rows"] == []
    assert result["columns"] == [{"name":"id","path":"c/uid/value"},{"name":"composition","path":"c"}]



def test_generated_column_names_reserve_explicit_aliases_and_do_not_mutate_input():
    from kehrnel.engine.domains.openehr.query_result import with_projection_aliases
    ast = AQLToASTParser("SELECT c/name, c/name/value, c/uid/value AS c_name_2, 1, 2 FROM EHR e CONTAINS COMPOSITION c").parse()
    original = deepcopy(ast)
    assert [c["name"] for c in result_columns(ast)] == ["c_name", "c_name_3", "c_name_2", "literal", "literal_2"]
    normalized = with_projection_aliases(ast)
    assert result_columns(normalized) == result_columns(ast)
    assert ast == original


def test_explicit_duplicate_output_names_are_rejected_instead_of_overwriting():
    ast = AQLToASTParser("SELECT c/name AS duplicate, c/uid AS duplicate FROM EHR e CONTAINS COMPOSITION c").parse()
    with pytest.raises(ValueError, match="aliases must be unique"):
        result_columns(ast)
