from copy import deepcopy
from types import SimpleNamespace

from bson import BSON
import pytest

from kehrnel.engine.core.errors import KehrnelError
from kehrnel.engine.core.types import QueryPlan, StrategyContext
from kehrnel.engine.domains.openehr.aql.aql_to_ast import AQLToASTParser
from kehrnel.engine.domains.openehr.aql.ir import AqlQueryIR
from kehrnel.engine.domains.openehr.query_cache.cache import fingerprint
from kehrnel.engine.strategies.openehr.rps_dual.config import normalize_config
from kehrnel.engine.strategies.openehr.rps_dual.ingest.encoding import PathCodec
from kehrnel.engine.strategies.openehr.rps_dual.ingest.flattener import CompositionFlattener
from kehrnel.engine.strategies.openehr.rps_dual.ingest.unflattener import CompositionUnflattener
from kehrnel.engine.strategies.openehr.rps_dual.query.ast_adapter import adapt_ir_to_ast
from kehrnel.engine.strategies.openehr.rps_dual.query.executor import execute
from kehrnel.engine.strategies.openehr.rps_dual.query.search_coverage import require_search_coverage
from kehrnel.engine.strategies.openehr.rps_dual.query.search_regex import lucene_path_regex
from kehrnel.engine.strategies.openehr.rps_dual.query.transformers.search_pipeline_builder import SearchPipelineBuilder
from kehrnel.engine.strategies.openehr.rps_dual_ibm.ingest.unflattener import IBMCompositionUnflattener
from tests.unit.test_rps_dual_ibm_strategy import _build_ibm_flattener, _minimal_ibm_composition


def test_ancestry_codec_does_not_guess_dot_boundaries():
    codec = PathCodec(separator=":")
    identifier = "openEHR-EHR-OBSERVATION.blood_pressure.v1"
    assert codec.encode_path_from_string(identifier, "profile.codedpath") == identifier
    assert codec.decode_path(identifier, "profile.codedpath") == [identifier]
    with pytest.raises(ValueError, match="delimiter"):
        codec.encode_path_from_chain(["unsafe:token"], "profile.codedpath")


def test_flat_ir_does_not_invent_archetypes_or_aliases():
    ast = adapt_ir_to_ast(AqlQueryIR(select=[{"path":"c/uid/value", "alias":"uid"}]))
    assert ast["contains"] == {"rmType":"COMPOSITION", "alias":"c"}
    with pytest.raises(ValueError, match="explicit CONTAINS"):
        adapt_ir_to_ast(AqlQueryIR(select=[{"path":"invented/value", "alias":"value"}]))


def test_literal_types_survive_parsing():
    where = AQLToASTParser("SELECT c/uid/value FROM EHR e CONTAINS COMPOSITION c WHERE c/name/value MATCHES {'007',7,'true',true,'$field'}").parse()["where"]
    assert list(where["value"].values()) == ["007",7,"true",True,"$field"]


def test_quoted_like_pattern_is_not_a_parameter():
    from kehrnel.engine.domains.openehr.query_cache.parameters import parameter_names
    query = "SELECT c/uid/value FROM EHR e CONTAINS COMPOSITION c WHERE c/name/value LIKE "
    assert parameter_names(AQLToASTParser(query + "'$field*'").parse()) == set()
    assert parameter_names(AQLToASTParser(query + "$pattern").parse()) == {"pattern"}


def test_recursive_archetype_binding_is_rejected():
    from kehrnel.engine.strategies.openehr.rps_dual.query.semantics import validate_semantics
    query = "SELECT a/name/value FROM EHR e CONTAINS COMPOSITION c CONTAINS CLUSTER a[openEHR-EHR-CLUSTER.test.v1] CONTAINS CLUSTER b[openEHR-EHR-CLUSTER.test.v1]"
    with pytest.raises(NotImplementedError, match="depth-aware"):
        validate_semantics(AQLToASTParser(query).parse())


def test_ibm_full_pi_opt_in_roundtrips_repeated_siblings():
    flattener = _build_ibm_flattener({"paths":{"separator":":"}, "fields":{"node":{"p":"p","pi":"pi","data":"data"}}})
    original = _minimal_ibm_composition()
    original["content"].append(deepcopy(original["content"][0]))
    for i, observation in enumerate(original["content"]):
        observation["name"]["value"] = f"Observation {i}"
        observation["data"] = {"_type":"ITEM_TREE", "archetype_node_id":"at0001", "items":[
            {"_type":"ELEMENT", "archetype_node_id":"at0002", "name":{"_type":"DV_TEXT", "value":"Value"}, "value":{"_type":"DV_TEXT", "value":str(i)}}]}
    base, _ = flattener.transform_composition({"_id":"c", "ehr_id":"e", "canonicalJSON":original})
    assert all(isinstance(node["pi"], list) for node in base["cn"])
    restored = IBMCompositionUnflattener(codec=flattener.path_codec, shortcuts=flattener.shortcut_keys,
        value_shortcuts=flattener.shortcut_vals, li_field="pi").unflatten(BSON.encode(base).decode())
    assert [obs["data"]["items"][0]["value"]["value"] for obs in restored["content"]] == ["0","1"]
    assert [obs["name"]["value"] for obs in restored["content"]] == ["Observation 0","Observation 1"]


@pytest.mark.asyncio
@pytest.mark.parametrize("shorten_type", [False, True])
async def test_bson_roundtrip_preserves_original_temporal_text(shorten_type):
    flattener = CompositionFlattener(None, {"apply_shortcuts":shorten_type}, "", mappings_content={})
    flattener.shortcut_vals = {"COMPOSITION": "C", "DV_DATE_TIME":"ddt"} if shorten_type else {}
    original = {"_type":"COMPOSITION", "archetype_node_id":"openEHR-EHR-COMPOSITION.test.v1",
        "name": {"_type": "DV_TEXT", "value": "C"},
        "context":{"start_time":{"_type":"DV_DATE_TIME", "value":"2026-12-17T14:15:16.123456+05:30"}}}
    base, _ = flattener.transform_composition({"_id":"c", "ehr_id":"e", "canonicalJSON":original})
    restored = CompositionUnflattener.from_flattener(flattener).unflatten(BSON.encode(base).decode())
    assert restored["_type"] == "COMPOSITION"
    assert restored["context"]["start_time"]["_type"] == "DV_DATE_TIME"
    assert restored["name"]["value"] == "C"
    assert restored["context"]["start_time"]["value"] == original["context"]["start_time"]["value"]
    assert "_rps_original_value" not in str(restored)


@pytest.mark.asyncio
async def test_search_candidates_bind_path_and_typed_value_to_same_node():
    class Resolver:
        async def translate_aql_path(self, path): return r"^4(?:\.[^.]+)*\.1$", "payload.value"
    builder = SearchPipelineBuilder(
        ehr_alias="e", composition_alias="c", schema_config={},
        format_resolver=Resolver(), context_map={},
        search_field_types={"leaves.payload.value": "number"},
    )
    builder.search_config = {"composition_array":"leaves", "path_field":"ancestry"}
    clause = await builder._handle_direct_condition_search({"path":"o/data[at0004]/value/magnitude","operator":">","value":140})
    embedded = clause["embeddedDocument"]
    assert embedded["path"] == "leaves"
    compound = embedded["operator"]["compound"]
    path, value = compound.get("filter") or compound["must"]
    assert path["regex"]["query"] == r"4(\.[^.]+)*\.1"
    assert path["regex"]["path"] == "leaves.ancestry"
    assert value == {"range":{"path":"leaves.payload.value", "gt":140}}
    assert await builder._handle_direct_condition_search({"path":"o/name/value","operator":"=","value":"007"}) is None
    with pytest.raises(ValueError): lucene_path_regex("unanchored")


@pytest.mark.asyncio
async def test_cached_search_execution_rechecks_revocation():
    cfg = normalize_config({"collections":{"search":{"queryPolicy":"indexed", "coverageGeneration":"g", "atlasIndex":{"name":"test"}}}})
    definition = {"mappings":{"dynamic":False}}
    record = {"_id":"g", "state":"ready", "immutable":True, "complete_inventory":True,
        "config_digest":fingerprint(cfg.model_dump()), "index_digest":fingerprint(definition), "paths":[]}
    class Collection:
        async def find_one(self, query): return record
        def list_search_indexes(self, name): return self
        async def to_list(self, length): return [{"queryable":True,"status":"READY","latestDefinition":definition}]
    class Database:
        def __getitem__(self, name): return Collection()
    db = Database()
    await require_search_coverage(db, cfg, {})
    negative = AQLToASTParser("SELECT c/uid/value FROM EHR e CONTAINS COMPOSITION c WHERE NOT c/context/uncovered>1").parse()
    await require_search_coverage(db, cfg, negative)
    with pytest.raises(KehrnelError):
        await require_search_coverage(db, cfg, {"where":{"path":"c/context/uncovered","operator":">","value":1}})
    record["state"] = "revoked"
    ctx = StrategyContext(environment_id="test", config=cfg.model_dump(), adapters={"storage":SimpleNamespace(db=db)})
    plan = QueryPlan(engine="text_search_dual", plan={"collection":"compositions_search","pipeline":[{"$search":{}}]})
    with pytest.raises(KehrnelError) as error:
        await execute(ctx, plan)
    assert error.value.code == "AQL_SEARCH_COVERAGE_UNVERIFIED"


def test_recommended_indexes_resolve_custom_document_field_names():
    import json
    from pathlib import Path
    from kehrnel.engine.strategies.openehr.rps_dual.strategy import RPSDualStrategy
    strategy = RPSDualStrategy()
    strategy.manifest = strategy.manifest.model_copy(deep=True, update={"pack_spec":
        json.loads((Path(strategy.strategy_base_dir) / "spec.json").read_text())})
    cfg = normalize_config({"fields":{"document":{"comp_id":"compositionKey", "ehr_id":"patient", "time_committed":"committed"}}}).model_dump()
    ctx = StrategyContext(environment_id="indexes", config=cfg, meta={})
    artifacts = strategy._deployment_indexes_from_spec(ctx, {"indexes":[], "search_indexes":[]})
    indexes = {item["id"]: item for item in artifacts["indexes"] if item.get("id")}
    assert indexes["idx_composition_identity"]["keys"] == [("compositionKey",1)]
    assert indexes["idx_patient_timeline"]["keys"] == [("patient",1),("committed",1),("compositionKey",1)]
