import pytest
from kehrnel.engine.core.errors import KehrnelError
from kehrnel.engine.domains.openehr.aql.ir import AqlQueryIR
from kehrnel.engine.strategies.openehr.rps_dual.strategy import RPSDualStrategy
from ._query_fixture import CENTRE, FROM, PREDICATE, compile_query, context, find_parts


@pytest.mark.asyncio
async def test_cross_patient_embedded_document_pipeline():
    plan = await compile_query(f"SELECT e/ehr_id/value AS ehr_id {FROM} WHERE {PREDICATE}", indexed=True)
    search = plan.plan["pipeline"][0]["$search"]
    assert search["index"] == "search_nodes_index"
    clauses = list(find_parts(search, "embeddedDocument"))
    assert len(clauses) == 2
    assert all(clause["path"] == "sn" for clause in clauses)
    assert {"path": "sn.data.v.df.cs", "value": "VAL1"} in list(find_parts(search, "equals"))
    assert plan.explain["builder"]["chosen"] == "search_pipeline_builder"
    assert plan.explain["builder"]["coverage_generation"] == "contract-snapshot"


@pytest.mark.asyncio
async def test_lookup_is_automatically_added_for_full_composition_projection():
    plan = await compile_query(f"SELECT {CENTRE} AS Centro {FROM} WHERE {PREDICATE}", indexed=True)
    pipeline = plan.plan["pipeline"]
    assert "$search" in pipeline[0]
    lookup = next(stage["$lookup"] for stage in pipeline if "$lookup" in stage)
    assert lookup["from"] == "compositions_rps"
    assert lookup["foreignField"] == "comp_id"
    assert any("$match" in stage for stage in pipeline[pipeline.index({"$lookup": lookup}) + 1:])


@pytest.mark.asyncio
async def test_non_pushdown_function_is_evaluated_after_hydration():
    plan = await compile_query(f"SELECT e/ehr_id/value AS ehr_id {FROM} WHERE {CENTRE} = 'VAL1' AND LENGTH(e/ehr_id/value) > 1", indexed=True)
    pipeline = plan.plan["pipeline"]
    assert "$search" in pipeline[0]
    lookup_index = next(i for i, stage in enumerate(pipeline) if "$lookup" in stage)
    assert not list(find_parts(pipeline[0], "$strLenCP"))
    assert any(list(find_parts(stage, "$strLenCP")) for stage in pipeline[lookup_index + 1:] if "$match" in stage)


@pytest.mark.asyncio
async def test_indexed_query_rejects_uncovered_clinical_predicates():
    with pytest.raises(KehrnelError) as caught:
        await compile_query(f"SELECT e/ehr_id/value AS ehr_id {FROM} WHERE {PREDICATE}", indexed=True, covered=[])
    assert caught.value.code == "AQL_SEARCH_COVERAGE_UNVERIFIED"


@pytest.mark.asyncio
async def test_flat_ir_does_not_invent_clinical_alias_bindings():
    ir = AqlQueryIR(scope="cross_patient", predicates=[{"path": CENTRE, "op": "eq", "value": "VAL1"}], select=[{"path": "ehr_id", "alias": "ehr_id"}])
    with pytest.raises(ValueError, match="explicit CONTAINS"):
        await RPSDualStrategy().compile_query(context(), "openehr", ir.to_dict())
