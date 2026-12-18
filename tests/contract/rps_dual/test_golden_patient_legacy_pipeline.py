import pytest
from kehrnel.engine.domains.openehr.aql.parse import parse_aql
from kehrnel.engine.core.types import StrategyContext
from kehrnel.engine.strategies.openehr.rps_dual.strategy import RPSDualStrategy, MANIFEST, DEFAULTS_PATH, load_json
from tests.helpers.fixture_storage import FixtureStorage
from pathlib import Path


@pytest.mark.asyncio
async def test_compatibility_patient_pipeline_shape():
    cfg = load_json(DEFAULTS_PATH)
    storage = FixtureStorage(Path("tests/fixtures/rps_dual"))
    strat = RPSDualStrategy(MANIFEST)
    ctx = StrategyContext(environment_id="env", config=cfg, adapters={"storage": storage})
    ir = parse_aql("select Centro as Centro from compositions")
    # Force patient scope with multiple node predicates to require $all grouping
    ir.scope = "patient"
    ir.select = [
        {
            "path": "c/name/value",
            "alias": "Centro",
            "agg": "first",
        }
    ]
    ir.predicates = [
        {"path": "ehr_id", "op": "eq", "value": "p1"},
        {"path": "c/name/value", "op": "eq", "value": "VAL1"},
        {"path": "c/context/start_time/value", "op": "gt", "value": "2020-01-01T00:00:00"},
    ]
    plan = await strat.compile_query(ctx, "openehr", ir.to_dict())
    pipeline = plan.plan.get("pipeline", [])
    assert pipeline, "pipeline expected"
    assert "$match" in pipeline[0], "patient pipeline must start with $match"
    match_stage = pipeline[0]["$match"]
    assert str(match_stage).count("$elemMatch") >= 1
    exact = next(stage["$match"]["$expr"] for stage in pipeline if "$expr" in stage.get("$match", {}))
    assert "data.context.start_time.v" in str(exact)
    assert "2020-01-01T00:00:00" in str(exact)
    assert "$convert" in str(exact), "temporal predicates must run with contextual type handling"
    project = next((stage for stage in pipeline if "$project" in stage), None)
    assert project is not None
    centro_proj = project["$project"]["Centro"]
    if isinstance(centro_proj, dict):
        cond = centro_proj["$let"]["vars"]["node"]["$first"]["$filter"]["cond"]
        assert "$regexMatch" in cond
        assert centro_proj["$let"]["vars"]["node"]["$first"]["$filter"]["limit"] == 1
    else:
        assert isinstance(centro_proj, str)
