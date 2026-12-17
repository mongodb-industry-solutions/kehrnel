import pytest
from kehrnel.engine.domains.openehr.aql.parse import parse_aql
from kehrnel.engine.core.types import StrategyContext
from kehrnel.engine.strategies.openehr.rps_dual.strategy import RPSDualStrategy, MANIFEST, DEFAULTS_PATH, load_json
from tests.helpers.fixture_storage import FixtureStorage
from pathlib import Path


@pytest.mark.asyncio
async def test_compatibility_cross_patient_pipeline_shape():
    cfg = load_json(DEFAULTS_PATH)
    storage = FixtureStorage(Path("tests/fixtures/rps_dual"))
    strat = RPSDualStrategy(MANIFEST)
    ctx = StrategyContext(environment_id="env", config=cfg, adapters={"storage": storage})
    ir = parse_aql("select Centro as Centro from compositions where text = 'hello'")
    # ensure predicate present for search and mark cross_patient scope
    ir.scope = "cross_patient"
    ir.select = [
        {
            "path": "c/name/value",
            "alias": "Centro",
            "agg": "first",
        }
    ]
    # add two predicates to force compound filter
    ir.predicates = [
        {"path": "text", "op": "eq", "value": "hello"},
        {"path": "c/context/start_time/value", "op": "gt", "value": "2020-01-01T00:00:00"},
    ]
    plan = await strat.compile_query(ctx, "openehr", ir.to_dict())
    pipeline = plan.plan.get("pipeline", [])
    assert pipeline, "pipeline expected"
    assert "$match" in pipeline[0], "Uncertified cohorts use the exact base store"
    assert not any("$lookup" in stage for stage in pipeline)
    assert any("$expr" in stage.get("$match", {}) for stage in pipeline)
