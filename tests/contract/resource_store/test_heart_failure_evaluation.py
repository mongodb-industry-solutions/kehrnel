"""A bounded, portable FHIR cohort; design readiness is distinct from runtime proof."""
import json
from pathlib import Path

import pytest
from datetime import timezone

from kehrnel.engine.core.errors import KehrnelError
from kehrnel.engine.core.types import StrategyContext
from kehrnel.engine.strategies.fhir.resource_store.strategy import MANIFEST
from kehrnel.engine.strategies.fhir.resource_store.scripts import generation, import_resources, bridge
from kehrnel.engine.strategies.fhir.resource_store.scripts.query import compile_fhir_query
from kehrnel.engine.strategies.fhir.resource_store.scripts.index_manifest import build_index_manifest

def _ctx(release="R5"):
    return StrategyContext(environment_id="cohort-evaluation", config={"schema_version": release, "database": "cohort_evaluation"}, bindings={}, manifest=MANIFEST)








@pytest.mark.asyncio
async def test_default_cohort_is_deterministic_and_preserves_negative_controls(monkeypatch):
    # Exercise generation and mandatory schema conformance, without writing a cluster.
    payload = {"cohort": {"blueprint_id": "heart-failure-evaluation"}, "dry_run": True, "include_sample": True, "sample_limit": 100}
    first = await generation.synthetic_generate_batch(_ctx(), payload)
    second = await generation.synthetic_generate_batch(_ctx(), payload)
    docs = first["sample_resources"]
    assert docs == second["sample_resources"]
    assert first["quality_report"]["status"] == "passed"
    conditions = [x for x in docs if x["resourceType"] == "Condition"]
    patients = {"Patient/" + x["id"] for x in docs if x["resourceType"] == "Patient"}
    assert len(conditions) == 20
    assert len(patients) == 10
    assert {x["subject"]["reference"] for x in conditions} <= patients
    matching = [x for x in conditions if x["onsetDateTime"] >= "2025-01-01" and any(c.get("system") == "http://snomed.info/sct" and c.get("code") in {"84114007", "195111005"} for c in x["code"]["coding"])]
    assert len(matching) == 9
    assert len({x["subject"]["reference"] for x in matching}) == 7
    assert sum(x["onsetDateTime"].startswith("2024") for x in conditions) == 2
    assert any(c.get("system") == "https://example.org/synthetic-codes" and c.get("code") == "84114007" for x in conditions for c in x["code"]["coding"])
    # Compile the packaged question and project through the actual FHIR library.
    preset = json.loads((Path(generation.__file__).parents[1] / "specification/heart_failure_evaluation.json").read_text())
    plan = await compile_fhir_query(_ctx(), "fhir", {
        "resource_type": "Condition", "criteria": {**preset["query"]["criteria"], "code": "http://snomed.info/sct|84114007,http://snomed.info/sct|195111005"},
        "_sort": "_id", "_count": 50,
    })
    assert plan.engine == "fhir_mql"
    assert plan.plan["collection"] == "Condition"
    filters = plan.plan["filter"]["$and"]
    date_filter = next(item for item in filters if "_search._dates.onset-date" in item)
    code_filter = next(item for item in filters if "$or" in item)
    cutoff = date_filter["_search._dates.onset-date"]["$elemMatch"]["end"]["$gt"].replace(tzinfo=timezone.utc)
    exact_tokens = {item["_search.code_systemCode"] for item in code_filter["$or"] if "_search.code_systemCode" in item}
    assert exact_tokens == {"http://snomed.info/sct|84114007", "http://snomed.info/sct|195111005"}
    denormalizer = import_resources._build_denormalizer(bridge.resolve_strategy_config(_ctx()))
    projected = [denormalizer.denormalize(item) for item in conditions]
    qualifying = [item for item in projected
        if exact_tokens.intersection(item["_search"]["code_systemCode"])
        and any(interval["end"] > cutoff for interval in item["_search"]["_dates"]["onset-date"])]
    assert len(qualifying) == preset["expectedDefaultResult"]["matchingConditionResources"]
    assert len({item["subject"]["reference"] for item in qualifying}) == preset["expectedDefaultResult"]["distinctPatientReferences"]
    # Exercise the normal persistence boundary; capture rather than contact MongoDB.
    captured = {}
    async def persist(ctx, request, **kwargs):
        captured.update(request=request, provenance=kwargs["provenance"])
        return {"committed": True, "write": {"by_resource_type": {}}}
    monkeypatch.setattr(generation.import_resources, "fhir_import_resources", persist)
    await generation.synthetic_generate_batch(_ctx(), {**payload, "dry_run": False, "store_canonical": True})
    assert captured["request"]["resources"] == docs
    assert captured["request"]["validation_level"] == "base"
    assert captured["request"]["fail_on_error"] is True
    assert captured["provenance"]["cohort_blueprint_id"] == "heart-failure-evaluation"

@pytest.mark.asyncio
async def test_evaluation_cohort_is_not_offered_as_r4_or_r6():
    for release in ["R4", "R6"]:
        with pytest.raises(KehrnelError) as exc:
            await generation.synthetic_generate_batch(_ctx(release), {"cohort": {"blueprint_id": "heart-failure-evaluation"}, "plan_only": True})
        assert exc.value.code == "FHIR_COHORT_RELEASE_UNSUPPORTED"
