"""A bounded, portable FHIR cohort; design readiness is distinct from runtime proof."""
import json
from pathlib import Path

import pytest
from datetime import timezone

from kehrnel.contracts import ArchitectureResolutionRequest
from kehrnel.engine.core.architecture_plan_compiler import load_architecture_resolution_inputs, compile_architecture_resolution
from kehrnel.engine.core.source_profiles import load_source_profile_catalog
from kehrnel.engine.core.errors import KehrnelError
from kehrnel.engine.core.types import StrategyContext
from kehrnel.engine.strategies.fhir.resource_store.strategy import MANIFEST
from kehrnel.engine.strategies.fhir.resource_store.scripts import generation, import_resources, bridge
from kehrnel.engine.strategies.fhir.resource_store.scripts.query import build_search_converter, compile_fhir_query
from kehrnel.engine.strategies.fhir.resource_store.scripts.index_manifest import build_index_manifest


def _ctx(release="R5"):
    return StrategyContext(environment_id="cohort-evaluation", config={"schema_version": release, "database": "cohort_evaluation"}, bindings={}, manifest=MANIFEST)


def _request(release="R5"):
    inputs = load_architecture_resolution_inputs()
    binding = next(x for x in inputs.semantic_execution_bindings if x.semantic_authority_ref.id == "fhir-r5-condition")
    fixture = Path(__file__).parents[2] / "fixtures/architecture/v1/blueprint-greenfield-fhir.json"
    blueprint = json.loads(fixture.read_text())
    blueprint["targetCapabilityProfileRef"] = inputs.target_capability_profiles[0].artifact_ref.to_wire()
    blueprint["semanticAuthorities"][0]["authorityRef"] = binding.semantic_authority_ref.to_wire()
    for item in blueprint["interactions"]:
        item["interface"]["protocolVersion"] = release
    return ArchitectureResolutionRequest(contract="architecture-resolution-request/v1", blueprint=blueprint, targetCapabilityProfile=inputs.target_capability_profiles[0], semanticExecutionBindings=[binding])


def test_r5_condition_binding_resolves_native_scope_and_actual_indexes():
    request = _request()
    result = compile_architecture_resolution(request)
    assert result.resolved_plan.status.value == "ready"
    assert result.resolved_plan.semantic_binding_refs == [request.semantic_execution_bindings[0].artifact_ref]
    manifest = build_index_manifest(build_search_converter(_ctx()).config_loader, resource_types=["Condition"])
    names = {index["name"] for index in manifest["collections"][0]["indexes"]}
    assert {ref for path in request.semantic_execution_bindings[0].path_bindings for ref in path.index_refs} <= names


@pytest.mark.parametrize("release", ["R4", "R6", None])
def test_r5_binding_cannot_prove_another_or_unspecified_release(release):
    result = compile_architecture_resolution(_request(release))
    assert result.resolved_plan.status.value == "blocked"
    assert "FHIR_EXECUTION_BINDING_RELEASE_MISMATCH" in {issue.code for issue in result.resolved_plan.issues}


def test_claiming_reviewed_r5_identity_with_altered_paths_is_blocked():
    wire = _request().to_wire()
    wire["semanticExecutionBindings"][0]["pathBindings"][1]["physicalPath"] = "_search.unreviewed"
    result = compile_architecture_resolution(ArchitectureResolutionRequest.model_validate(wire))
    assert "FHIR_SEMANTIC_BINDING_UNREVIEWED" in {issue.code for issue in result.resolved_plan.issues}


def test_r5_source_fields_are_declared_by_the_source_profile():
    profiles = {x.artifact_ref.id: x for x in load_source_profile_catalog().profiles}
    assert profiles["exchange.fhir-r4-json"].product_name == "FHIR R4 JSON exchange"
    r5 = profiles["exchange.fhir-r5-json"]
    fields = {f.path for s in r5.structures if s.name == "Condition" for f in s.fields}
    assert {"subject.reference", "code.coding[].system", "code.coding[].code", "onsetDateTime", "onsetPeriod.start"} <= fields
    assert r5.mapping_routes[0].strategy_ids == ["fhir.resource_store"]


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
        "resource_type": "Condition", "criteria": preset["query"]["criteria"],
        "_sort": "_id", "_count": 50,
        "terminology_code_filter": {"parameter": "code", "system": "http://snomed.info/sct", "codes": ["84114007", "195111005"]},
    })
    assert plan.engine == "fhir_mql"
    assert plan.plan["collection"] == "Condition"
    date_filter, code_filter = plan.plan["filter"]["$and"]
    cutoff = date_filter["_search._dates.onset-date"]["$elemMatch"]["end"]["$gt"].replace(tzinfo=timezone.utc)
    exact_tokens = set(code_filter["_search.code_systemCode"]["$in"])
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


def test_query_only_r5_architecture_keeps_preparation_and_maintenance():
    wire = _request().to_wire()
    wire["blueprint"]["interactions"] = [item for item in wire["blueprint"]["interactions"] if item["behavior"] == "search"]
    result = compile_architecture_resolution(ArchitectureResolutionRequest.model_validate(wire))
    assert result.resolved_plan.status.value == "ready"
    assert {stage.kind.value for stage in result.preparation_plan.stages} == {"materialize", "index"}
    assert {item.kind.value for item in result.resolved_plan.materializations} == {"projection", "index"}
    assert all(item.maintenance.update_mode == "synchronous" for item in result.resolved_plan.materializations)
    constraints = result.resolved_plan.query_plan_families[0].runtime_constraints
    assert constraints["projectionReadinessRequired"] is True
    assert constraints["runtimeProofRequired"] is True
    assert constraints["indexPreparationOperation"] == "fhir_ensure_indexes"
