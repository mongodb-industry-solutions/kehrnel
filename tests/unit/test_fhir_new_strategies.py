"""fhir.analytics_views view engine and fhir.patient_record strategy wiring."""
import json

import pytest

from kehrnel.engine.core.errors import KehrnelError
from kehrnel.engine.strategies.fhir.analytics_views import views as engine
from kehrnel.engine.strategies.fhir.analytics_views.strategy import BUNDLED_VIEWS, FHIRAnalyticsViewsStrategy
from kehrnel.engine.strategies.fhir.patient_record.strategy import FHIRPatientRecordStrategy, _affected_patients

VIEWS = {view["name"]: view for view in BUNDLED_VIEWS}


def test_bundled_views_are_valid():
    for view in BUNDLED_VIEWS:
        engine.validate_view(view)
    assert set(VIEWS) == {"patient_demographics", "observation_values", "observation_components", "condition_problems", "encounters", "medication_requests"}


def test_rows_flatten_r4_and_r5_shapes():
    r4 = {"resourceType": "Encounter", "id": "e4", "class": {"code": "AMB"}, "period": {"start": "2024-01-01"}, "subject": {"reference": "Patient/p1"}}
    r5 = {"resourceType": "Encounter", "id": "e5", "class": [{"coding": [{"code": "IMP"}]}], "actualPeriod": {"start": "2025-01-01"}, "subject": {"reference": "Patient/p1"}}
    row4, row5 = engine.rows_for(VIEWS["encounters"], r4)[0], engine.rows_for(VIEWS["encounters"], r5)[0]
    assert (row4["class"], row4["start"], row4["patient"]) == ("AMB", "2024-01-01", "p1")
    assert (row5["class"], row5["start"]) == ("IMP", "2025-01-01")
    med4 = {"resourceType": "MedicationRequest", "id": "m", "medicationReference": {"reference": "Medication/x"}}
    med5 = {"resourceType": "MedicationRequest", "id": "m", "medication": {"concept": {"coding": [{"code": "860975"}]}}}
    assert engine.rows_for(VIEWS["medication_requests"], med4)[0]["medication_reference"] == "x"
    assert engine.rows_for(VIEWS["medication_requests"], med5)[0]["medication_code"] == "860975"


def test_for_each_where_and_types():
    bp = {"resourceType": "Observation", "id": "bp", "subject": {"reference": "Patient/p"}, "code": {"coding": [{"code": "85354-9"}]},
          "component": [{"code": {"coding": [{"code": "8480-6"}]}, "valueQuantity": {"value": "120"}}, {"code": {"coding": [{"code": "8462-4"}]}, "valueQuantity": {"value": 80}}]}
    rows = engine.rows_for(VIEWS["observation_components"], bp)
    assert [(r["component_code"], r["value"]) for r in rows] == [("8480-6", 120.0), ("8462-4", 80.0)]
    assert engine.rows_for(VIEWS["observation_components"], {"resourceType": "Observation", "id": "x"}) == []
    female = {"name": "f", "resource": "Patient", "where": [{"path": "gender = 'female'"}], "select": [{"column": [{"name": "id", "path": "id"}]}]}
    assert engine.rows_for(female, {"resourceType": "Patient", "id": "a", "gender": "female"}) == [{"id": "a"}]
    assert engine.rows_for(female, {"resourceType": "Patient", "id": "b", "gender": "male"}) == []


def test_query_pipeline_and_validation_errors():
    pipeline = engine.build_pipeline(VIEWS["observation_values"], {"filters": {"value": {"gt": 50}}, "group_by": ["code"], "aggregates": [{"op": "avg", "column": "value", "as": "mean"}], "sort": {"mean": "desc"}, "limit": 5})
    assert pipeline == [{"$match": {"value": {"$gt": 50}}}, {"$group": {"_id": {"code": "$code"}, "mean": {"$avg": "$value"}}}, {"$project": {"_id": 0, "code": "$_id.code", "mean": 1}}, {"$sort": {"mean": -1}}, {"$limit": 5}]
    for bad in ({"filters": {"nope": 1}}, {"group_by": ["nope"]}, {"group_by": ["code"], "aggregates": [{"op": "median", "column": "value"}]}):
        with pytest.raises(KehrnelError):
            engine.build_pipeline(VIEWS["observation_values"], bad)
    for bad_view in ({"name": "Bad", "resource": "Patient", "select": [{"column": [{"name": "id", "path": "id"}]}]},
                     {"name": "x", "resource": "Patient", "select": []},
                     {"name": "x", "resource": "Patient", "select": [{"column": [{"name": "id", "path": "id.unknownFn()"}]}]}):
        with pytest.raises(KehrnelError):
            engine.validate_view(bad_view)


def test_new_strategies_load_their_own_manifest_schema_and_defaults():
    pr, av = FHIRPatientRecordStrategy(), FHIRAnalyticsViewsStrategy()
    assert (pr.manifest.id, pr.manifest.domain) == ("fhir.patient_record", "FHIR")
    assert (av.manifest.id, av.manifest.domain) == ("fhir.analytics_views", "FHIR")
    assert "patient_record" in pr.manifest.config_schema["properties"] and pr.manifest.default_config["patient_record"]["bucket_size"] == 1000
    assert "analytics" in av.manifest.config_schema["properties"] and av.manifest.default_config["analytics"]["view_collection_prefix"] == "view_"
    pr_ops = {op.name if hasattr(op, "name") else op["name"] for op in pr.manifest.ops}
    av_ops = {op.name if hasattr(op, "name") else op["name"] for op in av.manifest.ops}
    assert {"fhir_everything", "patient_record_get", "patient_record_rebuild", "patient_record_stats", "fhir_search"} <= pr_ops
    assert {"view_list", "view_query", "view_upsert", "view_delete", "view_materialize", "fhir_search"} <= av_ops


def test_patient_record_tracks_patients_touched_by_an_import():
    bundle = {"bundle": {"entry": [{"resource": {"resourceType": "Patient", "id": "p1"}}, {"resource": {"resourceType": "Observation", "id": "o", "subject": {"reference": "Patient/p2"}}}]}}
    assert _affected_patients(bundle) == ["p1", "p2"]
    assert _affected_patients({"resources": [{"resourceType": "Observation", "subject": {"reference": "urn:uuid:abc"}}]}) is None
    assert _affected_patients({"ndjson": json.dumps({"resourceType": "Patient", "id": "p9"})}) == ["p9"]


def test_bundle_fullurl_references_are_resolved_on_import():
    from kehrnel.engine.strategies.fhir.resource_store.scripts.import_resources import _resolve_bundle_references
    full_urls = {"urn:uuid:p": "Patient/p1"}
    obs = {"resourceType": "Observation", "subject": {"reference": "urn:uuid:p"}, "performer": [{"reference": "Practitioner/x"}]}
    resolved = _resolve_bundle_references(obs, full_urls)
    assert resolved["subject"]["reference"] == "Patient/p1"
    assert resolved["performer"][0]["reference"] == "Practitioner/x"
    assert obs["subject"]["reference"] == "urn:uuid:p", "the input resource is not mutated"


def test_bundled_view_metadata_records_are_not_listed_as_custom_views():
    import kehrnel.engine.strategies.fhir.analytics_views.strategy as av
    source = open(av.__file__, encoding="utf-8").read()
    assert 'elif (view.get("origin") or "custom") == "custom":' in source
    assert '"restored_bundled"' in source


def test_templates_are_presets_of_one_composable_fhir_strategy():
    import asyncio
    from types import SimpleNamespace
    from kehrnel.engine.core.errors import KehrnelError
    from kehrnel.engine.strategies.fhir import features
    from kehrnel.engine.strategies.fhir.resource_store.scripts.strategy import FHIRResourceStoreStrategy

    rs, pr, av = FHIRResourceStoreStrategy(), FHIRPatientRecordStrategy(), FHIRAnalyticsViewsStrategy()
    assert rs.manifest.config_schema["properties"].keys() == pr.manifest.config_schema["properties"].keys() == av.manifest.config_schema["properties"].keys()
    assert [s.manifest.default_config["patient_record"]["enabled"] for s in (rs, pr, av)] == [False, True, False]
    assert [s.manifest.default_config["analytics"]["enabled"] for s in (rs, pr, av)] == [False, False, True]
    # configuration decides; activations made before the switch fall back to the preset
    assert features.enabled(SimpleNamespace(config={"patient_record": {"enabled": True}}), "patient_record", {}) is True
    assert features.enabled(SimpleNamespace(config={}), "patient_record", {"patient_record": True}) is True
    with pytest.raises(KehrnelError) as exc:
        asyncio.run(rs.run_op(SimpleNamespace(config={}, meta={}), "patient_record_stats", {}))
    assert exc.value.code == "FHIR_FEATURE_DISABLED"
    with pytest.raises(KehrnelError):
        asyncio.run(pr.run_op(SimpleNamespace(config={"patient_record": {"enabled": True}}, meta={}), "view_list", {}))
