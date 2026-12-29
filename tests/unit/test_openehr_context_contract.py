"""Executable expectations for Simplified Formats 1.1.0 context section 6."""

from copy import deepcopy
from datetime import datetime, timezone
import pytest
from kehrnel.api.domains.openehr.validation import validate_rm
from kehrnel.engine.domains.openehr.simplified import (
    SimplifiedCompositionCodec,
    SimplifiedFormatError,
)
from kehrnel.engine.domains.openehr.simplified.codec import structured_to_flat
from kehrnel.engine.domains.openehr.testing import data_root
from kehrnel.engine.domains.openehr.testing.structured import structure_cases


def case_codec(identifier):
    case = deepcopy(next(c for c in structure_cases() if c["id"] == identifier))
    codec = SimplifiedCompositionCodec.from_opt(
        data_root().joinpath("structured", case["template"]).read_text()
    )
    return case, codec


def decode(codec, payload, format):
    wire = structured_to_flat(payload, codec.template) if format == "FLAT" else payload
    actual = codec.decode(wire, format=format)
    validate_rm(actual, "Composition")
    assert codec.decode(codec.encode(actual, format=format), format=format) == actual
    return actual


@pytest.mark.parametrize("format", ["STRUCTURED", "FLAT"])
def test_context_defaults_preserve_references_participations_and_explicit_values(
    format,
):
    case, codec = case_codec("evaluation-item_table")
    payload = case["payload"]
    ctx = payload["ctx"]
    ctx.update(
        {
            "composer_id": "person-1",
            "id_namespace": "example-registry",
            "id_scheme": "example-scheme",
            "language": "de",
            "territory": "DE",
            "work_flow_id|id": "workflow-1",
            "work_flow_id|type": "TASK",
            "provider_name": "Example provider",
            "provider_id": "provider-1",
            "participation_name:0": "Example requester",
            "participation_function:0": "requester",
            "participation_id:0": "performer-1",
            "participation_mode:0": "face-to-face communication",
            "participation_identifiers:0": "issuer::assigner::first::PERSON",
            "participation_name:1": "Example operator",
            "participation_function:1": "performer",
            "participation_identifiers:1|id:0": "second",
            "participation_identifiers:1|type:0": "PERSON",
            "health_care_facility|name": "Example clinic",
            "health_care_facility|id": "facility-1",
            "end_time": "2026-09-09T12:30:00Z",
            "location": "Room B",
            "setting": "other care",
            "link:0|type": "problem",
            "link:0|meaning": "related record",
            "link:0|target": "ehr://example/record",
        }
    )
    actual = decode(codec, payload, format)
    entry = actual["content"][0]
    context = actual["context"]
    assert actual["composer"]["external_ref"]["id"] == {
        "_type": "GENERIC_ID",
        "value": "person-1",
        "scheme": "example-scheme",
    }
    assert actual["composer"]["external_ref"]["namespace"] == "example-registry"
    assert actual["language"]["code_string"] == entry["language"]["code_string"] == "de"
    assert actual["territory"]["code_string"] == "DE"
    assert entry["workflow_id"] == {
        "_type": "OBJECT_REF",
        "id": {
            "_type": "GENERIC_ID",
            "value": "workflow-1",
            "scheme": "example-scheme",
        },
        "namespace": "example-registry",
        "type": "TASK",
    }
    assert entry["provider"]["external_ref"]["id"]["value"] == "provider-1"
    assert context["location"] == "Room B"
    assert context["end_time"]["value"] == "2026-09-09T12:30:00Z"
    assert context["setting"]["defining_code"]["code_string"] == "238"
    assert (
        context["health_care_facility"]["external_ref"]["id"]["value"] == "facility-1"
    )
    assert context["participations"] == entry["other_participations"]
    assert context["participations"][0]["performer"]["identifiers"] == [
        {
            "_type": "DV_IDENTIFIER",
            "id": "first",
            "issuer": "issuer",
            "assigner": "assigner",
            "type": "PERSON",
        }
    ]
    assert context["participations"][1]["performer"]["identifiers"] == [
        {"_type": "DV_IDENTIFIER", "id": "second", "type": "PERSON"}
    ]
    assert (
        actual["links"][0]["target"]["value"]
        == entry["links"][0]["target"]["value"]
        == "ehr://example/record"
    )
    payload["structured_structures"]["context"] = [{"_location": "Authored room"}]
    assert decode(codec, payload, format)["context"]["location"] == "Authored room"


@pytest.mark.parametrize("format", ["STRUCTURED", "FLAT"])
def test_context_self_composer_retains_external_reference(format):
    case, codec = case_codec("evaluation-item_table")
    ctx = case["payload"]["ctx"]
    ctx.pop("composer_name")
    ctx.update(
        {
            "composer_self": True,
            "composer_id": "person-1",
            "id_scheme": "example",
            "id_namespace": "registry",
        }
    )
    actual = decode(codec, case["payload"], format)
    assert actual["composer"] == {
        "_type": "PARTY_SELF",
        "external_ref": {
            "_type": "PARTY_REF",
            "id": {"_type": "GENERIC_ID", "value": "person-1", "scheme": "example"},
            "namespace": "registry",
            "type": "PARTY",
        },
    }


@pytest.mark.parametrize(
    "identifier", ["observation-point_event", "observation-interval_event"]
)
@pytest.mark.parametrize("format", ["STRUCTURED", "FLAT"])
def test_history_origin_and_event_times_are_independent_defaults(identifier, format):
    case, codec = case_codec(identifier)
    payload = case["payload"]

    # Remove only authored event times to exercise default propagation.
    def strip(obj):
        if isinstance(obj, dict):
            obj.pop("time", None)
            for v in obj.values():
                strip(v)
        elif isinstance(obj, list):
            for v in obj:
                strip(v)

    strip(payload["structured_structures"])
    payload["ctx"]["history_origin"] = "2026-09-09T10:01:02.123456+02:00"
    actual = decode(codec, payload, format)
    history = actual["content"][0]["data"]
    assert actual["context"]["start_time"]["value"] == "2026-09-09T12:00:00Z"
    assert history["origin"]["value"] == "2026-09-09T10:01:02.123456+02:00"
    assert all(e["time"] == history["origin"] for e in history["events"])


@pytest.mark.parametrize("format", ["STRUCTURED", "FLAT"])
def test_action_and_instruction_context_defaults(format):
    case, codec = case_codec("action")
    payload = case["payload"]
    body = payload["structured_structures"]["intervention"][0]
    body.pop("time", None)
    body.pop("ism_transition", None)
    payload["ctx"].update(
        {
            "action_time": "2026-09-09T13:00:00+02:00",
            "action_ism_transition_current_state": "active",
        }
    )
    actual = decode(codec, payload, format)["content"][0]
    assert actual["time"]["value"] == "2026-09-09T13:00:00+02:00"
    assert (
        actual["ism_transition"]["current_state"]["defining_code"]["code_string"]
        == "245"
    )
    case, codec = case_codec("instruction-activity")
    body = case["payload"]["structured_structures"]["plan"][0]
    body.pop("narrative", None)
    for activity in body["planned_activity"]:
        activity.pop("timing", None)
    case["payload"]["ctx"].update(
        {
            "instruction_narrative": "Context instruction",
            "activity_timing": "R4/2026-01-31T10:00:00+01:00/P3M",
        }
    )
    actual = decode(codec, case["payload"], format)["content"][0]
    assert actual["narrative"]["value"] == "Context instruction"
    assert (
        actual["activities"][0]["timing"]["value"] == "R4/2026-01-31T10:00:00+01:00/P3M"
    )


@pytest.mark.parametrize(
    "values",
    [
        {"work_flow_id|id": "x"},
        {"provider_id": "x"},
        {"participation_name:0": "name"},
        {"participation_identifiers:0": "malformed"},
        {
            "participation_identifiers:0": "a::b::id::t",
            "participation_identifiers:0|id:0": "other",
        },
        {"setting": "invalid"},
        {"action_ism_transition_current_state": "invalid"},
        {"link:0|meaning": "missing fields"},
        {"unknown_context": "x"},
    ],
)
def test_invalid_context_is_rejected_even_if_body_could_supply_defaults(values):
    case, codec = case_codec("evaluation-item_table")
    case["payload"]["ctx"].update(values)
    with pytest.raises(SimplifiedFormatError):
        codec.decode(case["payload"])


@pytest.mark.parametrize("format", ["STRUCTURED", "FLAT"])
def test_explicit_body_references_inherit_request_defaults_without_leaking(format):
    case,codec=case_codec("evaluation-item_table")
    payload=case["payload"];payload["ctx"].pop("composer_name")
    payload["ctx"].update({"composer_self":True,"id_scheme":"example","id_namespace":"registry"})
    payload["structured_structures"]["composer"]=[{"|id":"person-1"}]
    body=payload["structured_structures"]["values"][0]
    body["_work_flow_id"]=[{"|id":"workflow-1","|type":"TASK"}]
    actual=decode(codec,payload,format)
    assert actual["composer"]["_type"]=="PARTY_SELF"
    assert actual["composer"]["external_ref"]["id"]=={"_type":"GENERIC_ID","value":"person-1","scheme":"example"}
    assert actual["content"][0]["workflow_id"]["namespace"]=="registry"
    body["_work_flow_id"][0]["|namespace"]="explicit"
    assert decode(codec,payload,format)["content"][0]["workflow_id"]["namespace"]=="explicit"
    payload["ctx"].pop("id_scheme")
    with pytest.raises(SimplifiedFormatError):codec.decode(payload)
    from kehrnel.engine.domains.openehr.simplified.context import reference_defaults
    assert reference_defaults.get() is None
