"""An OPT EVENT constraint admits both concrete RM event types."""

from copy import deepcopy

import pytest

from kehrnel.api.domains.openehr.validation import validate_rm
from kehrnel.engine.domains.openehr.simplified import (
    SimplifiedCompositionCodec,
    SimplifiedFormatError,
)
from kehrnel.engine.domains.openehr.simplified.codec import structured_to_flat
from kehrnel.engine.domains.openehr.testing import data_root
from kehrnel.engine.domains.openehr.testing.structured import structure_cases


def abstract_event_case(kind):
    case = deepcopy(
        next(
            c for c in structure_cases() if c["id"] == "abstract-event-" + kind.lower()
        )
    )
    return case, SimplifiedCompositionCodec.from_opt(
        data_root().joinpath("structured", case["template"]).read_text()
    )


@pytest.mark.parametrize("kind", ["POINT_EVENT", "INTERVAL_EVENT"])
@pytest.mark.parametrize("format", ["STRUCTURED", "FLAT"])
def test_generic_event_keeps_its_concrete_type_and_values(kind, format):
    case, codec = abstract_event_case(kind)
    validate_rm(case["canonical"], "Composition")
    codec.validate(case["canonical"])
    payload = (
        case["payload"]
        if format == "STRUCTURED"
        else structured_to_flat(case["payload"], codec.template)
    )
    actual = codec.decode(payload, format=format)
    assert actual == case["canonical"]
    validate_rm(actual, "Composition")
    encoded = codec.encode(actual, format=format)
    assert codec.decode(encoded, format=format) == case["canonical"]
    if format == "STRUCTURED":
        assert "|raw" not in repr(encoded)


def test_interval_fields_remain_invalid_under_concrete_point_event():
    interval, _ = abstract_event_case("INTERVAL_EVENT")
    point = next(c for c in structure_cases() if c["id"] == "observation-point_event")
    codec = SimplifiedCompositionCodec.from_opt(
        data_root().joinpath("structured", point["template"]).read_text()
    )
    with pytest.raises(SimplifiedFormatError, match="Unknown field"):
        codec.decode(interval["payload"])


def test_raw_interval_under_generic_event_is_checked_and_preserved():
    case, codec = abstract_event_case("INTERVAL_EVENT")
    value = deepcopy(case["canonical"]["content"][0]["data"]["events"][0])
    case["payload"]["structured_structures"]["measurement"][0]["any_event"] = [
        {"|raw": value}
    ]
    actual = codec.decode(case["payload"])
    assert actual["content"][0]["data"]["events"] == [value]
    value["_type"] = "EVALUATION"
    with pytest.raises(SimplifiedFormatError, match="does not match"):
        codec.decode(case["payload"])


@pytest.mark.parametrize("kind", ["POINT_EVENT", "INTERVAL_EVENT"])
def test_legacy_event_type_cannot_change_when_interval_metadata_disagrees(
    kind, monkeypatch
):
    from unittest.mock import Mock

    case, codec = abstract_event_case("INTERVAL_EVENT")
    stored = deepcopy(case["canonical"])
    event = stored["content"][0]["data"]["events"][0]
    event["_type"] = kind
    if kind == "INTERVAL_EVENT":
        for attr in ("width", "math_function", "sample_count"):
            event.pop(attr, None)
    original = deepcopy(stored)
    check = Mock(side_effect=AssertionError("Stored read must not validate"))
    monkeypatch.setattr(codec, "validate", check)
    wire = codec.encode(stored, validate=False)

    def raw_values(value):
        if isinstance(value, dict):
            if "|raw" in value:
                yield value["|raw"]
            for child in value.values():
                yield from raw_values(child)
        elif isinstance(value, list):
            for child in value:
                yield from raw_values(child)

    assert event in list(raw_values(wire))
    assert stored == original
    check.assert_not_called()
