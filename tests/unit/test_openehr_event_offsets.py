"""Simplified Formats sections 6.7/6.9: event time includes a constrained offset."""

from copy import deepcopy
from xml.etree import ElementTree as ET
import pytest
from kehrnel.api.domains.openehr.validation import validate_rm
from kehrnel.engine.domains.openehr.event_offsets import add_offset, offset_value
from kehrnel.engine.domains.openehr.simplified import (
    SimplifiedCompositionCodec,
    SimplifiedFormatError,
)
from kehrnel.engine.domains.openehr.simplified.template import NS
from kehrnel.engine.domains.openehr.testing import data_root
from kehrnel.engine.domains.openehr.testing.structured import structure_cases


def offset_fixture():
    case = deepcopy(
        next(c for c in structure_cases() if c["id"] == "observation-point_event")
    )
    xml = ET.fromstring(
        data_root().joinpath("structured", case["template"]).read_text()
    )
    event = next(
        n
        for n in xml.iter()
        if n.findtext("o:rm_type_name", namespaces=NS) == "POINT_EVENT"
    )
    event.append(
        ET.fromstring("""<attributes xmlns="http://schemas.openehr.org/v1" xmlns:xsi="http://www.w3.org/2001/XMLSchema-instance" xsi:type="C_SINGLE_ATTRIBUTE">
      <rm_attribute_name>offset</rm_attribute_name><existence><lower>1</lower><upper>1</upper></existence>
      <children xsi:type="C_COMPLEX_OBJECT"><rm_type_name>DV_DURATION</rm_type_name><occurrences><lower>1</lower><upper>1</upper></occurrences>
       <attributes xsi:type="C_SINGLE_ATTRIBUTE"><rm_attribute_name>value</rm_attribute_name><existence><lower>1</lower><upper>1</upper></existence>
        <children xsi:type="C_PRIMITIVE_OBJECT"><rm_type_name>DURATION</rm_type_name><item xsi:type="C_DURATION"><range><lower>PT5S</lower><upper>PT10S</upper></range></item></children>
       </attributes></children></attributes>""")
    )
    return case, SimplifiedCompositionCodec.from_opt(
        ET.tostring(xml, encoding="unicode")
    )


def test_offset_default_and_explicit_time_use_same_opt_constraint():
    case, codec = offset_fixture()
    body = case["payload"]["structured_structures"]["measurement"][0]
    for event in body["any_event"]:
        event.pop("time", None)
    case["payload"]["ctx"]["history_origin"] = "2026-09-09T10:00:00.123456789+02:00"
    actual = codec.decode(case["payload"])
    validate_rm(actual, "Composition")
    history = actual["content"][0]["data"]
    assert all(
        e["time"]["value"] == "2026-09-09T10:00:05.123456789+02:00"
        and "offset" not in e
        for e in history["events"]
    )
    assert codec.decode(codec.encode(actual)) == actual
    bad = deepcopy(actual)
    bad["content"][0]["data"]["events"][0]["time"]["value"] = (
        "2026-09-09T10:00:01.123456789+02:00"
    )
    with pytest.raises(SimplifiedFormatError):
        codec.validate(bad)
    body["any_event"][0]["time"] = ["2026-09-09T10:00:09.123456789+02:00"]
    actual = codec.decode(case["payload"])
    assert (
        actual["content"][0]["data"]["events"][0]["time"]["value"]
        == "2026-09-09T10:00:09.123456789+02:00"
    )


@pytest.mark.parametrize(
    "origin,duration,expected",
    [
        ("2026-01-31T12:00:00Z", "P1M", "2026-02-28T12:00:00Z"),
        (
            "2026-01-01T12:00:00.123456789+02:00",
            "PT0.000000001S",
            "2026-01-01T12:00:00.12345679+02:00",
        ),
        ("2026-01-01T12:00:00Z", "-PT0.5S", "2026-01-01T11:59:59.5Z"),
    ],
)
def test_calendar_and_submicrosecond_offsets_preserve_meaning(
    origin, duration, expected
):
    assert add_offset(origin, duration) == expected


def test_derived_offset_compares_instants_without_losing_precision():
    assert (
        offset_value(
            "2026-01-01T12:00:00.123456789+02:00", "2026-01-01T10:00:01.12345679Z"
        )
        == "PT1.000000001S"
    )
