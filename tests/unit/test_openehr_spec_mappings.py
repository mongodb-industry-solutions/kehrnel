"""Specification examples use independent canonical expectations, both formats."""

from copy import deepcopy

import pytest
from fastapi import HTTPException

from kehrnel.api.domains.openehr.validation import validate_rm
from kehrnel.engine.domains.openehr.simplified import SimplifiedCompositionCodec
from kehrnel.engine.domains.openehr.simplified.codec import structured_to_flat
from kehrnel.engine.domains.openehr.simplified.datatypes import decode_leaf, encode_leaf
from kehrnel.engine.domains.openehr.simplified.template import Node
from kehrnel.engine.domains.openehr.testing.structured import (
    datatype_cases,
    datatype_template,
    datatype_payload,
    datatype_expected,
)


def cp(code, terminology="openehr"):
    return {
        "_type": "CODE_PHRASE",
        "code_string": code,
        "terminology_id": {"_type": "TERMINOLOGY_ID", "value": terminology},
    }


def interval(lower, upper):
    return {
        "_type": "DV_INTERVAL",
        "lower": lower,
        "upper": upper,
        "lower_unbounded": False,
        "upper_unbounded": False,
        "lower_included": True,
        "upper_included": True,
    }


def cases():
    for case in datatype_cases():
        kind = case["rmType"]
        if kind in {
            "DV_COUNT",
            "DV_QUANTITY",
            "DV_PROPORTION",
            "DV_DATE",
            "DV_DATE_TIME",
            "DV_TIME",
            "DV_DURATION",
            "DV_ORDINAL",
        }:
            incoming = deepcopy(case["input"])
            expected = deepcopy(case["canonical"])
            if kind == "DV_DURATION":
                incoming = {"|value": expected["value"]}
            incoming["|normal_status"] = "N"
            expected["normal_status"] = cp("N")
            if kind != "DV_ORDINAL":
                incoming["|magnitude_status"] = "~"
                expected["magnitude_status"] = "~"
            if kind in {"DV_COUNT", "DV_QUANTITY", "DV_PROPORTION", "DV_DURATION"}:
                incoming.update({"|accuracy": 2.5, "|accuracy_is_percent": True})
                expected.update({"accuracy": 2.5, "accuracy_is_percent": True})
            elif kind != "DV_ORDINAL":
                incoming["_accuracy"] = ["PT1S"]
                expected["accuracy"] = {"_type": "DV_DURATION", "value": "PT1S"}
            if kind == "DV_QUANTITY":
                incoming.update(
                    {"|units_system": "UCUM", "|units_display_name": "Example unit"}
                )
                expected.update(
                    {"units_system": "UCUM", "units_display_name": "Example unit"}
                )
            yield case, incoming, expected
        if kind in {"DV_TEXT", "DV_CODED_TEXT", "DV_PARSABLE", "DV_MULTIMEDIA"}:
            incoming = deepcopy(case["input"])
            expected = deepcopy(case["canonical"])
            incoming["_language"] = [
                {
                    "|code": "en",
                    "|terminology": "ISO_639-1",
                    "|preferred_term": "English",
                }
            ]
            expected["language"] = {
                **cp("en", "ISO_639-1"),
                "preferred_term": "English",
            }
            field = "encoding" if kind in {"DV_TEXT", "DV_CODED_TEXT"} else "charset"
            incoming["_" + field] = [
                {"|code": "UTF-8", "|terminology": "IANA_character-sets"}
            ]
            expected[field] = cp("UTF-8", "IANA_character-sets")
            if kind in {"DV_TEXT", "DV_CODED_TEXT"}:
                incoming["|formatting"] = "plain"
                expected["formatting"] = "plain"
                incoming["_mapping"] = [
                    {
                        "|match": "=",
                        "target": [{"|code": "123", "|terminology": "example-terms"}],
                    }
                ]
                expected["mappings"] = [
                    {"match": "=", "target": cp("123", "example-terms")}
                ]
            yield case, incoming, expected


@pytest.mark.parametrize(
    "case,incoming,expected",
    list(cases()),
    ids=lambda v: v.get("rmType") if isinstance(v, dict) else None,
)
@pytest.mark.parametrize("format", ["STRUCTURED", "FLAT"])
def test_published_optional_attributes_have_exact_canonical_meaning(
    case, incoming, expected, format
):
    codec = SimplifiedCompositionCodec.from_opt(datatype_template())
    wire = datatype_payload(case, incoming)
    if format == "FLAT":
        wire = structured_to_flat(wire, codec.template)
    original = deepcopy(wire)
    canonical = datatype_expected(case)
    canonical["content"][0]["data"]["items"][0]["value"] = expected
    actual = codec.decode(wire, format=format)
    assert actual == canonical
    assert wire == original
    validate_rm(actual, "Composition")
    encoded = codec.encode(actual, format=format)
    assert "|raw" not in str(encoded)
    assert codec.decode(encoded, format=format) == canonical


@pytest.mark.parametrize(
    "kind,low,high,wire_low,wire_high",
    [
        (
            "DV_COUNT",
            {"_type": "DV_COUNT", "magnitude": 1},
            {"_type": "DV_COUNT", "magnitude": 5},
            1,
            5,
        ),
        (
            "DV_QUANTITY",
            {"_type": "DV_QUANTITY", "magnitude": 1, "units": "kg"},
            {"_type": "DV_QUANTITY", "magnitude": 5, "units": "kg"},
            {"|magnitude": 1, "|unit": "kg"},
            {"|magnitude": 5, "|unit": "kg"},
        ),
        (
            "DV_DATE",
            {"_type": "DV_DATE", "value": "2026-01-01"},
            {"_type": "DV_DATE", "value": "2026-12-31"},
            "2026-01-01",
            "2026-12-31",
        ),
    ],
)
def test_generic_interval_and_named_ranges(kind, low, high, wire_low, wire_high):
    node = Node("DV_INTERVAL<" + kind + ">", "", "")
    wire = {"lower": [wire_low], "upper": [wire_high]}
    expected = interval(low, high)
    assert decode_leaf(node, wire, "interval") == expected
    validate_rm(expected, "UDataValue")
    assert (
        decode_leaf(node, encode_leaf(node, expected, "interval"), "interval")
        == expected
    )
    rnode = Node("REFERENCE_RANGE<" + kind + ">", "", "")
    expected_range = {
        "_type": "REFERENCE_RANGE",
        "meaning": {"_type": "DV_TEXT", "value": "normal"},
        "range": expected,
    }
    wire["meaning"] = ["normal"]
    assert decode_leaf(rnode, wire, "range") == expected_range
    validate_rm(expected_range, "ReferenceRange")
    assert (
        decode_leaf(rnode, encode_leaf(rnode, expected_range, "range"), "range")
        == expected_range
    )


@pytest.mark.parametrize(
    "canonical,path",
    [
        (
            {"_type": "DV_COUNT", "magnitude": 1, "magnitude_status": "bad"},
            "/magnitude_status",
        ),
        (
            {
                "_type": "DV_COUNT",
                "magnitude": 1,
                "accuracy": 101,
                "accuracy_is_percent": True,
            },
            "/accuracy",
        ),
        (
            {
                "_type": "DV_COUNT",
                "magnitude": 1,
                "accuracy": 0,
                "accuracy_is_percent": True,
            },
            "/accuracy",
        ),
        (
            {"_type": "DV_COUNT", "magnitude": 1, "normal_status": cp("INVALID")},
            "/normal_status",
        ),
        (
            {"_type": "DV_COUNT", "magnitude": 1, "other_reference_ranges": []},
            "/other_reference_ranges",
        ),
        (
            {"_type": "DV_PROPORTION", "numerator": 1, "denominator": 0, "type": 0},
            "/denominator",
        ),
        (
            {"_type": "DV_PROPORTION", "numerator": 1.5, "denominator": 2, "type": 3},
            "/precision",
        ),
        (
            {"_type": "DV_PROPORTION", "numerator": 1, "denominator": 2, "type": 1},
            "/denominator",
        ),
        (
            {"_type": "DV_PROPORTION", "numerator": 1, "denominator": 2, "type": 2},
            "/denominator",
        ),
        ({"_type": "DV_IDENTIFIER", "id": ""}, "/id"),
        ({"_type": "DV_EHR_URI", "value": "https://example.invalid/record"}, "/value"),
        (
            {
                "_type": "DV_MULTIMEDIA",
                "size": 0,
                "media_type": cp("image/png", "IANA_media-types"),
            },
            "/data",
        ),
        (
            interval(
                {"_type": "DV_COUNT", "magnitude": 5},
                {"_type": "DV_COUNT", "magnitude": 1},
            ),
            "/upper",
        ),
        (
            interval(
                {"_type": "DV_COUNT", "magnitude": 1},
                {"_type": "DV_DATE", "value": "2026-01-01"},
            ),
            "/upper",
        ),
    ],
)
def test_canonical_rm_invariants_are_enforced_beyond_json_shape(canonical, path):
    with pytest.raises(HTTPException) as error:
        validate_rm(canonical, "UDataValue")
    assert error.value.status_code == 422
    issues = error.value.detail["issues"]
    assert any(x["path"] == path and x["constraint"] == "invariant" for x in issues)


def test_canonical_normal_status_agrees_with_its_range():
    canonical = {
        "_type": "DV_COUNT",
        "magnitude": 10,
        "normal_status": cp("N"),
        "normal_range": interval(
            {"_type": "DV_COUNT", "magnitude": 1}, {"_type": "DV_COUNT", "magnitude": 5}
        ),
    }
    with pytest.raises(HTTPException):
        validate_rm(canonical, "UDataValue")
    canonical["normal_status"] = cp("H")
    validate_rm(canonical, "UDataValue")


def test_unbounded_interval_is_meaningful_not_an_empty_placeholder():
    codec = SimplifiedCompositionCodec.from_opt(datatype_template())
    case = next(c for c in datatype_cases() if c["rmType"] == "DV_INTERVAL")
    wire = {
        "|lower_unbounded": True,
        "|upper_unbounded": True,
        "|lower_included": False,
        "|upper_included": False,
    }
    canonical = codec.decode(datatype_payload(case, wire))
    assert canonical["content"][0]["data"]["items"][0]["value"] == {
        "_type": "DV_INTERVAL",
        "lower_unbounded": True,
        "upper_unbounded": True,
        "lower_included": False,
        "upper_included": False,
    }
    validate_rm(canonical, "Composition")
    assert codec.decode(codec.encode(canonical)) == canonical


@pytest.mark.parametrize(
    "field,bad", [("normal_status", []), ("magnitude_status", {}), ("accuracy", True)]
)
def test_malformed_extended_attributes_are_client_validation_errors(field, bad):
    from kehrnel.engine.domains.openehr.simplified import SimplifiedFormatError

    codec = SimplifiedCompositionCodec.from_opt(datatype_template())
    case = next(c for c in datatype_cases() if c["rmType"] == "DV_COUNT")
    with pytest.raises(SimplifiedFormatError):
        codec.decode(datatype_payload(case, {"|magnitude": 1, "|" + field: bad}))


@pytest.mark.parametrize("value", [2**63, -(2**63) - 1])
def test_canonical_counts_remain_signed_64_bit_integers(value):
    with pytest.raises(HTTPException):
        validate_rm({"_type": "DV_COUNT", "magnitude": value}, "UDataValue")


@pytest.mark.parametrize("format", ["STRUCTURED", "FLAT"])
def test_multimedia_binary_metadata_and_thumbnail_are_preserved(format):
    codec = SimplifiedCompositionCodec.from_opt(datatype_template())
    case = next(c for c in datatype_cases() if c["rmType"] == "DV_MULTIMEDIA")
    incoming = {
        "|mediatype": "image/png",
        "|size": 1,
        "|data": "eA==",
        "|alternatetext": "Example image",
        "|compression_algorithm": "gzip",
        "|integrity_check_algorithm": "SHA-1",
        "|integrity_check": "eA==",
        "_thumbnail": [{"|mediatype": "image/png", "|size": 1, "|data": "eA=="}],
    }
    expected = datatype_expected(case)
    expected["content"][0]["data"]["items"][0]["value"] = {
        "_type": "DV_MULTIMEDIA",
        "media_type": cp("image/png", "IANA_media-types"),
        "size": 1,
        "data": "eA==",
        "alternate_text": "Example image",
        "compression_algorithm": cp("gzip"),
        "integrity_check_algorithm": cp("SHA-1"),
        "integrity_check": "eA==",
        "thumbnail": {
            "_type": "DV_MULTIMEDIA",
            "media_type": cp("image/png", "IANA_media-types"),
            "size": 1,
            "data": "eA==",
        },
    }
    wire = datatype_payload(case, incoming)
    if format == "FLAT":
        wire = structured_to_flat(wire, codec.template)
    assert codec.decode(wire, format=format) == expected
    validate_rm(expected, "Composition")
    encoded = codec.encode(expected, format=format)
    assert "|raw" not in str(encoded)
    assert codec.decode(encoded, format=format) == expected


@pytest.mark.parametrize(
    "kind,field,group",
    [
        ("COMPOSITION", "category", "composition category"),
        ("EVENT_CONTEXT", "setting", "setting"),
        ("ISM_TRANSITION", "current_state", "instruction states"),
        ("ISM_TRANSITION", "transition", "instruction transitions"),
        ("PARTY_RELATED", "relationship", "subject relationship"),
        ("PARTICIPATION", "mode", "participation mode"),
        ("INTERVAL_EVENT", "math_function", "event math function"),
        ("ELEMENT", "null_flavour", "null flavours"),
    ],
)
def test_rm_group_codes_are_enforced_without_requiring_english_labels(
    kind, field, group
):
    from kehrnel.engine.domains.openehr.rm_contract import invariant_issues
    from kehrnel.engine.domains.openehr.simplified.terminology import OPENEHR_GROUPS

    code = next(iter(OPENEHR_GROUPS[group]))
    value = {
        "_type": kind,
        field: {
            "_type": "DV_CODED_TEXT",
            "value": "Translated label",
            "defining_code": cp(code),
        },
    }
    if kind == "PARTY_RELATED":
        value["name"] = "Example person"
    assert not list(invariant_issues(value))
    value[field]["defining_code"]["code_string"] = "not-in-this-group"
    issues = list(invariant_issues(value))
    assert len(issues) == 1
    assert issues[0]["path"] == "/" + field + "/defining_code"
    assert issues[0]["message"] == "openEHR RM invariant: Terminology_group_validity"


@pytest.mark.parametrize(
    "kind,value",
    [
        ("DV_COUNT", {"_type": []}),
        ("DV_COUNT", {"_type": {}}),
        ("DV_COUNT", {"_type": True}),
        ("DV_CODED_TEXT", {"_type": "DV_CODED_TEXT", "defining_code": []}),
        (
            "DV_CODED_TEXT",
            {"_type": "DV_CODED_TEXT", "defining_code": {"terminology_id": []}},
        ),
        ("DV_ORDINAL", {"_type": "DV_ORDINAL", "symbol": []}),
        ("DV_ORDINAL", {"_type": "DV_ORDINAL", "symbol": {"defining_code": []}}),
    ],
)
def test_malformed_raw_values_are_validation_errors_not_server_exceptions(kind, value):
    from kehrnel.engine.domains.openehr.simplified import SimplifiedFormatError

    with pytest.raises(SimplifiedFormatError):
        decode_leaf(Node(kind, "", ""), {"|raw": value}, "example/value")
