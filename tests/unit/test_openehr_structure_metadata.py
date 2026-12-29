"""Published RM metadata mappings, including independent canonical oracles."""

from copy import deepcopy
from xml.etree import ElementTree as ET
import pytest
from fastapi import HTTPException
from kehrnel.api.domains.openehr.validation import validate_rm
from kehrnel.engine.domains.openehr.simplified import (
    SimplifiedCompositionCodec,
    SimplifiedFormatError,
)
from kehrnel.engine.domains.openehr.simplified.codec import structured_to_flat
from kehrnel.engine.domains.openehr.simplified.datatypes import decode_leaf, encode_leaf
from kehrnel.engine.domains.openehr.simplified.template import Node, NS
from kehrnel.engine.domains.openehr.testing.structured import (
    datatype_cases,
    datatype_template,
    datatype_payload,
)


LEAVES = [
    (
        "OBJECT_REF",
        {
            "|id": "example-1",
            "|scheme": "example-scheme",
            "|namespace": "example-space",
            "|type": "TASK",
        },
        {
            "_type": "OBJECT_REF",
            "id": {
                "_type": "GENERIC_ID",
                "value": "example-1",
                "scheme": "example-scheme",
            },
            "namespace": "example-space",
            "type": "TASK",
        },
        "ObjectRef",
    ),
    (
        "LINK",
        {
            "|meaning": "related note",
            "|type": "problem",
            "|target": "ehr://example/record",
        },
        {
            "_type": "LINK",
            "meaning": {"_type": "DV_TEXT", "value": "related note"},
            "type": {"_type": "DV_TEXT", "value": "problem"},
            "target": {"_type": "DV_EHR_URI", "value": "ehr://example/record"},
        },
        "Link",
    ),
    (
        "FEEDER_AUDIT_DETAILS",
        {
            "|system_id": "example-system",
            "|version_id": "v1",
            "|time": "2026-01-01T10:00:00Z",
            "subject": [{"|_type": "PARTY_SELF"}],
            "provider": [{"|name": "Example provider"}],
            "location": [{"|name": "Example clinic"}],
        },
        {
            "system_id": "example-system",
            "version_id": "v1",
            "time": {"_type": "DV_DATE_TIME", "value": "2026-01-01T10:00:00Z"},
            "subject": {"_type": "PARTY_SELF"},
            "provider": {"_type": "PARTY_IDENTIFIED", "name": "Example provider"},
            "location": {"_type": "PARTY_IDENTIFIED", "name": "Example clinic"},
        },
        "FeederAuditDetails",
    ),
    (
        "FEEDER_AUDIT",
        {
            "originating_system_audit": [{"|system_id": "example-system"}],
            "originating_system_item_id": [
                {"|id": "source-1", "|issuer": "example-source"}
            ],
            "feeder_system_audit": [{"|system_id": "converter"}],
            "feeder_system_item_id": [{"|id": "feed-1"}],
            "original_content": [{"": "original text", "|formalism": "text/plain"}],
        },
        {
            "originating_system_audit": {"system_id": "example-system"},
            "originating_system_item_ids": [
                {"_type": "DV_IDENTIFIER", "id": "source-1", "issuer": "example-source"}
            ],
            "feeder_system_audit": {"system_id": "converter"},
            "feeder_system_item_ids": [{"_type": "DV_IDENTIFIER", "id": "feed-1"}],
            "original_content": {
                "_type": "DV_PARSABLE",
                "value": "original text",
                "formalism": "text/plain",
            },
        },
        "FeederAudit",
    ),
    (
        "INSTRUCTION_DETAILS",
        {
            "|composition_uid": "3951c997-ab33-4a5f-b463-6fef8a06fd63::example::1",
            "|path": "/content[at0001]",
            "|activity_id": "/activities[at0002]",
        },
        {
            "_type": "INSTRUCTION_DETAILS",
            "instruction_id": {
                "_type": "LOCATABLE_REF",
                "id": {
                    "_type": "OBJECT_VERSION_ID",
                    "value": "3951c997-ab33-4a5f-b463-6fef8a06fd63::example::1",
                },
                "namespace": "local",
                "type": "COMPOSITION",
                "path": "/content[at0001]",
            },
            "activity_id": "/activities[at0002]",
        },
        "InstructionDetails",
    ),
]


@pytest.mark.parametrize(
    "kind,wire,canonical,schema", LEAVES, ids=[x[0] for x in LEAVES]
)
def test_metadata_mappings_roundtrip_with_independent_canonical_oracle(
    kind, wire, canonical, schema
):
    node = Node(kind, "", "")
    actual = decode_leaf(node, wire, "value")
    assert actual == canonical
    validate_rm(actual, schema)
    encoded = encode_leaf(node, actual, "value")
    assert "|raw" not in str(encoded)
    assert decode_leaf(node, encoded, "value") == canonical
    with pytest.raises(SimplifiedFormatError):
        decode_leaf(node, {**wire, "|unexpected": "x"}, "value")


@pytest.mark.parametrize("format", ["STRUCTURED", "FLAT"])
def test_element_uid_links_and_feeder_audit_preserve_authored_value(format):
    codec = SimplifiedCompositionCodec.from_opt(datatype_template())
    case = next(c for c in datatype_cases() if c["rmType"] == "DV_COUNT")
    wire = {
        **case["input"],
        "_uid": ["d3e674f2-42e6-4f6d-9a46-a1248735905d"],
        "_link": [LEAVES[1][1]],
        "_feeder_audit": [LEAVES[3][1]],
    }
    payload = datatype_payload(case, wire)
    if format == "FLAT":
        payload = structured_to_flat(payload, codec.template)
    actual = codec.decode(payload, format=format)
    validate_rm(actual, "Composition")
    element = actual["content"][0]["data"]["items"][0]
    assert element["value"] == case["canonical"]
    assert element["uid"] == {
        "_type": "HIER_OBJECT_ID",
        "value": "d3e674f2-42e6-4f6d-9a46-a1248735905d",
    }
    assert element["links"] == [LEAVES[1][2]]
    assert element["feeder_audit"] == LEAVES[3][2]
    assert codec.decode(codec.encode(actual, format=format), format=format) == actual


@pytest.mark.parametrize("format", ["STRUCTURED", "FLAT"])
def test_null_flavour_is_a_value_absence_not_an_empty_placeholder(format):
    # The template explicitly permits absence of ELEMENT.value; do not relax required OPT attributes.
    xml = ET.fromstring(datatype_template())
    for element in xml.iter():
        if element.findtext("o:rm_type_name", namespaces=NS) == "ELEMENT":
            for attr in element.findall("o:attributes", NS):
                if attr.findtext("o:rm_attribute_name", namespaces=NS) == "value":
                    attr.find("o:existence/o:lower", NS).text = "0"
    codec = SimplifiedCompositionCodec.from_opt(ET.tostring(xml, encoding="unicode"))
    case = next(c for c in datatype_cases() if c["rmType"] == "DV_COUNT")
    wire = {
        "_null_flavour": [
            {"|code": "253", "|value": "unknown", "|terminology": "openehr"}
        ],
        "_null_reason": ["Not measured"],
    }
    payload = datatype_payload(case, wire)
    if format == "FLAT":
        payload = structured_to_flat(payload, codec.template)
    actual = codec.decode(payload, format=format)
    validate_rm(actual, "Composition")
    element = actual["content"][0]["data"]["items"][0]
    assert "value" not in element
    assert element["null_flavour"]["defining_code"]["code_string"] == "253"
    assert element["null_reason"] == {"_type": "DV_TEXT", "value": "Not measured"}
    assert codec.decode(codec.encode(actual, format=format), format=format) == actual
    with pytest.raises(SimplifiedFormatError):
        codec.decode(datatype_payload(case, {**wire, "|magnitude": 0}))


@pytest.mark.parametrize(
    "metadata",
    [
        {"_uid": ["d3e674f2-42e6-4f6d-9a46-a1248735905d"]},
        {"_null_reason": ["Not measured"]},
    ],
)
def test_empty_element_does_not_silently_discard_metadata(metadata):
    codec = SimplifiedCompositionCodec.from_opt(datatype_template())
    case = next(c for c in datatype_cases() if c["rmType"] == "DV_COUNT")
    with pytest.raises(SimplifiedFormatError):
        codec.decode(datatype_payload(case, metadata))


@pytest.mark.parametrize(
    "kind,wire,canonical,schema", LEAVES, ids=[x[0] for x in LEAVES]
)
def test_incomplete_metadata_is_rejected(kind, wire, canonical, schema):
    with pytest.raises((SimplifiedFormatError, HTTPException)):
        actual = decode_leaf(Node(kind, "", ""), {}, "value")
        validate_rm(actual, schema)
