"""Simplified form placeholders must still produce valid canonical RM JSON."""
from copy import deepcopy

import pytest
from fastapi import HTTPException
from jsonschema import FormatChecker

from kehrnel.api.domains.openehr.composition import serialization
from kehrnel.api.domains.openehr.validation import schema_validator, validate_rm
from kehrnel.engine.domains.openehr.simplified import SimplifiedCompositionCodec, SimplifiedFormatError
from kehrnel.engine.domains.openehr.simplified.codec import structured_to_flat
from kehrnel.engine.domains.openehr.simplified.datatypes import decode_leaf
from kehrnel.engine.domains.openehr.simplified.template import Node
from tests.unit.test_openehr_simplified_formats import fixture_opt, structured, _events


def placeholder_payload(payload):
    payload = deepcopy(payload)
    payload["vitals_test"]["physiological_measurements"][0]["blood_pressure"][0]["any_event"] = [{
        "systolic": [{"|magnitude": None, "|unit": "mm[Hg]"}],
        "diastolic": [{"|unit": "mm[Hg]"}],
        "time": [{"|value": "2026-12-21T18:04:44.123456+05:30"}],
    }]
    payload["vitals_test"]["context"] = [{
        "start_time": [{"|value": "2026-12-23T00:00:00+05:30"}],
        "health_care_facility": {
            "|name": "Example clinic", "|id": "ORG-12345",
            "|id_scheme": "ISO_OID", "|id_namespace": "example-authority",
        },
    }]
    return payload


@pytest.mark.asyncio
@pytest.mark.parametrize("format", ["STRUCTURED", "FLAT"])
async def test_complete_placeholder_payload_passes_rm_opt_and_roundtrips(monkeypatch, structured, format):
    codec = SimplifiedCompositionCodec.from_opt(fixture_opt(require_measurement=False))
    async def load(*args):
        return codec
    monkeypatch.setattr(serialization, "load_codec", load)
    payload = placeholder_payload(structured)
    wire = structured_to_flat(payload, codec.template) if format == "FLAT" else payload
    model = await serialization.canonicalize(wire, db=object(), format=format, template_id="Vitals.test")
    canonical = model.content
    event = _events(canonical)[0]
    assert event["time"]["value"] == "2026-12-21T18:04:44.123456+05:30"
    assert event["data"]["_type"] == "ITEM_TREE"
    assert event["data"]["archetype_node_id"] == "at0003"
    assert "items" not in event["data"]
    assert canonical["context"]["start_time"]["value"] == "2026-12-23T00:00:00+05:30"
    assert canonical["context"]["health_care_facility"] == {
        "_type": "PARTY_IDENTIFIED", "name": "Example clinic",
        "external_ref": {"_type": "PARTY_REF", "id": {"_type": "GENERIC_ID", "value": "ORG-12345", "scheme": "ISO_OID"}, "namespace": "example-authority", "type": "PARTY"},
    }
    encoded = codec.encode(canonical, format=format)
    assert codec.decode(encoded, format=format) == canonical
    validate_rm(canonical, "Composition")


@pytest.mark.asyncio
async def test_empty_event_cannot_bypass_required_opt_measurement(monkeypatch, structured):
    codec = SimplifiedCompositionCodec.from_opt(fixture_opt())
    async def load(*args):
        return codec
    monkeypatch.setattr(serialization, "load_codec", load)
    with pytest.raises(HTTPException) as failure:
        await serialization.canonicalize(placeholder_payload(structured), db=object(), format="STRUCTURED", template_id="Vitals.test")
    assert failure.value.status_code == 422
    assert failure.value.detail["code"] == "OPENEHR_TEMPLATE_VALIDATION_FAILED"


def party(value):
    return decode_leaf(Node("PARTY_PROXY", "health_care_facility", "health_care_facility"), value, "facility")


@pytest.mark.parametrize("identifier,scheme", [
    ("b52b9408-7048-4ec8-94bd-831fb0727e67", "UUID"),
    ("b52b9408-7048-4ec8-94bd-831fb0727e67", ""),
])
def test_uuid_party_reference_satisfies_format_aware_official_contract(identifier, scheme):
    result = party({"|name": "Example clinic", "|id": identifier, "|id_scheme": scheme, "|id_namespace": "registry"})
    assert result["external_ref"] == {
        "_type": "PARTY_REF", "id": {"_type": "HIER_OBJECT_ID", "value": identifier},
        "namespace": "registry", "type": "PARTY",
    }
    validate_rm(result, "UPartyProxy")
    schema_validator("UPartyProxy").evolve(format_checker=FormatChecker()).validate(result)


def test_business_and_explicit_identifiers_are_both_preserved():
    result = party({"|name": "Example clinic", "|id": "ORG-12345", "|id_scheme": "regional-code", "|id_namespace": "regional-registry",
                    "_identifier": [{"|id": "secondary", "|issuer": "another-registry", "|type": "hospital"}]})
    assert result["identifiers"] == [
        {"_type": "DV_IDENTIFIER", "id": "secondary", "issuer": "another-registry", "type": "hospital"},
    ]
    assert result["external_ref"] == {"_type": "PARTY_REF", "id": {"_type": "GENERIC_ID", "value": "ORG-12345", "scheme": "regional-code"}, "namespace": "regional-registry", "type": "PARTY"}
    validate_rm(result, "UPartyProxy")
    schema_validator("UPartyProxy").evolve(format_checker=FormatChecker()).validate(result)


@pytest.mark.parametrize("fields", [
    {"|id": "b52b9408-7048-4ec8-94bd-831fb0727e67", "|type": "ANY"},
    {"|id": "b52b9408-7048-4ec8-94bd-831fb0727e67", "|type": []},
    {"|id": "ORG-12345", "|type": "ORGANISATION"},
    {"|id_namespace": "registry"},
    {"|id": ""},
])
def test_invalid_or_ambiguous_party_fields_fail_explicitly(fields):
    with pytest.raises(SimplifiedFormatError):
        party({"|name": "Example clinic", **fields})


@pytest.mark.parametrize("identifier,scheme", [
    ("2.16.840.1.113883.2.1", "ISO_OID"),
    ("records.example.org", "INTERNET_ID"),
    ("b52b9408-7048-4ec8-94bd-831fb0727e67::extension", "UUID"),
    ("b52b9408-7048-4ec8-94bd-831fb0727e67", "regional-code"),
])
def test_other_party_ids_are_preserved_without_violating_uuid_format(identifier, scheme):
    result = party({"|name": "Example clinic", "|id": identifier,
                    "|id_scheme": scheme, "|id_namespace": "registry"})
    assert "identifiers" not in result
    assert result["external_ref"] == {
        "_type": "PARTY_REF", "id": {"_type": "GENERIC_ID", "value": identifier, "scheme": scheme},
        "namespace": "registry", "type": "PARTY",
    }
    validate_rm(result, "UPartyProxy")
    schema_validator("UPartyProxy").evolve(format_checker=FormatChecker()).validate(result)


@pytest.mark.asyncio
@pytest.mark.parametrize("format", ["STRUCTURED", "FLAT"])
async def test_party_identifier_aliases_in_body_and_context_preserve_values(monkeypatch, structured, format):
    codec = SimplifiedCompositionCodec.from_opt(fixture_opt())

    async def load(*args):
        return codec

    monkeypatch.setattr(serialization, "load_codec", load)
    composer = {
        "|name": "Example User",
        "_identifier": [
            {"|id": "example-user", "|id_scheme": "USER_ID", "|type": "USER_ID", "|id_namespace": "APP_USER", "|assigner": "registration-service"},
            {"|id": "user@example.invalid", "|type": "EMAIL"},
        ],
    }
    structured.pop("ctx/composer_name")
    structured["vitals_test"]["composer"] = deepcopy(composer)
    structured["ctx"] = {"composer": deepcopy(composer)}
    original = deepcopy(structured)
    if format == "FLAT":
        wire = structured_to_flat({k: v for k, v in structured.items() if k != "ctx"}, codec.template)
        wire["ctx/composer"] = deepcopy(composer)
    else:
        wire = structured
    model = await serialization.canonicalize(wire, db=object(), format=format, template_id="Vitals.test")
    canonical = model.content
    assert canonical["composer"]["identifiers"] == [
        {"_type": "DV_IDENTIFIER", "id": "example-user", "type": "USER_ID", "issuer": "APP_USER", "assigner": "registration-service"},
        {"_type": "DV_IDENTIFIER", "id": "user@example.invalid", "type": "EMAIL"},
    ]
    assert structured == original
    validate_rm(canonical, "Composition")
    encoded = codec.encode(canonical, format=format)
    assert codec.decode(encoded, format=format) == canonical


@pytest.mark.parametrize("attrs,expected", [
    ({"|id_scheme": "USER_ID", "|id_namespace": "APP_USER"}, {"type": "USER_ID", "issuer": "APP_USER"}),
    ({"id_scheme": "USER_ID", "type": "USER_ID", "id_namespace": "APP_USER", "issuer": "APP_USER"}, {"type": "USER_ID", "issuer": "APP_USER"}),
])
def test_party_identifier_aliases_are_optional_and_accept_equal_canonical_values(attrs, expected):
    result = party({"_identifier": [{"|id": "example-user", **attrs}]})
    assert result["identifiers"] == [{"_type": "DV_IDENTIFIER", "id": "example-user", **expected}]


@pytest.mark.parametrize("attrs", [
    {"|id_scheme": "USER_ID", "|type": "OTHER_ID"},
    {"|id_namespace": "APP_USER", "|issuer": "another-issuer"},
    {"|id_scheme": None},
    {"|id_namespace": []},
    {"|id_scheme": "USER_ID", "|unknown": "must not disappear"},
    {"id_scheme": "USER_ID", "|id_scheme": "USER_ID"},
])
def test_party_identifier_alias_conflicts_and_invalid_attributes_fail_explicitly(attrs):
    with pytest.raises(SimplifiedFormatError) as failure:
        party({"_identifier": [{"|id": "example-user", **attrs}]})
    assert "_identifier:0" in str(failure.value)


def test_identifier_aliases_do_not_weaken_standalone_dv_identifier_validation():
    with pytest.raises(SimplifiedFormatError, match="Unknown value attributes"):
        decode_leaf(Node("DV_IDENTIFIER", "identifier", "identifier"),
                    {"|id": "example-user", "|id_scheme": "USER_ID"}, "identifier")


def test_conflicting_context_identifier_is_rejected_even_with_explicit_composer(structured):
    codec = SimplifiedCompositionCodec.from_opt(fixture_opt())
    structured.pop("ctx/composer_name")
    structured["vitals_test"]["composer"] = {"|name": "Example User"}
    structured["ctx"] = {"composer": {"_identifier": [
        {"|id": "example-user", "|id_scheme": "USER_ID", "|type": "OTHER_ID"},
    ]}}
    with pytest.raises(SimplifiedFormatError, match="Conflicting identifier attributes") as failure:
        codec.decode(structured, format="STRUCTURED")
    assert "ctx/composer/_identifier:0" in str(failure.value)
