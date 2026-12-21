from copy import deepcopy
import json
from pathlib import Path
from unittest.mock import AsyncMock

from fastapi import HTTPException
import pytest

from kehrnel.api.domains.openehr.composition import serialization
from kehrnel.api.domains.openehr.inline_tags import parse_tag_header, format_tag_header
from kehrnel.api.domains.openehr.validation import validate_rm
from kehrnel.engine.domains.openehr.simplified import SimplifiedCompositionCodec

FIXTURES = Path(__file__).parents[1] / "fixtures/openehr_rest"


def payload():
    return json.loads((FIXTURES / "composition.json").read_text())


@pytest.mark.parametrize(
    "field",
    ["name", "archetype_node_id", "language", "territory", "category", "composer"],
)
def test_required_composition_fields(field):
    value = payload()
    del value[field]
    with pytest.raises(HTTPException) as err:
        validate_rm(value, "Composition")
    assert err.value.status_code == 422
    assert err.value.detail["code"] == "OPENEHR_RM_VALIDATION_FAILED"


@pytest.mark.asyncio
async def test_unregistered_canonical_template_is_semantic_error(monkeypatch):
    monkeypatch.setattr(
        serialization,
        "load_codec",
        AsyncMock(side_effect=HTTPException(404, "missing")),
    )
    with pytest.raises(HTTPException) as err:
        await serialization.canonicalize(payload(), db=object())
    assert err.value.status_code == 422


@pytest.mark.asyncio
async def test_canonical_opt_constraints_cannot_be_bypassed(monkeypatch):
    codec = SimplifiedCompositionCodec.from_opt((FIXTURES / "vitals.opt").read_text())
    monkeypatch.setattr(serialization, "load_codec", AsyncMock(return_value=codec))
    value = payload()
    value["category"]["defining_code"]["code_string"] = "431"
    with pytest.raises(HTTPException) as err:
        await serialization.canonicalize(value, db=object())
    assert err.value.status_code == 422


@pytest.mark.asyncio
async def test_unambiguous_root_type_can_be_omitted(monkeypatch):
    codec = SimplifiedCompositionCodec.from_opt((FIXTURES / "vitals.opt").read_text())
    monkeypatch.setattr(serialization, "load_codec", AsyncMock(return_value=codec))
    value = payload()
    del value["_type"]
    before = deepcopy(value)
    model = await serialization.canonicalize(value, db=object())
    assert model.content["_type"] == "COMPOSITION"
    assert value == before


@pytest.mark.asyncio
async def test_unambiguous_history_type_can_be_omitted(monkeypatch):
    codec = SimplifiedCompositionCodec.from_opt((FIXTURES / "vitals.opt").read_text())
    monkeypatch.setattr(serialization, "load_codec", AsyncMock(return_value=codec))
    value = payload()
    history = value["content"][0]["items"][0]["data"]
    del history["_type"]
    before = deepcopy(value)
    model = await serialization.canonicalize(value, db=object())
    assert model.content == before
    assert value == before


@pytest.mark.asyncio
@pytest.mark.parametrize("event_type", ["POINT_EVENT", "INTERVAL_EVENT"])
async def test_abstract_event_accepts_concrete_subtypes(monkeypatch, event_type):
    opt = (FIXTURES / "vitals.opt").read_text().replace("POINT_EVENT", "EVENT")
    codec = SimplifiedCompositionCodec.from_opt(opt)
    monkeypatch.setattr(serialization, "load_codec", AsyncMock(return_value=codec))
    value = payload()
    event = value["content"][0]["items"][0]["data"]["events"][0]
    event["_type"] = event_type
    if event_type == "INTERVAL_EVENT":
        event["width"] = {"_type": "DV_DURATION", "value": "PT1H"}
        event["math_function"] = {
            "_type": "DV_CODED_TEXT",
            "value": "mean",
            "defining_code": {
                "terminology_id": {"value": "openehr"},
                "code_string": "146",
            },
        }
    model = await serialization.canonicalize(value, db=object())
    assert model.content == value


@pytest.mark.asyncio
async def test_explicit_incompatible_history_type_is_rejected(monkeypatch):
    codec = SimplifiedCompositionCodec.from_opt((FIXTURES / "vitals.opt").read_text())
    monkeypatch.setattr(serialization, "load_codec", AsyncMock(return_value=codec))
    value = payload()
    value["content"][0]["items"][0]["data"]["_type"] = "ITEM_TREE"
    with pytest.raises(HTTPException) as error:
        await serialization.canonicalize(value, db=object())
    assert error.value.status_code == 422


def test_inline_tag_quoted_delimiters_and_empty_replacement():
    tags = [
        {
            "key": "review",
            "value": 'a,b;c\\d"e',
            "target_path": "/context/start_time/value",
        }
    ]
    assert parse_tag_header(format_tag_header(tags)) == tags
    assert parse_tag_header("") == []


@pytest.mark.parametrize(
    "value",
    [
        'key="a";key="a"',
        'key="a",key="b"',
        'value="x"',
        'key="a";',
        'key="a",',
        'key="a",bad="x"',
    ],
)
def test_malformed_inline_tags_are_rejected(value):
    with pytest.raises(HTTPException) as err:
        parse_tag_header(value)
    assert err.value.status_code == 400


def test_bson_temporal_precision_and_wire_round_trip():
    from datetime import datetime, timezone
    from kehrnel.engine.domains.openehr.temporal import to_bson, from_bson

    value = {"_type": "DV_DATE_TIME", "value": "2026-10-14T09:20:10.904016839+05:30"}
    stored = to_bson(value)
    assert stored["value"] == datetime(
        2026, 10, 14, 3, 50, 10, 904000, tzinfo=timezone.utc
    )
    assert from_bson(stored) == value
    for rm, raw in [
        ("DV_DATE", "2026"),
        ("DV_DATE", "2026-10"),
        ("DV_TIME", "09:20:10"),
        ("DV_DURATION", "P1M"),
        ("DV_DATE_TIME", "2026-10-14T09:20:10"),
    ]:
        original = {"_type": rm, "value": raw}
        assert to_bson(original) == original
    assert (
        to_bson({"_type": "DV_TEXT", "value": value["value"]})["value"]
        == value["value"]
    )


def test_canonical_client_cannot_inject_storage_metadata():
    value = payload()
    value["context"]["start_time"]["_rps_original_value"] = "spoofed"
    with pytest.raises(HTTPException):
        validate_rm(value, "Composition")


def test_aql_object_exports_restore_temporal_values_without_storage_markers():
    from datetime import datetime, timezone
    from kehrnel.api.domains.openehr.aql.service import _convert_datetime_objects
    from kehrnel.engine.domains.openehr.temporal import to_bson

    value = {"_type": "DV_DATE_TIME", "value": "2026-10-14T09:20:10.904016839+05:30"}
    row = {"clinical_time": to_bson(value), "instant": datetime(2026, 1, 1)}
    restored = _convert_datetime_objects(row)
    assert restored["clinical_time"] == value
    assert restored["instant"] == "2026-01-01T00:00:00+00:00"


@pytest.mark.parametrize(
    "kind,value",
    [
        ("DV_DATE", "2026"),
        ("DV_DATE", "202610"),
        ("DV_DATE_TIME", "2026-10"),
        ("DV_TIME", "09:20:10+05:30"),
        ("DV_DURATION", "P1M"),
    ],
)
def test_temporal_validation_preserves_partial_and_noninstant_meaning(kind, value):
    from kehrnel.engine.domains.openehr.temporal import valid_temporal_value

    assert valid_temporal_value(kind, value)


@pytest.mark.asyncio
async def test_validation_receipt_cannot_hide_mutation_or_cross_database_reuse(
    monkeypatch,
):
    codec = SimplifiedCompositionCodec.from_opt((FIXTURES / "vitals.opt").read_text())
    loader = AsyncMock(return_value=codec)
    monkeypatch.setattr(serialization, "load_codec", loader)
    database = object()
    model = await serialization.canonicalize(payload(), db=database)
    del model.content["language"]
    with pytest.raises(HTTPException):
        await serialization.validate_composition_model(model, database)
    model = await serialization.canonicalize(payload(), db=database)
    loader.side_effect = HTTPException(404, "missing")
    with pytest.raises(HTTPException):
        await serialization.validate_composition_model(model, object())


@pytest.mark.parametrize("kind", [[], ["DV_DATE_TIME"], {"type": "DV_DATE_TIME"}])
def test_malformed_type_discriminators_are_validation_errors(kind):
    value = payload()
    value["context"]["start_time"]["_type"] = kind
    with pytest.raises(HTTPException) as error:
        validate_rm(value, "Composition")
    assert error.value.status_code == 422
