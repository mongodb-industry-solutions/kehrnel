"""Stored representations must remain readable after stricter write validation."""
from copy import deepcopy
from datetime import datetime, timezone
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import pytest
from fastapi import FastAPI, HTTPException
from fastapi.testclient import TestClient

from kehrnel.api.domains.openehr.composition import routes, serialization
from kehrnel.api.domains.openehr.composition.models import Composition
from kehrnel.engine.domains.openehr.simplified import SimplifiedCompositionCodec, SimplifiedFormatError, STRUCTURED, FLAT
from kehrnel.engine.domains.openehr.testing.structured import datatype_cases, datatype_expected, datatype_template


@pytest.fixture
def stored():
    case = next(c for c in datatype_cases() if c["rmType"] == "DV_IDENTIFIER")
    value = datatype_expected(case)
    value["uid"] = {"_type": "OBJECT_VERSION_ID", "value": "record::example::1"}
    value["content"][0]["data"]["items"][0]["value"]["id"] = ""
    return value


@pytest.fixture
def codec():
    return SimplifiedCompositionCodec.from_opt(datatype_template())


@pytest.mark.parametrize("route", ["composition", "composition-unflatten"])
@pytest.mark.parametrize("media", ["application/json", STRUCTURED, FLAT])
def test_http_read_preserves_stored_empty_identifier(codec, stored, monkeypatch, route, media):
    before = deepcopy(stored)
    validate = Mock(side_effect=AssertionError("GET must not revalidate stored data"))
    encode = Mock(wraps=codec.encode)
    monkeypatch.setattr(codec, "validate", validate)
    monkeypatch.setattr(codec, "encode", encode)
    metadata = {"template_source_digest": codec.template.source_digest,
                "context": {"tags": [{"tag": "origin", "value": "prior-release"}]}}
    app = FastAPI()
    app.include_router(routes.router, prefix="/v1")
    app.dependency_overrides[routes.get_mongodb_ehr_db] = lambda: object()
    app.dependency_overrides[routes.get_composition_config] = lambda: SimpleNamespace()
    app.dependency_overrides[routes.get_unflattener] = lambda: object()
    async def retrieve(**kwargs):
        return Composition(uid="record::example::1", data=stored,
                           time_created=datetime(2026, 1, 1, tzinfo=timezone.utc),
                           source_metadata=deepcopy(metadata))
    monkeypatch.setattr(routes, "retrieve_composition", retrieve)
    monkeypatch.setattr(routes, "retrieve_and_unflatten_composition", retrieve)
    monkeypatch.setattr(serialization, "load_codec", AsyncMock(return_value=codec))
    with TestClient(app) as http:
        response = http.get(f"/v1/ehr/example/{route}/record::example::1", headers={"Accept": media})
    assert response.status_code == 200, response.text
    assert response.headers["content-type"].startswith(media)
    assert response.headers["etag"] == '\"record::example::1\"'
    assert response.headers["last-modified"] == "Thu, 01 Jan 2026 00:00:00 GMT"
    assert response.headers["location"].endswith("/record::example::1")
    assert response.headers["vary"] == "Accept"
    body = response.json()
    if media == "application/json":
        assert body == stored
    elif media == STRUCTURED:
        identifier = body["structured_contract"]["values"][0]["dv_identifier"][0]
        assert identifier == {"": "", "|issuer": "example-registry", "|assigner": "example-service", "|type": "local-id"}
        assert body["ctx"] == metadata["context"]
    else:
        assert body["structured_contract/values/dv_identifier"] == ""
        assert body["structured_contract/values/dv_identifier|issuer"] == "example-registry"
        assert body["ctx/tags"] == metadata["context"]["tags"]
    assert stored == before
    validate.assert_not_called()
    assert encode.call_count == (0 if media == "application/json" else 1)


@pytest.mark.parametrize("format", ["STRUCTURED", "FLAT"])
def test_direct_conversion_remains_strict(codec, stored, format):
    with pytest.raises(SimplifiedFormatError, match="id_not_empty"):
        codec.encode(stored, format=format)


@pytest.mark.asyncio
async def test_invalid_canonical_write_and_response_preflight_remain_strict(codec, stored, monkeypatch):
    monkeypatch.setattr(serialization, "load_codec", AsyncMock(return_value=codec))
    with pytest.raises(HTTPException) as error:
        await serialization.canonicalize(stored, db=object())
    assert error.value.status_code == 422
    with pytest.raises(HTTPException) as error:
        await serialization.prepare_representation(object(), stored, "STRUCTURED")
    assert error.value.status_code == 422


@pytest.mark.parametrize("failure", ["template", "provenance", "root", "size"])
def test_stored_read_keeps_identity_provenance_and_resource_limits(codec, stored, monkeypatch, failure):
    metadata = None
    if failure == "template":
        stored["archetype_details"]["template_id"]["value"] = "Other.template"
    elif failure == "provenance":
        metadata = {"template_source_digest": "different-revision"}
    elif failure == "root":
        stored["_type"] = "EHR_STATUS"
    else:
        from kehrnel.engine.domains.openehr.simplified import codec as module
        monkeypatch.setattr(module, "MAX_ITEMS", 1)
    with pytest.raises(SimplifiedFormatError):
        codec.encode(stored, validate=False, metadata=metadata)


def test_stored_read_does_not_apply_current_opt_constraints(codec, stored):
    stored["content"][0]["data"]["items"][0]["value"]["id"] = "existing-id"
    stored["category"]["defining_code"]["code_string"] = "431"
    assert codec.encode(stored, validate=False)["structured_contract"]["category"] == [
        {"|code": "431", "|terminology": "openehr", "|value": "event"}]
    with pytest.raises(SimplifiedFormatError):
        codec.encode(stored)
