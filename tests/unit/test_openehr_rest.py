"""Public REST contracts and clinical timestamp preservation."""

from copy import deepcopy
from pathlib import Path
from unittest.mock import AsyncMock
from datetime import datetime, timezone
from types import SimpleNamespace
import json

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient
from starlette.requests import Request
from kehrnel.api.domains.openehr import rest
from kehrnel.api.bridge.app.core import database


def request(headers=None, query=""):
    return Request(
        {
            "type": "http",
            "method": "GET",
            "path": "/ehr",
            "query_string": query.encode(),
            "headers": [
                (k.lower().encode(), v.encode()) for k, v in (headers or {}).items()
            ],
        }
    )


def test_environment_selection_is_stateless_and_scope_checked(monkeypatch):
    monkeypatch.setenv("KEHRNEL_AUTH_ENABLED", "true")
    monkeypatch.setenv("KEHRNEL_DEFAULT_ENV_ID", "global-default")
    monkeypatch.setenv(
        "KEHRNEL_API_KEY_ENV_SCOPES", json.dumps({"one": ["a"], "many": ["a", "b"]})
    )
    first = request({"X-API-Key": "one"})
    assert database._extract_env_id(first) == "a"
    assert database._is_env_access_allowed(first, "a")
    override = request({"X-API-Key": "one", "X-Active-Env": "b"}, "env_id=a")
    assert database._extract_env_id(override) == "b"
    assert not database._is_env_access_allowed(override, "b")
    ambiguous = request({"X-API-Key": "many"})
    # Multi-tenant (a scope policy is set): an unnamed request never lands in the
    # shared default environment.
    assert database._extract_env_id(ambiguous) is None
    assert not database._is_env_access_allowed(ambiguous, "global-default")
    monkeypatch.setenv("KEHRNEL_SINGLE_TENANT", "true")
    assert database._extract_env_id(ambiguous) == "global-default"
    monkeypatch.delenv("KEHRNEL_SINGLE_TENANT")
    assert database._extract_env_id(request({"X-API-Key": "one"})) == "a"
    assert database._extract_env_id(request(query="env=legacy")) == "legacy"


def test_configurable_prefix_and_editable_environment_schema(monkeypatch):
    monkeypatch.setenv("KEHRNEL_OPENEHR_BASE_PATH", "/clinical/rest/v1")
    app = FastAPI()
    app.include_router(rest.build_rest_router())
    spec = app.openapi()
    operation = spec["paths"]["/clinical/rest/v1/ehr/{ehr_id}/composition"]["post"]
    parameters = {p["name"]: p for p in operation["parameters"]}
    for name in ("env_id", "X-Active-Env"):
        assert parameters[name]["schema"]["type"] == "string"
        assert not parameters[name]["required"]
        assert not parameters[name]["schema"].get("readOnly")
    assert "/clinical/rest/v1/query/aql" in spec["paths"]


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "timestamp", ["2026-12-17T00:00:00+05:30", "2026-10-14T09:20:10.904016839Z"]
)
async def test_creation_preserves_clinical_time_and_uses_separate_audit_time(
    monkeypatch, timestamp
):
    from kehrnel.api.domains.openehr.composition import service
    from kehrnel.api.domains.openehr.composition.models import CompositionCreate

    captured = {}

    async def find(*args):
        return {"_id": {"value": "ehr-1"}}

    async def insert(**kwargs):
        captured.update(kwargs)

    class Flattener:
        def transform_composition(self, raw):
            captured["raw"] = deepcopy(raw)
            return {"cn": []}, None

    monkeypatch.setattr(service, "find_ehr_by_id", find)
    monkeypatch.setattr(
        service, "insert_composition_contribution_and_update_ehr", insert
    )
    monkeypatch.setenv("KEHRNEL_OPENEHR_SYSTEM_ID", "cdr.example.org")
    from kehrnel.api.domains.openehr.composition import serialization
    from kehrnel.engine.domains.openehr.simplified import SimplifiedCompositionCodec

    fixtures = Path(__file__).parents[1] / "fixtures/openehr_rest"
    codec = SimplifiedCompositionCodec.from_opt((fixtures / "vitals.opt").read_text())
    monkeypatch.setattr(serialization, "load_codec", AsyncMock(return_value=codec))
    payload = json.loads((fixtures / "composition.json").read_text())
    payload["context"]["start_time"]["value"] = timestamp
    original = deepcopy(payload)
    before = datetime.now(timezone.utc)
    created = await service.add_composition(
        "ehr-1",
        CompositionCreate.model_validate(payload),
        object(),
        SimpleNamespace(),
        Flattener(),
    )
    assert created.data["context"] == original["context"]
    assert created.data["content"] == original["content"]
    assert payload == original
    assert "::cdr.example.org::1" in created.uid
    assert (
        captured["composition_doc"]["data"]["context"]["start_time"]["value"]
        == timestamp
    )
    assert captured["contribution_doc"]["audit"]["time_committed"] >= before
    assert (
        captured["raw"]["canonicalJSON"]["context"]["start_time"]["value"] == timestamp
    )


@pytest.mark.parametrize(
    "path",
    [
        "/docs/cdr",
        "/guide/cdr",
        "/openapi/cdr",
        "/openapi",
        "/strategies",
        "/strategies/example/assets",
        "/redoc/cdr",
        "/health",
        "/",
        "relative",
        "/cdr?env=x",
    ],
)
def test_rejects_ambiguous_or_public_base_paths(monkeypatch, path):
    monkeypatch.setenv("KEHRNEL_OPENEHR_BASE_PATH", path)
    with pytest.raises(ValueError):
        rest.base_path()


def test_custom_rest_prefix_uses_api_key_authentication(monkeypatch):
    from kehrnel.api.app import APIKeyAuthMiddleware

    monkeypatch.setenv("KEHRNEL_AUTH_ENABLED", "true")
    monkeypatch.setenv("KEHRNEL_API_KEYS", "example-key")
    monkeypatch.setenv("KEHRNEL_OPENEHR_BASE_PATH", "/clinical/rest/v1")
    app = FastAPI()
    app.add_middleware(APIKeyAuthMiddleware)
    app.include_router(rest.build_rest_router())
    http = TestClient(app)
    assert http.get("/clinical/rest/v1/ehr/example").status_code == 401


def test_bson_datetimes_in_query_results_have_an_explicit_timezone():
    from kehrnel.api.domains.openehr.aql.service import _convert_datetime_objects

    assert _convert_datetime_objects(datetime(2026, 1, 2, 3, 4, 5)).endswith("+00:00")


EHR_REST_OPERATIONS = [
    ("POST", "/ehr"),
    ("GET", "/ehr"),
    ("PUT", "/ehr/{ehr_id}"),
    ("GET", "/ehr/{ehr_id}"),
    ("GET", "/ehr/{ehr_id}/ehr_status/{version_uid}"),
    ("GET", "/ehr/{ehr_id}/ehr_status"),
    ("PUT", "/ehr/{ehr_id}/ehr_status"),
    ("GET", "/ehr/{ehr_id}/versioned_ehr_status"),
    ("GET", "/ehr/{ehr_id}/versioned_ehr_status/revision_history"),
    ("GET", "/ehr/{ehr_id}/versioned_ehr_status/version"),
    ("GET", "/ehr/{ehr_id}/versioned_ehr_status/version/{version_uid}"),
    ("POST", "/ehr/{ehr_id}/composition"),
    ("GET", "/ehr/{ehr_id}/composition/{uid_based_id}"),
    ("PUT", "/ehr/{ehr_id}/composition/{uid_based_id}"),
    ("DELETE", "/ehr/{ehr_id}/composition/{uid_based_id}"),
    ("GET", "/ehr/{ehr_id}/versioned_composition/{versioned_object_uid}"),
    (
        "GET",
        "/ehr/{ehr_id}/versioned_composition/{versioned_object_uid}/revision_history",
    ),
    ("GET", "/ehr/{ehr_id}/versioned_composition/{versioned_object_uid}/version"),
    (
        "GET",
        "/ehr/{ehr_id}/versioned_composition/{versioned_object_uid}/version/{version_uid}",
    ),
    ("POST", "/ehr/{ehr_id}/directory"),
    ("PUT", "/ehr/{ehr_id}/directory"),
    ("DELETE", "/ehr/{ehr_id}/directory"),
    ("GET", "/ehr/{ehr_id}/directory"),
    ("GET", "/ehr/{ehr_id}/directory/{version_uid}"),
    ("POST", "/ehr/{ehr_id}/contribution"),
    ("GET", "/ehr/{ehr_id}/contribution/{contribution_uid}"),
    ("GET", "/ehr/{ehr_id}/tags"),
    ("GET", "/ehr/{ehr_id}/composition/{uid_based_id}/tags"),
    ("PUT", "/ehr/{ehr_id}/composition/{uid_based_id}/tags"),
    ("DELETE", "/ehr/{ehr_id}/composition/{uid_based_id}/tags/{key}"),
    ("GET", "/ehr/{ehr_id}/ehr_status/{uid_based_id}/tags"),
    ("PUT", "/ehr/{ehr_id}/ehr_status/{uid_based_id}/tags"),
    ("DELETE", "/ehr/{ehr_id}/ehr_status/{uid_based_id}/tags/{key}"),
]


def test_all_published_ehr_rest_methods_and_relative_urls_are_present():
    import re

    app = FastAPI()
    app.include_router(rest.build_rest_router())
    normalize = lambda p: re.sub(r"\{[^}]+\}", "{}", p)
    actual = {
        (method.upper(), normalize(path.removeprefix("/openehr/v1")))
        for path, value in app.openapi()["paths"].items()
        for method in value
        if method in {"get", "post", "put", "delete", "patch"}
    }
    assert {(method, normalize(path)) for method, path in EHR_REST_OPERATIONS} <= actual
