"""Request context: environment, slot and data store from the request."""
import json

import pytest
from fastapi import HTTPException
from starlette.requests import Request

from kehrnel.api.core import request_context as rc
from kehrnel.engine.core import request_scope


def _request(headers=None, query="", path_params=None):
    raw_headers = [(k.lower().encode(), v.encode()) for k, v in (headers or {}).items()]
    scope = {
        "type": "http",
        "method": "GET",
        "path": "/x",
        "headers": raw_headers,
        "query_string": query.encode(),
        "path_params": path_params or {},
    }
    return Request(scope)


@pytest.fixture(autouse=True)
def _clean_env(monkeypatch):
    for var in (
        "KEHRNEL_API_KEY_ENV_SCOPES",
        "KEHRNEL_DEFAULT_ENV_ID",
        "DEFAULT_ENV_ID",
        "ENV_ID",
        "KEHRNEL_SINGLE_TENANT",
        "KEHRNEL_AUTH_ENABLED",
    ):
        monkeypatch.delenv(var, raising=False)


def test_x_kehrnel_env_wins_over_legacy_headers_and_query():
    req = _request({"x-kehrnel-env": "env-a", "x-active-env": "env-b"}, query="env_id=env-c")
    assert rc.extract_env_id(req) == "env-a"
    assert rc.extract_env_id(_request({"x-active-env": "env-b"}, query="env_id=env-c")) == "env-b"
    assert rc.extract_env_id(_request(query="env_id=env-c")) == "env-c"
    assert rc.extract_env_id(_request(path_params={"env_id": "env-p"})) == "env-p"


def test_single_environment_key_is_inferred(monkeypatch):
    monkeypatch.setenv("KEHRNEL_API_KEY_ENV_SCOPES", json.dumps({"k1": ["env-a"], "k2": ["env-a", "env-b"]}))
    assert rc.extract_env_id(_request({"x-api-key": "k1"})) == "env-a"
    assert rc.extract_env_id(_request({"x-api-key": "k2"})) is None


def test_default_environment_only_in_single_tenant_deployments(monkeypatch):
    monkeypatch.setenv("KEHRNEL_DEFAULT_ENV_ID", "env-default")
    assert rc.extract_env_id(_request()) == "env-default"
    monkeypatch.setenv("KEHRNEL_API_KEY_ENV_SCOPES", json.dumps({"k1": ["env-a", "env-b"]}))
    assert rc.extract_env_id(_request({"x-api-key": "k1"})) is None
    monkeypatch.setenv("KEHRNEL_SINGLE_TENANT", "true")
    assert rc.extract_env_id(_request({"x-api-key": "k1"})) == "env-default"


def test_access_follows_the_key_scope(monkeypatch):
    monkeypatch.setenv("KEHRNEL_API_KEY_ENV_SCOPES", json.dumps({"k1": ["env-a"], "admin": "*"}))
    assert rc.env_access_allowed(_request({"x-api-key": "k1"}), "env-a")
    assert not rc.env_access_allowed(_request({"x-api-key": "k1"}), "env-b")
    assert rc.env_access_allowed(_request({"x-api-key": "admin"}), "env-b")
    assert not rc.env_access_allowed(_request(), "env-a")


def test_auth_is_on_by_default_and_fails_closed_without_policy():
    assert rc.auth_enabled()
    assert not rc.env_access_allowed(_request(), "env-a")


def test_resolve_env_id_reports_missing_and_forbidden(monkeypatch):
    with pytest.raises(HTTPException) as missing:
        rc.resolve_env_id(_request())
    assert missing.value.status_code == 400
    assert "x-kehrnel-env" in missing.value.detail
    monkeypatch.setenv("KEHRNEL_API_KEY_ENV_SCOPES", json.dumps({"k1": ["env-a"]}))
    with pytest.raises(HTTPException) as forbidden:
        rc.resolve_env_id(_request({"x-api-key": "k1", "x-kehrnel-env": "env-b"}))
    assert forbidden.value.status_code == 403


def test_scope_parses_strategy_slot_and_data_store():
    scope = rc.parse_scope(_request({"x-kehrnel-strategy": "FHIR:R4", "x-kehrnel-data-store": "Store-2"}))
    assert scope.slot == "fhir:r4"
    assert scope.data_store == "store-2"
    assert scope.slot_for("fhir") == "fhir:r4"
    # A slot for another domain does not leak into this one.
    assert scope.slot_for("openehr") == "openehr"
    # The data store belongs to the named slot; other activations use their default.
    assert scope.data_store_for("fhir:r4") == "store-2"
    assert scope.data_store_for("snomedct") is None
    unscoped = rc.parse_scope(_request({"x-kehrnel-data-store": "store-2"}))
    assert unscoped.data_store_for("snomedct") == "store-2"


def test_legacy_variant_header_applies_to_the_called_domain():
    scope = rc.parse_scope(_request({"x-kehrnel-variant": "r4-us-core"}))
    assert scope.slot is None
    assert scope.slot_for("fhir") == "fhir:r4-us-core"
    assert rc.parse_scope(_request(query="variant=r5")).slot_for("fhir") == "fhir:r5"


@pytest.mark.parametrize(
    "headers",
    [
        {"x-kehrnel-strategy": "fhir:bad variant"},
        {"x-kehrnel-strategy": "9fhir"},
        {"x-kehrnel-variant": "-x"},
        {"x-kehrnel-data-store": "bad store"},
    ],
)
def test_malformed_scope_headers_are_400(headers):
    with pytest.raises(HTTPException) as exc:
        rc.parse_scope(_request(headers))
    assert exc.value.status_code == 400


def test_default_scope_is_empty():
    assert request_scope.current().slot_for("fhir") == "fhir"
    assert request_scope.current().data_store is None
