import json

import pytest

from kehrnel.api.core.admin.routes import _error_response, health


@pytest.mark.asyncio
async def test_health_reports_deployed_build_sha(monkeypatch):
    build_sha = "a" * 40
    monkeypatch.setenv("KEHRNEL_BUILD_SHA", build_sha)

    result = await health()

    assert result["ok"] is True
    from importlib.metadata import version
    assert result["version"] == version("kehrnel-core")
    assert result["build_sha"] == build_sha


@pytest.mark.asyncio
async def test_health_omits_untrusted_build_identity(monkeypatch):
    monkeypatch.setenv("KEHRNEL_BUILD_SHA", "untrusted\nvalue")

    result = await health()

    assert result["build_sha"] is None


def test_unsupported_aql_is_a_coded_client_error_without_query_text(monkeypatch):
    monkeypatch.delenv("KEHRNEL_DEBUG", raising=False)
    response = _error_response(NotImplementedError("private query path /ehr/identifier"))

    assert response.status_code == 422
    payload = json.loads(response.body)
    assert payload["error"]["code"] == "AQL_FEATURE_UNSUPPORTED"
    assert "private query path" not in json.dumps(payload)
