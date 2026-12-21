"""Public health reports mounted capabilities despite private OpenAPI routes."""
import pytest
from fastapi.testclient import TestClient

from kehrnel.api.app import create_app


@pytest.mark.parametrize('remove_route', [False, True])
def test_prepared_capability_reflects_actual_routes_with_auth_enabled(tmp_path, monkeypatch, remove_route):
    monkeypatch.setenv('KEHRNEL_AUTH_ENABLED', 'true')
    monkeypatch.setenv('KEHRNEL_API_KEYS', 'health-test-key')
    monkeypatch.setenv('KEHRNEL_RATE_LIMIT', '0')
    for key in ('CORE_MONGODB_URL', 'KEHRNEL_STRATEGY_ACCESS_FILE', 'KEHRNEL_API_KEY_AUTHORITIES'):
        monkeypatch.delenv(key, raising=False)
    app = create_app(str(tmp_path / 'registry.json'))
    execute_path = '/api/domains/openehr/query/prepared/{query_id}/execute'
    if remove_route:
        # Simulate an image whose mounted-route schema lacks the execute endpoint.
        app.openapi()['paths'].pop(execute_path)
    client = TestClient(app)
    try:
        health = client.get('/health')
        assert health.status_code == 200
        assert ('prepared-queries' in health.json()['capabilities']) is not remove_route
        schema = client.get('/openapi.json')
        assert schema.status_code == 200
        assert execute_path not in schema.json()['paths']
    finally:
        client.close()
