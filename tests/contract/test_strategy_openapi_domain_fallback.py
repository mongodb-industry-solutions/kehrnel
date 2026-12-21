from fastapi.testclient import TestClient

from kehrnel.api.app import create_app


def test_fhir_resource_store_openapi_documents_the_fhir_domain_api(tmp_path):
    """fhir.resource_store has no /api/strategies/... routes; its OpenAPI must document
    the FHIR domain API it is served through (search, read, import, terminology)."""
    client = TestClient(create_app(str(tmp_path / "reg.json")))
    response = client.get("/openapi/strategies/fhir/resource_store.json")
    assert response.status_code == 200
    spec = response.json()
    paths = spec["paths"]
    assert paths and all(path.startswith("/api/domains/fhir/") for path in paths)
    for expected in ("/api/domains/fhir/search", "/api/domains/fhir/CodeSystem/$lookup", "/api/domains/fhir/ValueSet/$expand"):
        assert expected in paths
    assert "X-Kehrnel-Variant" in spec["info"]["description"]


def test_unknown_strategy_openapi_is_still_404(tmp_path):
    client = TestClient(create_app(str(tmp_path / "reg.json")))
    assert client.get("/openapi/strategies/fhir/does_not_exist.json").status_code == 404
