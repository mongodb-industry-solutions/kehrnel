"""Internal composition responses read contributions through the scoped database."""
from datetime import datetime, timezone
import json
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock

from fastapi import FastAPI
from fastapi.testclient import TestClient
import pytest

from kehrnel.api.bridge.app.core.scoped_database import ScopedOpenEhrDatabase
from kehrnel.api.bridge.app.core.config_models import CompositionCollectionNames
from kehrnel.api.internal import routes


@pytest.mark.parametrize('operation', ['create', 'get'])
@pytest.mark.parametrize('collection', ['tenant_a_contributions', 'tenant_b_contributions'])
def test_internal_composition_uses_selected_contributions(monkeypatch, operation, collection):
    canonical = json.loads((Path(__file__).parents[1] / 'fixtures/openehr_rest/composition.json').read_text())
    uid = 'composition::server::1'
    committed = datetime(2026, 1, 1, tzinfo=timezone.utc)
    composition = SimpleNamespace(uid=uid, time_created=committed, data=canonical)
    monkeypatch.setattr(routes, 'add_composition', AsyncMock(return_value=composition))
    monkeypatch.setattr(routes, 'retrieve_composition', AsyncMock(return_value=composition))
    calls = []
    class Collection:
        async def find_one(self, query):
            calls.append(query)
            if query.get('versions.uid.value') == uid:
                return {'_id': 'contribution', 'audit': {'time_committed': committed}}
            return None
    # A fallback to a shared contribution collection fails immediately.
    db = ScopedOpenEhrDatabase({collection: Collection()}, {'contributions_collection': collection})
    app = FastAPI()
    app.include_router(routes.router)
    app.dependency_overrides[routes.get_mongodb_ehr_db] = lambda: db
    app.dependency_overrides[routes.get_composition_config] = lambda: CompositionCollectionNames()
    app.dependency_overrides[routes._get_flattener] = lambda: object()
    body = {'context': {'requestId': 'req', 'environmentId': 'env'}, 'ehrId': 'ehr'}
    if operation == 'create':
        body.update(composition=canonical, templateId=canonical['archetype_details']['template_id']['value'])
        path, status = '/internal/v1/compositions', 201
    else:
        body['compositionUid'] = uid
        path, status = '/internal/v1/compositions/get', 200
    with TestClient(app) as client:
        response = client.post(path, json=body)
    assert response.status_code == status, response.text
    assert response.json()['compositionUid'] == uid
    assert response.json()['timeCommitted'].startswith('2026-01-01T00:00:00')
    assert calls[0] == {'versions.uid.value': uid}
    if operation == 'create':
        assert response.json()['contributionId'] == 'contribution'
    else:
        assert response.json()['deleted'] is False
        assert calls[1]['versions.preceding_version_uid'] == uid
