from __future__ import annotations

from copy import deepcopy
from types import SimpleNamespace
from pathlib import Path
from unittest.mock import AsyncMock
import json

import pytest

from kehrnel.api.domains.openehr.composition.models import CompositionCreate
from kehrnel.api.domains.openehr.composition import service


class _CaptureFlattener:
    def __init__(self):
        self.raw_docs = []
        self.flush_calls = 0

    def transform_composition(self, raw_doc):
        self.raw_docs.append(deepcopy(raw_doc))
        return {"cn": [{"p": "1", "data": {"name": {"value": "Example"}}}]}, {"sn": [{"p": "1"}]}

    async def flush_codes_to_db(self):
        self.flush_calls += 1


class _FakeCursor:
    def __init__(self, documents):
        self._documents = documents

    async def to_list(self, length=None):
        if length is None:
            return list(self._documents)
        return list(self._documents)[:length]


class _SummaryCollection:
    def __init__(self, documents):
        self.documents = list(documents)
        self.calls = []

    def find(self, query, projection):
        self.calls.append({"query": deepcopy(query), "projection": deepcopy(projection)})
        wanted = set((query.get("_id") or {}).get("$in", []))
        return _FakeCursor([doc for doc in self.documents if doc.get("_id") in wanted])


class _SummaryDb:
    def __init__(self, documents):
        self._collections = {"compositions": _SummaryCollection(documents)}

    def __getitem__(self, name):
        return self._collections[name]


class _SingleDocumentCollection:
    def __init__(self, document):
        self.document = document

    async def find_one(self, query):
        if self.document and query.get("_id") == self.document.get("_id"):
            return deepcopy(self.document)
        return None


class _SingleDocumentDb:
    def __init__(self, document):
        self.collection = _SingleDocumentCollection(document)

    def __getitem__(self, name):
        return self.collection

@pytest.fixture(autouse=True)
def registered_template(monkeypatch):
    from kehrnel.api.domains.openehr.composition import serialization
    from kehrnel.engine.domains.openehr.simplified import SimplifiedCompositionCodec

    fixture = Path(__file__).parents[1] / "fixtures/openehr_rest/vitals.opt"
    codec = SimplifiedCompositionCodec.from_opt(fixture.read_text())
    monkeypatch.setattr(serialization, "load_codec", AsyncMock(return_value=codec))


def _composition_payload(uid_value: str) -> dict:
    value = json.loads(
        (
            Path(__file__).parents[1] / "fixtures/openehr_rest/composition.json"
        ).read_text()
    )
    value["uid"] = {"_type": "OBJECT_VERSION_ID", "value": uid_value}
    return value


@pytest.mark.asyncio
async def test_add_composition_rewrites_canonical_uid_before_flattening(monkeypatch):
    flattener = _CaptureFlattener()
    captured = {}

    async def fake_find_ehr_by_id(ehr_id, db, config=None):
        return {"_id": {"value": ehr_id}}

    async def fake_insert(**kwargs):
        captured.update(kwargs)

    monkeypatch.setattr(service, "find_ehr_by_id", fake_find_ehr_by_id)
    monkeypatch.setattr(service, "insert_composition_contribution_and_update_ehr", fake_insert)
    monkeypatch.setattr(service.uuid, "uuid4", lambda: "comp-create")

    created = await service.add_composition(
        ehr_id="ehr-1",
        composition_create=CompositionCreate.model_validate(
            _composition_payload("external-source::ehrbase.ehrbase.org::1")
        ),
        db=object(),
        config=SimpleNamespace(),
        flattener=flattener,
    )

    assert created.uid == "comp-create::my-openehr-server::1"
    assert created.data["uid"]["value"] == created.uid
    assert flattener.raw_docs[0]["_id"] == created.uid
    assert flattener.raw_docs[0]["canonicalJSON"]["uid"]["value"] == created.uid
    assert flattener.raw_docs[0]["time_committed"] == created.time_created
    assert captured["composition_doc"]["data"]["uid"]["value"] == created.uid
    assert flattener.flush_calls == 1


@pytest.mark.asyncio
async def test_add_composition_replays_identical_deterministic_version(monkeypatch):
    object_id = "4ea0b434-e3c7-5d1d-94e7-84d8f7d7a102"
    uid = f"{object_id}::my-openehr-server::1"
    payload = _composition_payload("external-source::ehrbase.ehrbase.org::1")
    expected = deepcopy(payload)
    expected["uid"] = {"_type": "OBJECT_VERSION_ID", "value": uid}
    stored = {
        "_id": uid,
        "ehr_id": "ehr-1",
        "time_created": "2026-10-04T00:00:00Z",
        "data": expected,
    }

    async def fake_find_ehr_by_id(ehr_id, db, config=None):
        return {"_id": {"value": ehr_id}}

    monkeypatch.setattr(service, "find_ehr_by_id", fake_find_ehr_by_id)
    result = await service.add_composition(
        ehr_id="ehr-1",
        composition_create=CompositionCreate.model_validate(payload),
        db=_SingleDocumentDb(stored),
        config=SimpleNamespace(compositions="compositions"),
        flattener=_CaptureFlattener(),
        composition_object_id=object_id,
    )

    assert result.uid == uid
    assert result.data == expected


@pytest.mark.asyncio
async def test_bulk_add_compositions_batches_valid_items_and_reports_invalid_ones(monkeypatch):
    flattener = _CaptureFlattener()
    captured = {}

    async def fake_find_ehr_by_id(ehr_id, db, config=None):
        return {"_id": {"value": ehr_id}}

    async def fake_insert_many(**kwargs):
        captured.update(kwargs)

    uuid_values = iter(["bulk-comp-1", "bulk-audit-1", "bulk-comp-2", "bulk-audit-2"])

    monkeypatch.setattr(service, "find_ehr_by_id", fake_find_ehr_by_id)
    monkeypatch.setattr(service, "insert_compositions_contributions_and_update_ehr", fake_insert_many)
    monkeypatch.setattr(service.uuid, "uuid4", lambda: next(uuid_values))

    result = await service.bulk_add_compositions(
        ehr_id="ehr-1",
        items=[
            SimpleNamespace(composition=_composition_payload("external-source::ehrbase.ehrbase.org::1")),
            SimpleNamespace(composition={"_type": "COMPOSITION"}),
            {"composition": _composition_payload("external-source::ehrbase.ehrbase.org::2")},
        ],
        db=object(),
        config=SimpleNamespace(),
        flattener=flattener,
        merge_search_docs=True,
    )

    assert result.createdCount == 2
    assert [item.uid for item in result.created] == [
        "bulk-comp-1::my-openehr-server::1",
        "bulk-comp-2::my-openehr-server::1",
    ]
    assert [item.index for item in result.failed] == [1]
    assert captured["ehr_id"] == "ehr-1"
    assert len(captured["composition_docs"]) == 2
    assert [doc["data"]["uid"]["value"] for doc in captured["composition_docs"]] == [
        "bulk-comp-1::my-openehr-server::1",
        "bulk-comp-2::my-openehr-server::1",
    ]
    assert captured["merge_search_docs"] is True
    assert flattener.flush_calls == 2  # each dictionary is registered before bulk persistence


@pytest.mark.asyncio
async def test_update_composition_rewrites_uid_and_reflattens(monkeypatch):
    flattener = _CaptureFlattener()
    captured = {}

    async def fake_retrieve_composition(**kwargs):
        return SimpleNamespace(uid=kwargs["uid_based_id"])

    async def fake_insert(**kwargs):
        captured.update(kwargs)

    monkeypatch.setattr(service, "retrieve_composition", fake_retrieve_composition)
    monkeypatch.setattr(service, "insert_composition_contribution_and_update_ehr", fake_insert)

    updated = await service.update_composition(
        ehr_id="ehr-1",
        preceding_version_uid="comp-1::my-openehr-server::1",
        if_match='"comp-1::my-openehr-server::1"',
        new_composition_data=CompositionCreate.model_validate(
            _composition_payload("external-source::ehrbase.ehrbase.org::4")
        ),
        db=object(),
        config=SimpleNamespace(),
        flattener=flattener,
        merge_search_docs=True,
    )

    assert updated.uid == "comp-1::my-openehr-server::2"
    assert updated.data["uid"]["value"] == updated.uid
    assert flattener.raw_docs[0]["_id"] == updated.uid
    assert flattener.raw_docs[0]["canonicalJSON"]["uid"]["value"] == updated.uid
    assert flattener.raw_docs[0]["composition_version"] == "2"
    assert flattener.raw_docs[0]["time_committed"] == updated.time_created
    assert captured["composition_doc"]["data"]["uid"]["value"] == updated.uid
    assert captured["merge_search_docs"] is True
    assert flattener.flush_calls == 1


@pytest.mark.asyncio
async def test_delete_composition_passes_config_and_target_uid(monkeypatch):
    captured = {}
    config = SimpleNamespace(
        contributions="contributions",
        ehr="ehr",
        flatten_compositions="compositions_rps",
        search_compositions="compositions_search",
        merge_search_docs=False,
    )

    async def fake_retrieve_ehr_by_id(ehr_id, db, config=None):
        return {"_id": {"value": ehr_id}}

    async def fake_retrieve_composition(**kwargs):
        return SimpleNamespace(uid=kwargs["uid_based_id"])

    async def fake_find_deletion_contribution_for_version(preceding_version_uid, db, config=None):
        return None

    async def fake_add_deletion_contribution_and_update_ehr(**kwargs):
        captured.update(kwargs)

    monkeypatch.setattr(service, "retrieve_ehr_by_id", fake_retrieve_ehr_by_id)
    monkeypatch.setattr(service, "retrieve_composition", fake_retrieve_composition)
    monkeypatch.setattr(service, "find_deletion_contribution_for_version", fake_find_deletion_contribution_for_version)
    monkeypatch.setattr(service, "add_deletion_contribution_and_update_ehr", fake_add_deletion_contribution_and_update_ehr)

    await service.delete_composition_by_preceding_uid(
        ehr_id="ehr-1",
        preceding_version_uid="comp-1::my-openehr-server::1",
        if_match='"comp-1::my-openehr-server::1"',
        db=object(),
        config=config,
    )

    assert captured["ehr_id"] == "ehr-1"
    assert captured["preceding_version_uid"] == "comp-1::my-openehr-server::1"
    assert captured["config"] is config


@pytest.mark.asyncio
async def test_bulk_delete_compositions_batches_only_valid_items(monkeypatch):
    captured = {}
    config = SimpleNamespace(
        contributions="contributions",
        ehr="ehr",
        flatten_compositions="compositions_rps",
        search_compositions="compositions_search",
        merge_search_docs=False,
    )

    async def fake_retrieve_ehr_by_id(ehr_id, db, config=None):
        return SimpleNamespace(
            compositions=[
                SimpleNamespace(id=SimpleNamespace(value="comp-1::my-openehr-server::1")),
                SimpleNamespace(id=SimpleNamespace(value="comp-2::my-openehr-server::1")),
            ]
        )

    async def fake_find_compositions_by_uids(uids, db, cfg):
        assert cfg is config
        return [{"_id": "comp-1::my-openehr-server::1"}, {"_id": "comp-2::my-openehr-server::1"}]

    async def fake_find_deletion_contributions_for_versions(uids, db, config=None):
        return [{"versions": [{"preceding_version_uid": "comp-2::my-openehr-server::1"}]}]

    async def fake_add_bulk_deletion_contributions_and_update_ehr(**kwargs):
        captured.update(kwargs)

    monkeypatch.setattr(service, "retrieve_ehr_by_id", fake_retrieve_ehr_by_id)
    monkeypatch.setattr(service, "find_compositions_by_uids", fake_find_compositions_by_uids)
    monkeypatch.setattr(service, "find_deletion_contributions_for_versions", fake_find_deletion_contributions_for_versions)
    monkeypatch.setattr(service, "add_bulk_deletion_contributions_and_update_ehr", fake_add_bulk_deletion_contributions_and_update_ehr)

    result = await service.bulk_delete_compositions(
        ehr_id="ehr-1",
        preceding_version_uids=[
            "comp-1::my-openehr-server::1",
            "comp-2::my-openehr-server::1",
            "comp-3::my-openehr-server::1",
        ],
        db=object(),
        config=config,
    )

    assert result.deletedCount == 1
    assert result.deletedUids == ["comp-1::my-openehr-server::1"]
    assert [item.uid for item in result.failed] == [
        "comp-3::my-openehr-server::1",
        "comp-2::my-openehr-server::1",
    ]
    assert captured["ehr_id"] == "ehr-1"
    assert captured["preceding_version_uids"] == ["comp-1::my-openehr-server::1"]
    assert captured["config"] is config


@pytest.mark.asyncio
async def test_list_composition_summaries_uses_ehr_refs_and_projects_only_needed_fields(monkeypatch):
    db = _SummaryDb(
        [
            {
                "_id": "comp-2::my-openehr-server::1",
                "data": {
                    "name": {"value": "Second"},
                    "archetype_details": {"template_id": {"value": "template-b"}},
                },
            },
            {
                "_id": "comp-1::my-openehr-server::1",
                "data": {
                    "name": {"value": "First"},
                    "archetype_details": {"template_id": {"value": "template-a"}},
                },
            },
        ]
    )

    async def fake_find_ehr_by_id(ehr_id, _db, config=None):
        return {
            "_id": {"value": ehr_id},
            "compositions": [
                {"id": {"value": "comp-1::my-openehr-server::1"}},
                {"id": {"value": "comp-2::my-openehr-server::1"}},
            ],
        }

    monkeypatch.setattr(service, "find_ehr_by_id", fake_find_ehr_by_id)

    rows = await service.list_composition_summaries(
        ehr_id="ehr-1",
        db=db,
        config=SimpleNamespace(compositions="compositions"),
    )

    assert [row.uid for row in rows] == [
        "comp-1::my-openehr-server::1",
        "comp-2::my-openehr-server::1",
    ]
    assert [row.name for row in rows] == ["First", "Second"]
    assert [row.templateId for row in rows] == ["template-a", "template-b"]
    assert db["compositions"].calls == [
        {
            "query": {"_id": {"$in": ["comp-1::my-openehr-server::1", "comp-2::my-openehr-server::1"]}},
            "projection": {
                "_id": 1,
                "data.name.value": 1,
                "data.archetype_details.template_id.value": 1,
            },
        }
    ]


@pytest.mark.asyncio
@pytest.mark.parametrize("legacy", [False, True])
async def test_deterministic_create_replays_bson_clinical_times(monkeypatch, legacy):
    from kehrnel.engine.domains.openehr.temporal import to_bson

    uid = "stable-id::my-openehr-server::1"
    payload = _composition_payload(uid)
    timestamp = "2026-12-17T00:00:00.123456+05:30"
    payload["context"]["start_time"]["value"] = timestamp
    stored = to_bson({
        "_id": uid, "ehr_id": "ehr-1", "data": payload,
        "time_created": "2026-12-18T12:00:00Z",
    })
    if legacy:
        stored.pop("ehr_id")
    db = _SingleDocumentDb(stored)
    monkeypatch.setattr(service, "find_ehr_by_id", AsyncMock(return_value={"_id": "ehr-1"}))
    audit = AsyncMock(return_value={"ehr_id": "ehr-1"})
    monkeypatch.setattr(service, "find_contribution_by_version_uid", audit)
    insert = AsyncMock()
    monkeypatch.setattr(service, "insert_composition_contribution_and_update_ehr", insert)
    flattener = _CaptureFlattener()
    result = await service.add_composition(
        "ehr-1", CompositionCreate.model_validate(payload), db,
        SimpleNamespace(compositions="compositions"), flattener,
        composition_object_id="stable-id",
    )
    assert result.data["context"]["start_time"]["value"] == timestamp
    assert result.time_created.isoformat() == "2026-12-18T12:00:00+00:00"
    assert flattener.raw_docs == []
    insert.assert_not_awaited()
    assert audit.await_count == int(legacy)


@pytest.mark.asyncio
@pytest.mark.parametrize("conflict", ["ehr", "legacy_ehr", "content", "metadata"])
async def test_deterministic_create_rejects_other_write_identity(monkeypatch, conflict):
    from fastapi import HTTPException

    uid = "stable-id::my-openehr-server::1"
    payload = _composition_payload(uid)
    stored = {
        "_id": uid, "ehr_id": "ehr-1", "data": deepcopy(payload),
        "time_created": "2026-12-18T12:00:00Z",
    }
    if conflict == "ehr":
        stored["ehr_id"] = "another-ehr"
    elif conflict == "legacy_ehr":
        stored.pop("ehr_id")
    elif conflict == "content":
        stored["data"]["composer"]["name"] = "Different provider"
    else:
        stored["source_metadata"] = {"source": "different"}
    monkeypatch.setattr(service, "find_ehr_by_id", AsyncMock(return_value={"_id": "ehr-1"}))
    monkeypatch.setattr(service, "find_contribution_by_version_uid", AsyncMock(return_value={"ehr_id": "another-ehr"}))
    insert = AsyncMock()
    monkeypatch.setattr(service, "insert_composition_contribution_and_update_ehr", insert)
    with pytest.raises(HTTPException) as error:
        await service.add_composition(
            "ehr-1", CompositionCreate.model_validate(payload), _SingleDocumentDb(stored),
            SimpleNamespace(compositions="compositions"), _CaptureFlattener(),
            composition_object_id="stable-id",
        )
    assert error.value.status_code == 409
    insert.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize("operation", ["create", "update"])
@pytest.mark.parametrize("outcome", ["identical", "different", "missing"])
async def test_governed_write_retries_concurrent_commit(monkeypatch, operation, outcome):
    from fastapi import HTTPException
    from pymongo.errors import DuplicateKeyError
    from kehrnel.engine.domains.openehr.temporal import to_bson

    version = 1 if operation == "create" else 2
    uid = f"stable-id::my-openehr-server::{version}"
    payload = _composition_payload(uid)
    stored = to_bson({
        "_id": uid, "ehr_id": "ehr-1", "data": deepcopy(payload),
        "time_created": "2026-12-18T12:00:00Z",
    })
    if outcome == "different":
        stored["data"]["composer"]["name"] = "Concurrent writer"
    elif outcome == "missing":
        stored = None
    collection = SimpleNamespace(find_one=AsyncMock(side_effect=[None, stored]))
    db = {"compositions": collection}
    monkeypatch.setattr(service, "find_ehr_by_id", AsyncMock(return_value={"_id": "ehr-1"}))
    monkeypatch.setattr(service, "retrieve_composition", AsyncMock(return_value=object()))
    write_error = DuplicateKeyError("concurrent create") if operation == "create" else HTTPException(412, "audit head advanced")
    insert = AsyncMock(side_effect=write_error)
    monkeypatch.setattr(service, "insert_composition_contribution_and_update_ehr", insert)
    config = SimpleNamespace(compositions="compositions")
    flattener = _CaptureFlattener()

    async def write():
        if operation == "create":
            return await service.add_composition(
                "ehr-1", CompositionCreate.model_validate(payload), db, config, flattener,
                composition_object_id="stable-id",
            )
        return await service.update_composition(
            "ehr-1", "stable-id::my-openehr-server::1", '"stable-id::my-openehr-server::1"',
            CompositionCreate.model_validate(payload), db, config, flattener,
            idempotency_key="request-1",
        )
    if outcome == "identical":
        result = await write()
        assert result.uid == uid
        assert result.data == payload
    else:
        with pytest.raises(HTTPException) as error:
            await write()
        assert error.value.status_code == (409 if outcome == "different" else 500 if operation == "create" else 412)
    assert collection.find_one.await_count == 2
    assert flattener.raw_docs[0]["_id"] == uid
    insert.assert_awaited_once()


@pytest.mark.asyncio
@pytest.mark.parametrize("failure", ["duplicate", "transient", "precondition"])
async def test_rest_correction_keeps_concurrent_write_preconditions(monkeypatch, failure):
    from fastapi import HTTPException
    from pymongo.errors import DuplicateKeyError, OperationFailure

    errors = {
        "duplicate": DuplicateKeyError("concurrent update"),
        "transient": OperationFailure("write conflict", details={"errorLabels": ["TransientTransactionError"]}),
        "precondition": HTTPException(412, "audit head advanced"),
    }
    monkeypatch.setattr(service, "retrieve_composition", AsyncMock(return_value=object()))
    monkeypatch.setattr(service, "insert_composition_contribution_and_update_ehr", AsyncMock(side_effect=errors[failure]))
    retry_read = AsyncMock()
    monkeypatch.setattr(service, "_find_matching_composition_retry", retry_read)
    with pytest.raises(HTTPException) as error:
        await service.update_composition(
            "ehr-1", "stable-id::my-openehr-server::1", '"stable-id::my-openehr-server::1"',
            CompositionCreate.model_validate(_composition_payload("stable-id::my-openehr-server::1")),
            object(), SimpleNamespace(), _CaptureFlattener(),
        )
    assert error.value.status_code == 412
    retry_read.assert_not_awaited()
