import json
from pathlib import Path

import pytest

from kehrnel.engine.strategies.openehr.rps_dual.strategy import RPSDualStrategy, MANIFEST, DEFAULTS_PATH, load_json
from kehrnel.engine.core.types import StrategyContext
from kehrnel.engine.core.bundle_store import BundleStore
from kehrnel.engine.core.errors import KehrnelError


class RecordingStorage:
    def __init__(self, docs):
        self.docs = docs
        self.inserted = []

    async def aggregate(self, coll, pipeline, allow_disk_use=True):
        return self.docs

    async def insert_one(self, coll, doc):
        self.inserted.append((coll, doc))
        return {"ok": True}


@pytest.mark.asyncio
async def test_rebuild_slim_search_uses_bundle_rules(tmp_path):
    bundle_store = BundleStore(tmp_path / "bundles")
    bundle = {
        "bundle_id": "openehr.analytics.testbundle.v1",
        "domain": "openEHR",
        "kind": "slim_search_definition",
        "version": "1.0.0",
        "payload": {
            "templates": [
                {
                    "templateId": "Sample",
                    "analytics_fields": [{"name": "code", "path": "code", "rmType": "DV_TEXT"}],
                    # Strategy expects fields copied relative to node.data (not "data.*").
                    "rules": [{"when": {"pathChain": ["admin_salut"]}, "copy": ["p", "value"]}],
                }
            ]
        },
    }
    bundle_store.save_bundle(bundle, mode="upsert")
    cfg = load_json(DEFAULTS_PATH)
    # Bundle reference is currently derived from collections.search.atlasIndex.definition.
    cfg["collections"]["search"]["atlasIndex"]["definition"] = bundle["bundle_id"]
    cfg["fields"]["document"]["comp_id"] = "composition_key"
    comp_doc = {
        "_id": "mongo-id",
        "composition_key": "comp1",
        "ehr_id": "ehr1",
        "cn": [
            {"p": "admin_salut/items[at0007]", "data": {"value": "VAL1", "code": "C1"}},
            {"p": "other/path", "data": {"value": "VAL2", "code": "C2"}},
        ],
    }
    storage = RecordingStorage([comp_doc])
    strat = RPSDualStrategy(MANIFEST)
    ctx = StrategyContext(environment_id="env", config=cfg, adapters={"storage": storage}, manifest=MANIFEST, meta={"bundle_store": bundle_store})
    res = await strat.run_op(ctx, "rebuild_slim_search_collection", {"batch_size": 10})
    assert res["ok"] is True
    assert storage.inserted, "expected slim search docs"
    inserted_doc = storage.inserted[0][1]
    assert inserted_doc["_id"] == "comp1"
    sn_field = cfg["fields"]["document"]["sn"]
    assert sn_field in inserted_doc
    search_nodes = inserted_doc[sn_field]
    assert any(node.get("p") == "admin_salut/items[at0007]" for node in search_nodes)
    assert all("other/path" not in node.get("p", "") for node in search_nodes)


@pytest.mark.asyncio
async def test_rebuild_does_not_load_atlas_index_file_as_bundle(tmp_path, monkeypatch):
    cfg = load_json(DEFAULTS_PATH)
    assert cfg["collections"]["search"]["atlasIndex"]["definition"].startswith("file://")
    storage = RecordingStorage([{"_id": "comp1", "cn": [{"p": "path", "data": {"value": "test"}}]}])
    strat = RPSDualStrategy(MANIFEST)

    class MappedFlattener:
        def project_search_from_flattened(self, doc):
            return {"_id": doc["_id"], "sn": [{"p": "path", "data": {"value": "test"}}]}

    async def build_flattener(_ctx):
        return MappedFlattener()

    monkeypatch.setattr(strat, "_build_flattener_for_context", build_flattener)
    ctx = StrategyContext(
        environment_id="env",
        config=cfg,
        adapters={"storage": storage},
        manifest=MANIFEST,
        meta={"bundle_store": BundleStore(tmp_path / "empty-bundles")},
    )
    result = await strat.run_op(ctx, "rebuild_slim_search_collection", {"batch_size": 10})
    assert result["ok"] is True
    assert result["inserted"] == 1
    assert storage.inserted[0][1]["_id"] == "comp1"


@pytest.mark.asyncio
async def test_rebuild_replaces_existing_search_document(tmp_path, monkeypatch):
    cfg = load_json(DEFAULTS_PATH)

    class UpsertStorage(RecordingStorage):
        def __init__(self, docs):
            super().__init__(docs)
            self.replacements = []

        async def replace_one(self, collection, flt, doc, upsert=False):
            self.replacements.append((collection, flt, doc, upsert))

    storage = UpsertStorage([{"_id": "comp1", "cn": [{"p": "path", "data": {"value": "new"}}]}])
    strat = RPSDualStrategy(MANIFEST)

    class MappedFlattener:
        def project_search_from_flattened(self, doc):
            return {"_id": doc["_id"], "sn": [{"p": "path", "data": {"value": "new"}}]}

    async def build_flattener(_ctx):
        return MappedFlattener()

    monkeypatch.setattr(strat, "_build_flattener_for_context", build_flattener)
    ctx = StrategyContext(
        environment_id="env",
        config=cfg,
        adapters={"storage": storage},
        manifest=MANIFEST,
        meta={"bundle_store": BundleStore(tmp_path / "empty-bundles")},
    )
    await strat.run_op(ctx, "rebuild_slim_search_collection", {"batch_size": 10})
    await strat.run_op(ctx, "rebuild_slim_search_collection", {"batch_size": 10})
    assert len(storage.replacements) == 2
    assert all(item[1] == {"_id": "comp1"} and item[3] is True for item in storage.replacements)
    assert storage.inserted == []


@pytest.mark.asyncio
async def test_rebuild_fails_when_no_projection_is_generated(tmp_path, monkeypatch):
    cfg = load_json(DEFAULTS_PATH)
    storage = RecordingStorage([{"_id": "comp1", "cn": []}])
    strat = RPSDualStrategy(MANIFEST)

    class EmptyFlattener:
        def project_search_from_flattened(self, doc):
            return None

    async def build_flattener(_ctx):
        return EmptyFlattener()

    monkeypatch.setattr(strat, "_build_flattener_for_context", build_flattener)
    ctx = StrategyContext(
        environment_id="env",
        config=cfg,
        adapters={"storage": storage},
        manifest=MANIFEST,
        meta={"bundle_store": BundleStore(tmp_path / "empty-bundles")},
    )
    with pytest.raises(KehrnelError) as exc:
        await strat.run_op(ctx, "rebuild_slim_search_collection", {"batch_size": 10})
    assert exc.value.code == "SEARCH_REBUILD_NO_PROJECTIONS"


@pytest.mark.asyncio
@pytest.mark.parametrize("failure", ["empty", "projection", "partial", "write", "bounded", "cancel", None])
async def test_clear_refresh_preserves_existing_data_until_validated(monkeypatch, failure):
    class Storage(RecordingStorage):
        def __init__(self):
            super().__init__([{"_id": "one"}, {"_id": "two"}] if failure != "empty" else [])
            self.sidecars = {"one": {"_id": "one", "old": True}, "stale": {"_id": "stale"}}
            self.deletions = []

        async def aggregate(self, coll, pipeline, allow_disk_use=True):
            return self.docs[:pipeline[0]["$limit"]]

        async def replace_one(self, coll, query, doc, upsert=False):
            if failure == "write":
                raise RuntimeError("write failed")
            self.sidecars[doc["_id"]] = doc

        async def delete_many(self, coll, query):
            self.deletions.append(query)
            keep = query["_id"]["$nin"]
            self.sidecars = {key: doc for key, doc in self.sidecars.items() if key in keep}

    storage = Storage()
    strat = RPSDualStrategy(MANIFEST)
    canceled = False

    class Flattener:
        def project_search_from_flattened(self, doc):
            nonlocal canceled
            if failure == "projection":
                raise RuntimeError("projection failed")
            if failure == "partial" and doc["_id"] == "two":
                return None
            if failure == "cancel":
                canceled = True
            return {"_id": doc["_id"], "sn": [{"p": "p", "data": {"v": "new"}}]}

    async def build(_ctx):
        return Flattener()

    monkeypatch.setattr(strat, "_build_flattener_for_context", build)
    ctx = StrategyContext(environment_id="env", config=load_json(DEFAULTS_PATH),
                          adapters={"storage": storage}, manifest=MANIFEST,
                          meta={"should_cancel": lambda: canceled})
    payload = {"clear_existing": True, "batch_size": 1 if failure == "bounded" else 10}
    if failure:
        with pytest.raises((RuntimeError, KehrnelError)):
            await strat.run_op(ctx, "rebuild_slim_search_collection", payload)
        assert storage.sidecars == {"one": {"_id": "one", "old": True}, "stale": {"_id": "stale"}}
        assert storage.deletions == []
    else:
        result = await strat.run_op(ctx, "rebuild_slim_search_collection", payload)
        assert result["ok"] and result["inserted"] == 2
        assert set(storage.sidecars) == {"one", "two"}
        assert "old" not in storage.sidecars["one"]
