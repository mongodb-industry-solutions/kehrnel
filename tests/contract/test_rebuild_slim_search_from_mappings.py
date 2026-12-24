from datetime import datetime, timezone

import pytest

from tests.contract.rps_dual.test_rebuild_slim_search_from_bundle import _Database

from kehrnel.engine.core.types import StrategyContext
from kehrnel.engine.strategies.openehr.rps_dual_ibm.strategy import (
    DEFAULTS_PATH,
    MANIFEST as IBM_MANIFEST,
    RPSDualIBMStrategy,
    load_json,
)


class RecordingStorage:
    def __init__(self, docs):
        self.docs = docs
        self.inserted = []
        self.deleted = []
        self.db = None
        self.checkpoints = _Database()

    async def find_one(self, coll, flt, projection=None):
        return await self.checkpoints[coll].find_one(flt, projection)

    async def update_one(self, coll, flt, update, upsert=False):
        return await self.checkpoints[coll].update_one(flt, update, upsert=upsert)

    async def aggregate(self, coll, pipeline, allow_disk_use=True):
        return self.docs

    async def insert_one(self, coll, doc):
        self.inserted.append((coll, doc))
        return {"ok": True}

    async def replace_one(self, coll, flt, doc, *, upsert=False):
        if coll == "_kehrnel_projection_state":
            return await self.checkpoints[coll].replace_one(flt, doc, upsert=upsert)
        assert upsert is True
        assert flt == {"_id": doc["_id"]}
        self.inserted = [(name, old) for name, old in self.inserted
                         if name != coll or old["_id"] != doc["_id"]]
        self.inserted.append((coll, doc))
        return {"matched_count": 0, "upserted_id": doc["_id"]}

    async def delete_many(self, coll, flt):
        self.deleted.append((coll, flt))
        return {"deleted_count": 0}


@pytest.mark.asyncio
async def test_rebuild_slim_search_uses_analytics_mappings_for_ibm_docs():
    cfg = load_json(DEFAULTS_PATH)
    cfg["transform"]["mappings"] = {
        "analyticsTemplate": {
            "templateId": "IBM_TEMPLATE",
            "fields": [
                {
                    "path": "/name/value",
                    "rmType": "DV_TEXT",
                }
            ],
        }
    }

    comp_doc = {
        "_id": "comp-1::ehrbase.ehrbase.org::1",
        "ehr_id": "ehr-1",
        "template": "IBM_TEMPLATE",
        "template_id": "template-1",
        "version": "comp-1::ehrbase.ehrbase.org::1",
        "creation_date": datetime(2026, 4, 23, tzinfo=timezone.utc),
        "metrics": {"config_name": "CONFIG_1"},
        "cn": [
            {
                "p": "1",
                "data": {
                    "n": {
                        "v": "Projected root value",
                    }
                },
            }
        ],
    }

    storage = RecordingStorage([comp_doc])
    strategy = RPSDualIBMStrategy()
    ctx = StrategyContext(
        environment_id="env",
        config=cfg,
        adapters={"storage": storage},
        manifest=IBM_MANIFEST.model_copy(deep=True),
        meta={},
    )

    res = await strategy.run_op(ctx, "rebuild_slim_search_collection", {"batch_size": 10})

    assert res["ok"] is True
    assert res["inserted"] == 1
    assert res["upserted"] == 1
    assert res["complete"] is True
    # Rebuild upserts projections and publishes a fenced checkpoint; it does not
    # perform the obsolete collection-clearing step.
    assert storage.deleted == []
    checkpoint = await storage.find_one(res["state"]["collection"], {"_id": res["state"]["id"]})
    assert checkpoint["checkpoint"]["upsertedCount"] == 1
    assert checkpoint["consistency"]["publication"] == "compare-and-set"
    assert storage.inserted, "expected slim search docs from analytics mappings"

    _, inserted_doc = storage.inserted[0]
    assert inserted_doc["_id"] == comp_doc["_id"]
    assert inserted_doc["template"] == "IBM_TEMPLATE"
    assert inserted_doc["template_id"] == comp_doc["template_id"]  # Preserve the configured vendor envelope.
    assert "metrics" not in inserted_doc
    assert inserted_doc["sn"]
    assert inserted_doc["sn"][0]["data"]["n"]["v"] == "Projected root value"


@pytest.mark.asyncio
async def test_rebuild_slim_search_matches_ibm_compact_prefix_paths_without_at_dictionary():
    cfg = load_json(DEFAULTS_PATH)
    cfg["transform"]["mappings"] = {
        "analyticsTemplate": {
            "templateId": "IBM_TEMPLATE",
            "fields": [
                {
                    "path": (
                        "/content[openEHR-EHR-OBSERVATION.probs_base_observation.v0]"
                        "/data[at0001]/events[at0002]/data[at0003]"
                        "/items[openEHR-EHR-CLUSTER.newborn.v0]"
                        "/items[at0004]/items[at0012]/value/defining_code/code_string"
                    ),
                    "rmType": "DV_CODED_TEXT",
                }
            ],
        }
    }

    comp_doc = {
        "_id": "comp-2::ehrbase.ehrbase.org::1",
        "ehr_id": "ehr-2",
        "template": "IBM_TEMPLATE",
        "version": "comp-2::ehrbase.ehrbase.org::1",
        "creation_date": datetime(2026, 4, 23, tzinfo=timezone.utc),
        "cn": [
            {
                "p": "C12/D4/76/D3/D2/D1/3/1",
                "data": {
                    "v": {
                        "df": {
                            "cs": "248152002",
                        }
                    }
                },
            }
        ],
    }

    storage = RecordingStorage([comp_doc])
    strategy = RPSDualIBMStrategy()
    ctx = StrategyContext(
        environment_id="env",
        config=cfg,
        adapters={"storage": storage},
        manifest=IBM_MANIFEST.model_copy(deep=True),
        meta={},
    )

    res = await strategy.run_op(ctx, "rebuild_slim_search_collection", {"batch_size": 10})

    assert res["ok"] is True
    assert res["inserted"] == 1
    _, inserted_doc = storage.inserted[0]
    assert inserted_doc["sn"][0]["p"] == "C12/D4/76/D3/D2/D1/3/1"
    assert inserted_doc["sn"][0]["data"]["v"]["df"]["cs"] == "248152002"
