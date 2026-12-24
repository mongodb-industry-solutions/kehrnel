"""Run and plan records in the activation's factory database.

Runs are immutable once completed: phases and outcomes are appended while the
run is active, then the document is frozen. Nothing here deletes a run; a
data store being dropped or recreated leaves its runs in place.
"""
from __future__ import annotations

from typing import Any, Dict, List, Optional

from .models import ARTIFACT_MAX_BYTES, ARTIFACTS_COLLECTION, PLANS_COLLECTION, RUNS_COLLECTION, Plan, Run, now_iso

PLAN_TTL_SECONDS = 15 * 60
RUN_PROJECTION_SUMMARY = {"outcomes": 0, "manifest.host": 0}


class AcceptanceStore:
    """Thin async wrapper over the factory database. The caller owns ``db.client``."""

    def __init__(self, db):
        self._db = db

    async def ensure_indexes(self) -> None:
        runs = self._db[RUNS_COLLECTION]
        await runs.create_index([("key.suite_id", 1), ("key.suite_version", 1), ("key.corpus_digest", 1), ("started_at", -1)], name="acceptance_comparison")
        await runs.create_index([("key.data_store_id", 1), ("status", 1)], name="acceptance_store_status")
        await self._db[PLANS_COLLECTION].create_index("expires_at", expireAfterSeconds=0, name="acceptance_plan_ttl")
        await self._db[ARTIFACTS_COLLECTION].create_index([("run_id", 1), ("scenario_id", 1)], unique=True, name="acceptance_artifact")

    # --- plans ---

    async def save_plan(self, plan: Plan) -> None:
        document = {"_id": plan.plan_id, **plan.model_dump(mode="json")}
        # TTL index needs a BSON date; keep the ISO string for clients too.
        from datetime import datetime

        document["expires_at"] = datetime.fromisoformat(plan.expires_at.replace("Z", "+00:00"))
        await self._db[PLANS_COLLECTION].replace_one({"_id": plan.plan_id}, document, upsert=True)

    async def load_plan(self, plan_id: str) -> Optional[Plan]:
        document = await self._db[PLANS_COLLECTION].find_one({"_id": plan_id})
        if not document:
            return None
        document.pop("_id", None)
        expires = document.get("expires_at")
        if hasattr(expires, "isoformat"):
            document["expires_at"] = expires.isoformat().replace("+00:00", "Z")
        return Plan.model_validate(document)

    async def consume_plan(self, plan_id: str) -> None:
        await self._db[PLANS_COLLECTION].delete_one({"_id": plan_id})

    # --- runs ---

    async def insert_run(self, run: Run) -> None:
        await self._db[RUNS_COLLECTION].insert_one({"_id": run.run_id, **run.model_dump(mode="json")})

    async def update_run(self, run: Run, fields: Optional[List[str]] = None) -> None:
        payload = run.model_dump(mode="json")
        if fields:
            payload = {name: payload[name] for name in fields if name in payload}
        payload["updated_at"] = now_iso()
        await self._db[RUNS_COLLECTION].update_one({"_id": run.run_id, "status": {"$in": ["queued", "running"]}}, {"$set": payload})

    async def finalize_run(self, run: Run) -> None:
        """Freeze the run. Later updates through ``update_run`` no longer match."""
        payload = run.model_dump(mode="json")
        payload["updated_at"] = now_iso()
        await self._db[RUNS_COLLECTION].update_one({"_id": run.run_id}, {"$set": payload})

    async def get_run(self, run_id: str) -> Optional[Run]:
        document = await self._db[RUNS_COLLECTION].find_one({"_id": run_id})
        if not document:
            return None
        document.pop("_id", None)
        document.pop("updated_at", None)
        return Run.model_validate(document)

    async def list_runs(self, *, limit: int = 50, suite_id: Optional[str] = None) -> List[Dict[str, Any]]:
        query: Dict[str, Any] = {}
        if suite_id:
            query["key.suite_id"] = suite_id
        cursor = self._db[RUNS_COLLECTION].find(query, RUN_PROJECTION_SUMMARY).sort("started_at", -1).limit(max(1, min(int(limit), 200)))
        rows = await cursor.to_list(None)
        for row in rows:
            row.pop("_id", None)
            row.pop("updated_at", None)
        return rows

    async def active_run_for_store(self, store_id: str) -> Optional[Dict[str, Any]]:
        row = await self._db[RUNS_COLLECTION].find_one({"key.data_store_id": store_id, "status": {"$in": ["queued", "running"]}}, {"_id": 0, "run_id": 1, "status": 1})
        return row

    # --- artifacts ---

    async def save_artifact(self, run_id: str, scenario_id: str, content: Any) -> str:
        import json

        text = json.dumps(content, default=str, ensure_ascii=False)
        truncated = False
        if len(text.encode("utf-8")) > ARTIFACT_MAX_BYTES:
            text = text.encode("utf-8")[:ARTIFACT_MAX_BYTES].decode("utf-8", errors="ignore")
            truncated = True
        ref = f"{run_id}/{scenario_id}"
        await self._db[ARTIFACTS_COLLECTION].replace_one(
            {"run_id": run_id, "scenario_id": scenario_id},
            {"run_id": run_id, "scenario_id": scenario_id, "content": text, "truncated": truncated, "created_at": now_iso()},
            upsert=True,
        )
        return ref

    async def get_artifact(self, run_id: str, scenario_id: str) -> Optional[Dict[str, Any]]:
        row = await self._db[ARTIFACTS_COLLECTION].find_one({"run_id": run_id, "scenario_id": scenario_id}, {"_id": 0})
        return row
