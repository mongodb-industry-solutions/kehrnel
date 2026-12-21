"""Persistence backend for synthetic job history."""
from __future__ import annotations

from typing import Any, Dict, List
import threading

import certifi
from pymongo import MongoClient

from kehrnel.persistence.mongodb.tls import mongo_tls_enabled


class MongoSyntheticJobStore:
    """Simple MongoDB-backed store for synthetic job records."""

    def __init__(self, *, uri: str, database: str, collection: str = "synthetic_data_jobs"):
        self._uri = uri
        self._database = database
        self._collection = collection
        self._client: MongoClient | None = None
        self._client_lock = threading.Lock()

    @property
    def _coll(self):
        with self._client_lock:
            if self._client is None:
                kwargs = {"tlsCAFile": certifi.where()} if mongo_tls_enabled(self._uri) else {}
                self._client = MongoClient(self._uri, serverSelectionTimeoutMS=2000, connectTimeoutMS=2000, socketTimeoutMS=3000, **kwargs)
        return self._client[self._database][self._collection]

    def upsert(self, rec: Dict[str, Any]) -> None:
        job_id = rec.get("job_id")
        if not job_id:
            return
        self._coll.replace_one({"job_id": job_id}, rec, upsert=True)

    def patch(self, job_id: str, patch: Dict[str, Any]) -> None:
        if not job_id:
            return
        self._coll.update_one({"job_id": job_id}, {"$set": patch}, upsert=False)

    def get(self, job_id: str) -> Dict[str, Any] | None:
        if not job_id:
            return None
        rec = self._coll.find_one({"job_id": job_id}, {"_id": 0})
        return rec if isinstance(rec, dict) else None

    def list(self, *, env_id: str | None = None, domain: str | None = None) -> List[Dict[str, Any]]:
        q: Dict[str, Any] = {}
        if env_id:
            q["env_id"] = env_id
        if domain:
            q["domain"] = str(domain).lower()
        cursor = self._coll.find(q, {"_id": 0, "payload": 0, "result": 0}).sort("created_at", -1).limit(100)
        return list(cursor)

    def close(self):
        with self._client_lock:
            if self._client is not None:
                self._client.close()
                self._client = None
