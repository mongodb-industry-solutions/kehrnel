"""MongoDB-backed activation registry.

Environments, activations (one document per environment + activation slot) and
activation history are persisted in MongoDB instead of the local JSON file, so
the runtime state survives restarts, is shared by several Kehrnel processes and
lives next to the data it describes. Strategy manifests are still registered
from disk at startup and kept in memory.

Collections (database ``KEHRNEL_REGISTRY_DATABASE``, default ``kehrnel_registry``):
  environments          {_id: env_id, ...EnvironmentRecord}
  activations           {_id: "<env_id>|<slot>", env_id, slot, ...EnvironmentActivation}
  activation_history    {_id: "<env_id>|<slot>", env_id, slot, entries: [...]}
"""
from __future__ import annotations

import json
import logging
from dataclasses import fields as dataclass_fields
from pathlib import Path
from typing import Any, Dict, List, Optional

from kehrnel.engine.core.activation import EnvironmentActivation
from kehrnel.engine.core.environment import EnvironmentRecord
from kehrnel.engine.core.registry import FileActivationRegistry

log = logging.getLogger(__name__)

_ENV_FIELDS = {f.name for f in dataclass_fields(EnvironmentRecord)}
_ACT_FIELDS = {f.name for f in dataclass_fields(EnvironmentActivation)}


def _key(env_id: str, slot: str) -> str:
    return f"{env_id}|{slot}"


class MongoActivationRegistry(FileActivationRegistry):
    def __init__(self, uri: str, database: str = "kehrnel_registry", import_from: Optional[Path] = None, client: Any = None):
        import pymongo

        self._client = client or pymongo.MongoClient(uri, serverSelectionTimeoutMS=5000, appname="kehrnel-registry")
        self._db = self._client[database]
        self._import_from = Path(import_from) if import_from else None
        # FileActivationRegistry.__init__ calls self._load(); the path is unused.
        super().__init__(Path(import_from or ".kehrnel_registry.json"))

    # ------------------------------------------------------------------ load
    def _load(self) -> None:
        self.manifests = {}
        self.environments = {}
        self.activations = {}
        self.history = {}
        if self._is_empty() and self._import_from and self._import_from.exists():
            self._import_file(self._import_from)
        for doc in self._db.environments.find({}):
            data = {k: v for k, v in doc.items() if k in _ENV_FIELDS}
            data["env_id"] = doc.get("env_id") or doc["_id"]
            self.environments[data["env_id"]] = EnvironmentRecord(**data)
        for doc in self._db.activations.find({}):
            data = {k: v for k, v in doc.items() if k in _ACT_FIELDS}
            self.activations.setdefault(doc["env_id"], {})[doc["slot"]] = EnvironmentActivation(**data)
        for doc in self._db.activation_history.find({}):
            self.history.setdefault(doc["env_id"], {})[doc["slot"]] = list(doc.get("entries") or [])

    def _is_empty(self) -> bool:
        return all(self._db[name].estimated_document_count() == 0 for name in ("environments", "activations", "activation_history"))

    def _import_file(self, path: Path) -> None:
        """One-time migration of an existing JSON registry into MongoDB."""
        try:
            data = json.loads(path.read_text(encoding="utf-8"))
        except Exception as exc:  # pragma: no cover - defensive
            log.warning("Registry import skipped (%s): %s", path, exc)
            return
        file_registry = FileActivationRegistry.__new__(FileActivationRegistry)
        file_registry.path = path
        file_registry.manifests, file_registry.activations, file_registry.history, file_registry.environments = {}, {}, {}, {}
        FileActivationRegistry._load(file_registry)
        self.environments = file_registry.environments
        self.activations = file_registry.activations
        self.history = file_registry.history
        self._save()
        log.info(
            "Imported registry file %s into MongoDB: %d environments, %d activations",
            path, len(self.environments), sum(len(v) for v in self.activations.values()),
        )
        del data

    # ------------------------------------------------------------------ save
    def _save(self) -> None:
        from pymongo import ReplaceOne

        env_ops, act_ops, hist_ops = [], [], []
        env_ids = set(self.environments) | set(self.activations)
        for env_id, env in self.environments.items():
            env_ops.append(ReplaceOne({"_id": env_id}, {"_id": env_id, **env.snapshot()}, upsert=True))
        act_keys, hist_keys = set(), set()
        for env_id, slots in self.activations.items():
            for slot, act in slots.items():
                key = _key(env_id, slot)
                act_keys.add(key)
                act_ops.append(ReplaceOne({"_id": key}, {"_id": key, "env_id": env_id, "slot": slot, **dict(act.__dict__)}, upsert=True))
        for env_id, slots in self.history.items():
            for slot, entries in slots.items():
                key = _key(env_id, slot)
                hist_keys.add(key)
                hist_ops.append(ReplaceOne({"_id": key}, {"_id": key, "env_id": env_id, "slot": slot, "entries": list(entries or [])}, upsert=True))
        if env_ops:
            self._db.environments.bulk_write(env_ops, ordered=False)
        if act_ops:
            self._db.activations.bulk_write(act_ops, ordered=False)
        if hist_ops:
            self._db.activation_history.bulk_write(hist_ops, ordered=False)
        # Remove what no longer exists in memory (deactivations, deleted environments).
        self._db.environments.delete_many({"_id": {"$nin": list(self.environments)}})
        self._db.activations.delete_many({"_id": {"$nin": list(act_keys)}})
        self._db.activation_history.delete_many({"_id": {"$nin": list(hist_keys)}})
        del env_ids

    def register_manifest(self, manifest) -> None:
        # Keep the shared immutable-registration checks, but do not persist
        # disk-discovered manifests or rewrite environment state in MongoDB.
        identity = self.validate_manifest_registration(manifest)
        if self.manifest_identities.get(manifest.id) == identity:
            return
        self.manifests[manifest.id] = manifest
        self.manifest_identities[manifest.id] = identity

    def list_history(self, env_id: str, domain: str) -> List[Dict[str, Any]]:
        return super().list_history(env_id, domain)
