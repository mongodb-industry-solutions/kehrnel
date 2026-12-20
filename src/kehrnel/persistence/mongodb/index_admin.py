"""Index administration adapter."""
from __future__ import annotations

from typing import Any, Dict, List

from motor.motor_asyncio import AsyncIOMotorDatabase
from pymongo.errors import CollectionInvalid, OperationFailure

from kehrnel.persistence.mongodb.base import IndexAdminAdapter


def index_satisfies(existing, keys, options):
    """Equivalent keys/options are usable even when an older index has another name."""
    if list(existing.get('key', {}).items()) != list(dict(keys or []).items()):
        return False
    options = options or {}
    for flag in ('unique', 'sparse', 'hidden'):
        if bool(existing.get(flag, False)) != bool(options.get(flag, False)):
            return False
    for field in ('partialFilterExpression', 'expireAfterSeconds'):
        if existing.get(field) != options.get(field):
            return False
    return all(existing.get(key) == value for key, value in options.items()
               if key not in ('name', 'background', 'unique', 'sparse', 'hidden'))


class MongoIndexAdminAdapter(IndexAdminAdapter):
    def __init__(self, db: AsyncIOMotorDatabase):
        self.db = db

    async def ensure_collection(self, name: str) -> None:
        # Creating an already-existing collection is harmless; never insert/delete
        # a sentinel document in clinical collections just to materialize them.
        try:
            await self.db.create_collection(name)
        except CollectionInvalid:
            if name not in await self.db.list_collection_names():
                raise
        except OperationFailure as exc:
            if exc.code != 48:  # NamespaceExists (a concurrent creator)
                raise


    async def ensure_indexes(self, collection: str, index_specs: List[Dict[str, Any]]) -> Dict[str, Any]:
        created = []
        warnings = []
        for spec in index_specs or []:
            keys = spec.get("keys")
            opts = spec.get("options", {})
            if not keys:
                warnings.append("Missing keys in index spec")
                continue
            try:
                existing = await self.db[collection].list_indexes().to_list(None)
                equivalent = next((item for item in existing if index_satisfies(item, keys, opts)), None)
                if equivalent:
                    created.append(equivalent["name"])
                    continue
                name = await self.db[collection].create_index(keys, **opts)
                created.append(name)
            except Exception as exc:
                warnings.append(str((getattr(exc, "details", None) or {}).get("errmsg") or exc)[:500])
        return {"created": created, "warnings": warnings}
