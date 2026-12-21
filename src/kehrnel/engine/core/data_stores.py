"""Data stores of a strategy activation.

A data store is a MongoDB database that holds one activation's data: records,
derived projections, dictionaries such as ``_codes``/``_shortcuts`` and Search
indexes. Records live on the activation (``EnvironmentActivation.data_stores``);
they are not separate activations. See docs/strategy-factory-and-targets.md.

Record shape::

    {"id": "store-1", "purpose": "test" | "production", "database": "...",
     "release": "sha256:...", "release_kind": "activation-config",
     "created_at": "...", "adopted": bool}

Until configuration releases exist, ``release`` is the digest of the activation
configuration and ``release_kind`` says so. The configuration-release work
replaces both.

Rules:

- ``test`` stores can be dropped and recreated, and accept synthetic data.
- ``production`` stores refuse synthetic data and need a typed confirmation
  (the store id) to drop, recreate or downgrade to ``test``.
- A database that existed before data stores is adopted in place as
  ``store-1`` with purpose ``production``, so it can never be dropped in one
  step.
- A data store never uses the environment's core database.
"""
from __future__ import annotations

import os
import re
from datetime import datetime
from typing import Any, Dict, Iterable, List, Optional

from .errors import KehrnelError

DATA_STORE_ID_PATTERN = re.compile(r"^[a-z0-9][a-z0-9-]{0,39}$")
PURPOSES = ("test", "production")
DEFAULT_STORE_ID = "store-1"
RELEASE_KIND_ACTIVATION_CONFIG = "activation-config"
_INVALID_DB_CHARS = '/\\."$*<>:|?\0 '


def release_placeholder(config_hash: str | None) -> str:
    return f"sha256:{config_hash}" if config_hash else "sha256:unknown"


def _now() -> str:
    return datetime.utcnow().isoformat()


def validate_store_id(store_id: Any) -> str:
    value = str(store_id or "").strip().lower()
    if not DATA_STORE_ID_PATTERN.match(value):
        raise KehrnelError(
            code="DATA_STORE_ID_INVALID",
            status=400,
            message="A data store id is 1-40 lowercase letters, digits or '-'.",
            details={"id": store_id},
        )
    return value


def validate_purpose(purpose: Any) -> str:
    value = str(purpose or "").strip().lower()
    if value not in PURPOSES:
        raise KehrnelError(
            code="DATA_STORE_PURPOSE_INVALID",
            status=400,
            message="A data store purpose is 'test' or 'production'.",
            details={"purpose": purpose},
        )
    return value


def core_database_names() -> set[str]:
    """Databases that hold Healthcare Data Lab's own state for the environment."""
    names = set()
    for var in ("CORE_DATABASE_NAME", "KEHRNEL_CORE_DATABASE_NAME"):
        value = (os.getenv(var) or "").strip()
        if value:
            names.add(value)
    return names


def validate_database(database: Any) -> str:
    value = str(database or "").strip()
    if not value:
        raise KehrnelError(code="DATA_STORE_DATABASE_REQUIRED", status=400, message="A data store needs a database name.")
    if len(value.encode("utf-8")) > 63 or any(char in value for char in _INVALID_DB_CHARS):
        raise KehrnelError(
            code="DATA_STORE_DATABASE_INVALID",
            status=400,
            message="The data store database name is not valid for MongoDB.",
            details={"database": value},
        )
    if value in core_database_names():
        raise KehrnelError(
            code="DATA_STORE_IS_CORE_DATABASE",
            status=400,
            message="A data store cannot use the environment's core database.",
            details={"database": value},
        )
    return value


def new_store(
    store_id: str,
    *,
    database: str,
    purpose: str,
    config_hash: str | None,
    adopted: bool = False,
    release: str | None = None,
    release_kind: str | None = None,
) -> Dict[str, Any]:
    return {
        "id": validate_store_id(store_id),
        "purpose": validate_purpose(purpose),
        "database": validate_database(database),
        "release": release or release_placeholder(config_hash),
        "release_kind": release_kind or RELEASE_KIND_ACTIVATION_CONFIG,
        "created_at": _now(),
        "adopted": bool(adopted),
    }


def normalize_requested_stores(raw: Iterable[Any] | None, *, config_hash: str | None) -> List[Dict[str, Any]]:
    """Validate data stores supplied with an activation request."""
    stores: List[Dict[str, Any]] = []
    seen_ids: set[str] = set()
    seen_dbs: set[str] = set()
    for item in raw or []:
        if not isinstance(item, dict):
            raise KehrnelError(code="DATA_STORE_INVALID", status=400, message="Each data store must be an object.")
        store = new_store(
            item.get("id") or f"store-{len(stores) + 1}",
            database=item.get("database"),
            purpose=item.get("purpose") or "test",
            config_hash=config_hash,
        )
        if store["id"] in seen_ids:
            raise KehrnelError(code="DATA_STORE_EXISTS", status=409, message=f"Data store {store['id']} is listed twice.")
        if store["database"] in seen_dbs:
            raise KehrnelError(code="DATA_STORE_DATABASE_IN_USE", status=409, message=f"Database {store['database']} is listed twice.")
        seen_ids.add(store["id"])
        seen_dbs.add(store["database"])
        stores.append(store)
    return stores


def carry_over(
    existing: List[Dict[str, Any]] | None,
    *,
    previous_database: str | None,
    new_database: str | None,
    config_hash: str | None,
) -> List[Dict[str, Any]]:
    """Data stores kept across a re-activation of the same slot.

    The store that held the previous activation database follows the new one,
    as the activation database did before data stores existed. Stores still on
    the activation-config placeholder follow the new configuration digest;
    stores pinned to a real configuration release keep their pin.
    """
    kept: List[Dict[str, Any]] = []
    for store in existing or []:
        store = dict(store)
        if previous_database and new_database and store.get("database") == previous_database:
            store["database"] = new_database
        if store.get("release_kind", RELEASE_KIND_ACTIVATION_CONFIG) == RELEASE_KIND_ACTIVATION_CONFIG:
            store["release"] = release_placeholder(config_hash)
            store["release_kind"] = RELEASE_KIND_ACTIVATION_CONFIG
        kept.append(store)
    return kept


def find(stores: List[Dict[str, Any]], store_id: str) -> Optional[Dict[str, Any]]:
    for store in stores or []:
        if store.get("id") == store_id:
            return store
    return None


def select(stores: List[Dict[str, Any]], requested: str | None) -> Optional[Dict[str, Any]]:
    """The data store an operation runs against.

    No stores (strategies without MongoDB storage): ``None``. One store: that
    store unless another id is requested. Several: the request must name one.
    """
    if not stores:
        return None
    if requested:
        store_id = str(requested).strip().lower()
        store = find(stores, store_id)
        if store is None:
            raise KehrnelError(
                code="DATA_STORE_NOT_FOUND",
                status=404,
                message=f"No data store {store_id!r} in this activation.",
                details={"data_store": store_id, "available": [s.get("id") for s in stores]},
            )
        return store
    if len(stores) == 1:
        return stores[0]
    raise KehrnelError(
        code="DATA_STORE_REQUIRED",
        status=400,
        message="This activation has several data stores. Name one with the x-kehrnel-data-store header.",
        details={"available": [s.get("id") for s in stores]},
    )


def require_confirmation(store: Dict[str, Any], confirm: str | None, action: str) -> None:
    if store.get("purpose") != "production":
        return
    if (confirm or "").strip() != store.get("id"):
        raise KehrnelError(
            code="DATA_STORE_CONFIRMATION_REQUIRED",
            status=409,
            message=f"{store.get('id')} is a production data store. Type its id to confirm: {action}.",
            details={"data_store": store.get("id"), "action": action},
        )


def is_synthetic_op(op_name: str | None, op_kind: str | None) -> bool:
    name = str(op_name or "").strip().lower()
    return str(op_kind or "").strip().lower() == "synthetic" or name.startswith("synthetic_generate") or "generate_synthetic" in name


def refuse_synthetic_on_production(store: Optional[Dict[str, Any]], op_name: str) -> None:
    if store and store.get("purpose") == "production":
        raise KehrnelError(
            code="DATA_STORE_PRODUCTION_SYNTHETIC_REFUSED",
            status=409,
            message=f"{store.get('id')} is a production data store; synthetic data goes to a test data store.",
            details={"data_store": store.get("id"), "op": op_name},
        )


def next_store_id(stores: List[Dict[str, Any]]) -> str:
    used = {s.get("id") for s in stores or []}
    index = 1
    while f"store-{index}" in used:
        index += 1
    return f"store-{index}"


_STORE_SUFFIX = re.compile(r"_store_\d+$")


def default_database(stores: List[Dict[str, Any]], store_id: str) -> str | None:
    """Database name for a new store when the caller names none.

    The first store's database with the store id appended, so ``ehr`` gets
    ``ehr_store_2``. A base that already ends in ``_store_N`` is not
    suffixed twice. None when there is no store to derive the name from.
    """
    base = next((str(s.get("database") or "").strip() for s in stores or [] if s.get("database")), "")
    if not base:
        return None
    suffix = "_" + store_id.replace("-", "_")
    base = _STORE_SUFFIX.sub("", base)
    max_base = 63 - len(suffix.encode("utf-8"))
    return base.encode("utf-8")[:max_base].decode("utf-8", "ignore") + suffix

