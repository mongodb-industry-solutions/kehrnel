"""Configuration releases of a strategy activation.

A configuration release is an immutable, content-addressed snapshot of what a
data store needs to ingest and query: the portable strategy configuration,
the collection/index/Search plan it produces, and whatever the strategy adds
through its optional ``compile_release(ctx)`` hook (rule profiles, mappings,
dictionary seeds). See docs/strategy-factory-and-targets.md.

Where releases live:

- the activation's **factory** database holds every release in
  ``_kehrnel_config_releases`` (``_id`` = digest, ``version`` = 1, 2, …);
- each **data store** pinned to a release holds a copy of it in
  ``_kehrnel_release`` (``_id`` = digest) plus a ``{_id: "pin"}`` pointer,
  so the store can always say which configuration produced its data.

The digest covers only the portable content. Database names, the slot, the
environment, the version number and timestamps stay outside it, so the same
configuration compiled in two environments has the same digest (promotion,
decision D4).
"""
from __future__ import annotations

import copy
import json
import re
from datetime import datetime
from pathlib import Path
from typing import Any, Dict, Optional

from .data_stores import _INVALID_DB_CHARS, core_database_names
from .deployment_identity import compute_manifest_digest, content_digest
from .errors import KehrnelError

CONTRACT = "kehrnel.config-release/v1"
RELEASE_KIND = "configuration-release"
RELEASES_COLLECTION = "_kehrnel_config_releases"
STORE_RELEASE_COLLECTION = "_kehrnel_release"
STORE_PIN_ID = "pin"
FACTORY_SUFFIX = "_factory"
# Configuration keys that name where data lives rather than what it means.
ENVIRONMENT_KEYS = ("database", "database_name")
DIGEST_PATTERN = re.compile(r"^sha256:[0-9a-f]{64}$")
_STORE_SUFFIX = re.compile(r"_store_\d+$")


def _now() -> str:
    return datetime.utcnow().isoformat()


def default_factory_database(store_database: str | None) -> Optional[str]:
    """``acme_dicom`` or ``acme_dicom_store_1`` -> ``acme_dicom_factory``."""
    base = _STORE_SUFFIX.sub("", str(store_database or "").strip())
    if not base:
        return None
    max_base = 63 - len(FACTORY_SUFFIX)
    return base.encode("utf-8")[:max_base].decode("utf-8", "ignore") + FACTORY_SUFFIX


def validate_factory_database(database: Any) -> str:
    """A valid MongoDB name that is not the environment's core database.

    The factory may share a database with a data store (decision D1): its
    collections start with ``_kehrnel_`` and never collide with data.
    """
    value = str(database or "").strip()
    if not value:
        raise KehrnelError(code="FACTORY_DATABASE_REQUIRED", status=400, message="The factory needs a database name.")
    if len(value.encode("utf-8")) > 63 or any(char in value for char in _INVALID_DB_CHARS):
        raise KehrnelError(
            code="FACTORY_DATABASE_INVALID",
            status=400,
            message="The factory database name is not valid for MongoDB.",
            details={"database": value},
        )
    if value in core_database_names():
        raise KehrnelError(
            code="FACTORY_IS_CORE_DATABASE",
            status=400,
            message="The factory cannot use the environment's core database.",
            details={"database": value},
        )
    return value


def validate_digest(value: Any) -> str:
    digest = str(value or "").strip().lower()
    if not DIGEST_PATTERN.match(digest):
        raise KehrnelError(
            code="RELEASE_DIGEST_INVALID",
            status=400,
            message="A configuration release is named by its digest: sha256:<64 hex>.",
            details={"release": value},
        )
    return digest


def portable_config(config: Dict[str, Any] | None) -> Dict[str, Any]:
    """The activation configuration without database names; secrets refused."""
    from .deployment_configuration import reject_secrets

    portable = {k: copy.deepcopy(v) for k, v in (config or {}).items() if k not in ENVIRONMENT_KEYS}
    try:
        reject_secrets(portable, "config")
    except KehrnelError as exc:
        raise KehrnelError(
            code="RELEASE_SECRET_FORBIDDEN",
            status=422,
            message="A configuration release cannot carry credentials or connection strings.",
            details=exc.details,
        ) from exc
    return _json(portable)


def config_for_database(release: Dict[str, Any], database_key: str, database: str) -> Dict[str, Any]:
    """The release configuration pointed at one data store's database."""
    config = copy.deepcopy(release.get("config") or {})
    config[database_key] = database
    return config


def _json(value: Any) -> Any:
    """Plain JSON: tuples become lists, so digests match what MongoDB returns."""
    try:
        return json.loads(json.dumps(value, ensure_ascii=False, default=_reject_type))
    except TypeError as exc:
        raise KehrnelError(code="RELEASE_JSON_INVALID", status=422, message=str(exc)) from exc


def _reject_type(value: Any) -> Any:
    raise TypeError(f"Configuration releases hold JSON only, not {type(value).__name__}.")


def package_digest(manifest: Any) -> Optional[str]:
    root = getattr(manifest, "pack_root", None)
    if not root or not Path(root).is_dir():
        return None
    from kehrnel.contracts.package_digest import compute_package_digest

    return compute_package_digest(Path(root))


def build_content(
    *,
    manifest: Any,
    config: Dict[str, Any] | None,
    plan_artifacts: Dict[str, Any] | None,
    contributions: Dict[str, Any] | None,
) -> Dict[str, Any]:
    """The digest-covered part of a release."""
    return {
        "contract": CONTRACT,
        "strategy": {
            "id": manifest.id,
            "version": manifest.version,
            "manifestDigest": compute_manifest_digest(manifest),
            "packageDigest": package_digest(manifest),
        },
        "config": portable_config(config),
        "plan": _json(plan_artifacts or {}),
        "contributions": _json(contributions or {}),
    }


def release_document(
    content: Dict[str, Any],
    *,
    version: int,
    parent: str | None,
    note: str | None,
    env_id: str,
    slot: str,
) -> Dict[str, Any]:
    digest = content_digest(content)
    return {
        "_id": digest,
        "digest": digest,
        "version": int(version),
        "parent": parent,
        "note": (str(note).strip()[:500] or None) if note else None,
        "compiledIn": {"env_id": env_id, "slot": slot},
        "createdAt": _now(),
        **content,
    }


def verify(document: Dict[str, Any] | None) -> Dict[str, Any]:
    """Refuse a stored release whose content no longer matches its digest."""
    if not document:
        raise KehrnelError(code="RELEASE_NOT_FOUND", status=404, message="No such configuration release.")
    content = {key: document.get(key) for key in ("contract", "strategy", "config", "plan", "contributions")}
    if content_digest(content) != document.get("digest") or document.get("_id") != document.get("digest"):
        raise KehrnelError(
            code="RELEASE_TAMPERED",
            status=409,
            message="This configuration release no longer matches its digest.",
            details={"release": document.get("_id")},
        )
    return document


def summary(document: Dict[str, Any]) -> Dict[str, Any]:
    return {
        "digest": document.get("digest"),
        "version": document.get("version"),
        "parent": document.get("parent"),
        "note": document.get("note"),
        "createdAt": document.get("createdAt"),
        "compiledIn": document.get("compiledIn"),
        "strategy": document.get("strategy"),
        "contributions": sorted((document.get("contributions") or {}).keys()),
    }


def store_copy(document: Dict[str, Any]) -> Dict[str, Any]:
    """The release as kept inside a data store (its own ``_id`` = digest)."""
    copy_doc = {k: v for k, v in document.items() if k != "_id"}
    return {"_id": document["digest"], **copy_doc}


def pin_document(digest: str, *, version: int | None, previous: str | None, store_id: str) -> Dict[str, Any]:
    return {
        "_id": STORE_PIN_ID,
        "release": digest,
        "version": version,
        "previous": previous,
        "store": store_id,
        "pinnedAt": _now(),
    }
