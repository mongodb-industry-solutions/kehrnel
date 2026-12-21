"""Request context: which environment, activation slot and data store a request
works on, and whether its API key may.

Every router resolves these here instead of keeping its own copy (see
docs/platform-request-context-and-distribution.md, section A).

Headers
-------
``x-kehrnel-env``
    Environment id. ``x-active-env``, ``x-env-id``, ``x-environment-id`` and the
    ``env_id``/``environment``/``env`` query parameters remain accepted.
``x-kehrnel-strategy``
    Activation slot, ``<domain>`` or ``<domain>:<variant>`` (``fhir:r4``).
    The legacy ``x-kehrnel-variant`` header and ``variant`` query parameter
    name only the variant and still work.
``x-kehrnel-data-store``
    Data store id (``store-1``). Without it, an activation with one data store
    uses that store; one with several answers ``400 DATA_STORE_REQUIRED``. With
    ``x-kehrnel-strategy``, it applies to that slot only; other activations the
    request reaches use their default store.

Environment selection
---------------------
1. An explicit header, query parameter or path parameter.
2. Else the only environment the API key is scoped to.
3. Else ``KEHRNEL_DEFAULT_ENV_ID``, only for single-tenant deployments: no
   ``KEHRNEL_API_KEY_ENV_SCOPES`` policy, or ``KEHRNEL_SINGLE_TENANT=true``. A
   multi-tenant deployment never routes an unnamed request to a shared
   default environment.

Authorization
-------------
``KEHRNEL_AUTH_ENABLED`` defaults to ``true`` everywhere. With a scope policy,
a key may use the environments it lists (``"*"`` for all). Without one, only
the default environment is allowed, and without a default every environment
is refused.
"""
from __future__ import annotations

import json
import logging
import os
import re
import secrets
from typing import Optional

from fastapi import HTTPException, Request

from kehrnel.engine.core import request_scope
from kehrnel.engine.core.activation import activation_slot

logger = logging.getLogger(__name__)

ENV_HEADERS = ("x-kehrnel-env", "x-active-env", "x-env-id", "x-environment-id")
ENV_QUERY_PARAMS = ("env_id", "environment", "env")
STRATEGY_HEADER = "x-kehrnel-strategy"
LEGACY_VARIANT_HEADER = "x-kehrnel-variant"
DATA_STORE_HEADER = "x-kehrnel-data-store"

_DOMAIN_PATTERN = re.compile(r"^[a-z][a-z0-9_]{0,39}$")
_DATA_STORE_PATTERN = re.compile(r"^[a-z0-9][a-z0-9-]{0,39}$")


def _truthy(value: str | None) -> bool:
    return (value or "").strip().lower() in ("1", "true", "yes")


def auth_enabled() -> bool:
    return _truthy(os.getenv("KEHRNEL_AUTH_ENABLED", "true"))


def parse_api_key_env_scopes() -> dict[str, object]:
    """``KEHRNEL_API_KEY_ENV_SCOPES``: ``{"key-1": ["env-a"], "key-2": "*"}``."""
    raw = (os.getenv("KEHRNEL_API_KEY_ENV_SCOPES") or "").strip()
    if not raw:
        return {}
    try:
        parsed = json.loads(raw)
    except Exception:
        logger.warning("Invalid KEHRNEL_API_KEY_ENV_SCOPES JSON; ignoring")
        return {}
    return parsed if isinstance(parsed, dict) else {}


def default_env_id() -> Optional[str]:
    return os.getenv("KEHRNEL_DEFAULT_ENV_ID") or os.getenv("DEFAULT_ENV_ID") or os.getenv("ENV_ID") or None


def single_tenant() -> bool:
    if _truthy(os.getenv("KEHRNEL_SINGLE_TENANT")):
        return True
    return not (os.getenv("KEHRNEL_API_KEY_ENV_SCOPES") or "").strip()


def _key_scope(request: Request) -> object | None:
    api_key = (request.headers.get("x-api-key") or "").strip()
    if not api_key:
        return None
    for key, scope in parse_api_key_env_scopes().items():
        if secrets.compare_digest(api_key, str(key)):
            return scope
    return None


def explicit_env_id(request: Request) -> Optional[str]:
    for header in ENV_HEADERS:
        value = (request.headers.get(header) or "").strip()
        if value:
            return value
    for param in ENV_QUERY_PARAMS:
        value = (request.query_params.get(param) or "").strip()
        if value:
            return value
    value = str(request.path_params.get("env_id") or "").strip()
    return value or None


def extract_env_id(request: Request) -> Optional[str]:
    explicit = explicit_env_id(request)
    if explicit:
        return explicit
    # Infer only an unambiguous credential scope; never pick the first of several.
    scope = _key_scope(request)
    if isinstance(scope, list):
        candidates = {str(value).strip() for value in scope if str(value).strip()}
        if len(candidates) == 1:
            return next(iter(candidates))
    if single_tenant():
        return (default_env_id() or "").strip() or None
    return None


def env_access_allowed(request: Request, env_id: str) -> bool:
    if not auth_enabled():
        return True
    scopes = parse_api_key_env_scopes()
    if scopes:
        scope = _key_scope(request)
        if scope == "*":
            return True
        if isinstance(scope, list):
            return env_id in {str(v).strip() for v in scope if str(v).strip()}
        return False
    default_env = default_env_id()
    if default_env:
        return env_id == default_env
    logger.warning(
        "Environment authz scope is not configured (KEHRNEL_API_KEY_ENV_SCOPES/KEHRNEL_DEFAULT_ENV_ID). "
        "Denying env_id=%s by default.",
        env_id,
    )
    return False


def resolve_env_id(request: Request) -> str:
    """The request's environment, after the access check (400 or 403 otherwise)."""
    env_id = extract_env_id(request)
    if not env_id:
        raise HTTPException(
            status_code=400,
            detail="Missing environment. Send the x-kehrnel-env header (or x-active-env, or the env_id query parameter).",
        )
    if not env_access_allowed(request, env_id):
        raise HTTPException(status_code=403, detail=f"Access to env_id={env_id} is not permitted for this API key.")
    return env_id


def parse_scope(request: Request) -> request_scope.RequestScope:
    """Slot and data store named by the request; 400 when malformed."""
    slot = None
    raw_strategy = (request.headers.get(STRATEGY_HEADER) or "").strip().lower()
    if raw_strategy:
        domain, _, variant = raw_strategy.partition(":")
        if not _DOMAIN_PATTERN.match(domain):
            raise HTTPException(status_code=400, detail=f"Invalid {STRATEGY_HEADER}: use <domain> or <domain>:<variant>.")
        try:
            slot = activation_slot(domain, variant or None)
        except ValueError as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc
    variant = (request.headers.get(LEGACY_VARIANT_HEADER) or request.query_params.get("variant") or "").strip().lower() or None
    if variant:
        try:
            activation_slot("x", variant)
        except ValueError as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc
    data_store = (request.headers.get(DATA_STORE_HEADER) or "").strip().lower() or None
    if data_store and not _DATA_STORE_PATTERN.match(data_store):
        raise HTTPException(status_code=400, detail=f"Invalid {DATA_STORE_HEADER}: 1-40 lowercase letters, digits or '-'.")
    return request_scope.RequestScope(slot=slot, variant=variant, data_store=data_store)


async def bind_request_scope(request: Request) -> None:
    """App-wide dependency: binds the slot and data store for this request."""
    scope = parse_scope(request)
    request.state.kehrnel_scope = scope
    request_scope.bind(scope)


def current_scope() -> request_scope.RequestScope:
    return request_scope.current()
