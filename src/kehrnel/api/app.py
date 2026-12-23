"""FastAPI assembly for the new kehrnel runtime."""
from __future__ import annotations

import json
import math
import os
import logging
import secrets
import hashlib
import time
import re
from copy import deepcopy
from functools import lru_cache
from pathlib import Path
from typing import Optional
from dotenv import find_dotenv, load_dotenv
from fastapi import FastAPI, Request, HTTPException, Security
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse, FileResponse, HTMLResponse, RedirectResponse
from fastapi.security import APIKeyHeader
from fastapi.middleware.cors import CORSMiddleware
from fastapi.openapi.docs import get_redoc_html, get_swagger_ui_html
from fastapi.staticfiles import StaticFiles
from starlette.middleware.base import BaseHTTPMiddleware


def _load_local_environment() -> None:
    """Load developer-local settings unless the caller requests isolation.

    Test and CI processes set ``KEHRNEL_SKIP_DOTENV=true`` so collection can
    never discover workstation credentials implicitly. Production deployments
    should provide their configuration through the process environment.
    """
    if os.getenv("KEHRNEL_SKIP_DOTENV", "").strip().lower() in {
        "1",
        "true",
        "yes",
        "on",
    }:
        return
    dotenv_path = find_dotenv(".env.local", usecwd=True)
    if dotenv_path:
        load_dotenv(dotenv_path, override=False)


# Load environment before importing modules that instantiate settings at import time.
_load_local_environment()

from kehrnel import __version__
from kehrnel.engine.core.runtime import StrategyRuntime
from kehrnel.engine.core.manifest import StrategyManifest
from kehrnel.engine.core.registry import FileActivationRegistry
from kehrnel.engine.core.strategy_identity import registration_identity
from kehrnel.engine.core.errors import KehrnelError
from kehrnel.engine.core.bundle_store import BundleStore
from kehrnel.engine.core.pack_validator import StrategyPackValidator
from kehrnel.engine.core.pack_loader import (
    iter_strategy_manifest_paths,
    load_strategy_manifest,
    strategy_pack_root,
)

from kehrnel.engine.core.pack_loader import validate_installed_pack, contained_package_file
from kehrnel.engine.core.bindings_resolver import load_bindings_resolver_from_env
from kehrnel.engine.core.synthetic_jobs import SyntheticJobManager
from kehrnel.engine.core.synthetic_jobs_store import MongoSyntheticJobStore
from kehrnel.engine.core.redaction import redact_sensitive
from kehrnel.engine.core.implementation_artifact_store import (
    FileImplementationArtifactStore,
)


def _json_safe_validation_value(value):
    """Normalize Pydantic validation context without leaking unserializable errors.

    Pydantic v2 may retain the original ``ValueError`` under ``ctx.error``.
    Passing that object directly to ``JSONResponse`` turns an intended 422 into
    a 500 while Starlette serializes the response.  Keep the useful validation
    message, but reduce every value to JSON-native data first.
    """

    if isinstance(value, BaseException):
        return redact_sensitive(str(value)) or "invalid"
    if isinstance(value, dict):
        return {
            str(key): _json_safe_validation_value(item)
            for key, item in value.items()
        }
    if isinstance(value, (list, tuple)):
        return [_json_safe_validation_value(item) for item in value]
    if isinstance(value, float):
        return value if math.isfinite(value) else str(value)
    if value is None or isinstance(value, (str, int, bool)):
        return value
    return redact_sensitive(str(value)) or type(value).__name__

from kehrnel.engine.core.strategy_access import StrategyAccessPolicy
from kehrnel.api.common.delegated_principal import (
    bind_request_authority, enforce_delegator_route, load_authority_configuration,
    require_package, request_authority,
)


# ============================================================================
# Security Configuration
# ============================================================================

# API Key Authentication
API_KEY_HEADER = APIKeyHeader(name="X-API-Key", auto_error=False)

# Anonymous access reaches the same package policy as authenticated access.
PUBLIC_PATHS = {"/health", "/openapi.json", "/favicon.ico", "/strategies"}
PUBLIC_PATH_PREFIXES = ("/docs", "/redoc", "/openapi", "/guide")
PUBLIC_PATH_PATTERNS = (
    re.compile(r"^/strategies/[^/]+(?:/(?:spec|endpoints|assets/.+))?$"),
    re.compile(r"^/api/persistence-strategies/[^/]+$"),
)


def _is_public_path(path: str) -> bool:
    path = path[3:] if path.startswith("/v1/") else path
    if path in {"/strategies/installed", "/strategies/diagnostics", "/strategies/load"}:
        return False
    return (path in PUBLIC_PATHS or any(path == p or path.startswith(p + "/") for p in PUBLIC_PATH_PREFIXES)
            or any(pattern.fullmatch(path) for pattern in PUBLIC_PATH_PATTERNS))






# The FHIR router is mounted both at the root and behind /v1.
FHIR_ROUTE_PREFIXES = ("/api/domains/fhir", "/v1/api/domains/fhir")


def _is_fhir_route(path: str) -> bool:
    """True only for the FHIR router and its routes.

    Matching on segment boundaries (rather than a substring) keeps unrelated
    paths that merely contain the prefix on the default error shape.
    """
    return any(path == prefix or path.startswith(f"{prefix}/") for prefix in FHIR_ROUTE_PREFIXES)


def _get_api_keys() -> set[str]:
    """Get valid API keys from environment."""
    keys_str = os.getenv("KEHRNEL_API_KEYS", "")
    if not keys_str:
        return set()
    return {k.strip() for k in keys_str.split(",") if k.strip()}


def _api_key_fingerprint(api_key: str) -> str:
    return hashlib.sha256(api_key.encode("utf-8")).hexdigest()[:20]


def _valid_api_key_fingerprint(api_key: str | None) -> str | None:
    """Fingerprint of a configured API key, or None for missing/unknown keys."""
    if not api_key:
        return None
    if not any(secrets.compare_digest(api_key, k) for k in _get_api_keys()):
        return None
    return _api_key_fingerprint(api_key)


def _is_auth_enabled() -> bool:
    """Check if API key authentication is enabled."""
    return os.getenv("KEHRNEL_AUTH_ENABLED", "true").lower() in ("true", "1", "yes")


class APIKeyAuthMiddleware(BaseHTTPMiddleware):
    """Middleware to validate API keys on requests."""

    async def dispatch(self, request: Request, call_next):
        path = request.url.path or ""
        catalog_headers = {
            "Cache-Control": "private, no-store",
            "Vary": "X-API-Key, X-HDL-Principal-Assertion",
        } if path in {"/v1/source-profiles", "/v1/architecture-resolution-inputs"} else {}
        # Skip if auth is disabled
        if not _is_auth_enabled():
            return await call_next(request)

        # Get API key from header
        api_key = request.headers.get("X-API-Key")
        valid_keys = _get_api_keys()

        if not api_key and request.method == "GET" and _is_public_path(path):
            try:
                bind_request_authority(request)
                enforce_delegator_route(request)
            except KehrnelError as exc:
                return JSONResponse(status_code=exc.status, content={"error": {"code": exc.code, "message": str(exc), "details": {}}}, headers=catalog_headers)
            response = await call_next(request)
            response.headers["Cache-Control"] = "private, no-store"
            response.headers["Vary"] = "X-API-Key, X-HDL-Principal-Assertion"
            return response

        if not valid_keys:
            # Fail closed: auth is enabled but no keys are configured.
            logging.getLogger("kehrnel.security").warning(
                "API auth enabled but no keys configured (KEHRNEL_API_KEYS)"
            )
            return JSONResponse(
                status_code=503,
                content={"error": {"code": "AUTH_MISCONFIGURED", "message": "Authentication is enabled but not configured"}},
                headers=catalog_headers,
            )

        if not api_key:
            return JSONResponse(
                status_code=401,
                content={"error": {"code": "UNAUTHORIZED", "message": "Invalid or missing API key"}},
                headers=catalog_headers,
            )
        # Check if key is valid using constant-time comparison
        key_valid = any(secrets.compare_digest(api_key, k) for k in valid_keys)
        if not key_valid:
            return JSONResponse(
                status_code=401,
                content={"error": {"code": "UNAUTHORIZED", "message": "Invalid or missing API key"}},
                headers=catalog_headers,
            )
        # Avoid using attacker-controlled headers directly for other controls.
        key_fingerprint = _api_key_fingerprint(api_key)
        request.state.authenticated_api_key = key_fingerprint
        request.state.rate_limit_key = f"key:{key_fingerprint}"
        try:
            bind_request_authority(request)
            enforce_delegator_route(request)
            normalized = path[3:] if path.startswith("/v1/") else path
            match = re.match(r"^/api/strategies/([^/]+)/([^/]+)(?:/|$)", normalized)
            if match:
                require_package(request, f"{match[1]}.{match[2]}")
        except KehrnelError as exc:
            return JSONResponse(status_code=exc.status, content={"error": {"code": exc.code, "message": str(exc), "details": {}}}, headers=catalog_headers)
        response = await call_next(request)
        if request.method == "GET" and (_is_public_path(path) or path in {"/v1/source-profiles", "/v1/architecture-resolution-inputs"}):
            response.headers["Cache-Control"] = "private, no-store"
            response.headers["Vary"] = "X-API-Key, X-HDL-Principal-Assertion"
        return response


class RateLimitMiddleware(BaseHTTPMiddleware):
    """Simple in-memory rate limiting middleware."""

    def __init__(self, app, requests_per_minute: int = 60, max_clients: int = 5000):
        super().__init__(app)
        self.requests_per_minute = requests_per_minute
        self.max_clients = max_clients
        self._request_counts: dict[str, list[float]] = {}

    async def dispatch(self, request: Request, call_next):
        # Skip rate limiting for public/doc/static paths.
        if _is_public_path(request.url.path or ""):
            return await call_next(request)

        # This middleware runs before APIKeyAuthMiddleware, so identify the caller here:
        # a valid configured key gets its own bucket; missing or unknown keys share the
        # client IP bucket, which keeps key-guessing attempts throttled.
        client_id = getattr(request.state, "rate_limit_key", None)
        if not client_id and _is_auth_enabled():
            fingerprint = _valid_api_key_fingerprint(request.headers.get("X-API-Key"))
            if fingerprint:
                client_id = f"key:{fingerprint}"
        if not client_id:
            ip = request.client.host if request.client else "unknown"
            client_id = f"ip:{ip}"

        current_time = time.time()
        window_start = current_time - 60  # 1 minute window

        # Bound memory growth from spoofed identities / high cardinality traffic.
        # Evict before creating the new bucket so the current caller is never the victim.
        if client_id not in self._request_counts and len(self._request_counts) >= self.max_clients:
            oldest_key = None
            oldest_ts = float("inf")
            for key, ts_list in self._request_counts.items():
                ts = ts_list[-1] if ts_list else 0.0
                if ts < oldest_ts:
                    oldest_ts = ts
                    oldest_key = key
            if oldest_key:
                self._request_counts.pop(oldest_key, None)

        # Clean old requests and get current count
        self._request_counts[client_id] = [
            t for t in self._request_counts.get(client_id, []) if t > window_start
        ]

        if len(self._request_counts[client_id]) >= self.requests_per_minute:
            return JSONResponse(
                status_code=429,
                content={"error": {"code": "RATE_LIMITED", "message": "Too many requests. Please try again later."}},
                headers={"Retry-After": "60"}
            )

        self._request_counts[client_id].append(current_time)
        return await call_next(request)


def _get_cors_origins() -> list[str]:
    """Get allowed CORS origins from environment."""
    origins_str = os.getenv("KEHRNEL_CORS_ORIGINS", "")
    if not origins_str:
        # Default: no CORS (same-origin only) in production
        # Set KEHRNEL_CORS_ORIGINS=* for development
        return []
    if origins_str == "*":
        return ["*"]
    return [o.strip() for o in origins_str.split(",") if o.strip()]


def _get_rate_limit() -> int:
    """Get rate limit from environment (requests per minute)."""
    try:
        return int(os.getenv("KEHRNEL_RATE_LIMIT", "60"))
    except ValueError:
        return 60


def _get_rate_limit_clients() -> int:
    """Max identities tracked by in-memory rate limiter."""
    try:
        return max(1000, int(os.getenv("KEHRNEL_RATE_LIMIT_MAX_CLIENTS", "5000")))
    except ValueError:
        return 5000


# ============================================================================
# Strategy Discovery
# ============================================================================

def _bundled_strategy_root() -> Path:
    return Path(__file__).resolve().parents[1] / "engine" / "strategies"


def _strategy_paths() -> list[Path]:
    paths = [_bundled_strategy_root()]
    extra = os.getenv("KEHRNEL_STRATEGY_PATHS")
    if extra:
        # os.pathsep (";" on Windows, ":" elsewhere) so drive letters such as D:\ survive.
        for sep in (os.pathsep, ","):
            if sep in extra:
                extra_paths = [p for p in extra.split(sep) if p]
                break
        else:
            extra_paths = [extra] if extra else []
        for part in extra_paths:
            if part:
                paths.append(Path(part))
    return paths


def _validate_startup_manifests(registry, manifests: list[StrategyManifest]) -> None:
    """Validate discovery before refreshing the release's bundled manifest cache.

    Bundled code is replaced by an application deployment. Persisted identities
    describe the previous release; they must not prevent that release upgrade.
    External registrations and replacements across package roots remain strict.
    This validation never modifies activations, history or package access rules.
    """
    bundled_root = _bundled_strategy_root().resolve()
    seen = {}

    def bundled_location(manifest):
        if not manifest or not manifest.pack_root:
            return None
        root = Path(manifest.pack_root)
        if root.name == "specification":
            root = root.parent
        root = root.resolve()
        return root if root.is_relative_to(bundled_root) else None

    for manifest in manifests:
        # Validate package contents even when refreshing a bundled identity.
        identity = registration_identity(manifest)
        if manifest.id in seen and seen[manifest.id] != identity:
            raise KehrnelError("STRATEGY_REGISTRATION_CONFLICT", 409,
                               "Discovered strategy id has conflicting immutable identities")
        seen[manifest.id] = identity
        existing = registry.get_manifest(manifest.id)
        location = bundled_location(manifest)
        if location is not None and location == bundled_location(existing):
            continue
        registry.validate_manifest_registration(manifest)


def validate_strategy_pack(manifest_data: dict, base_path: Path) -> list[str]:
    """Validate that a strategy pack has required assets and fields."""
    return validate_installed_pack(manifest_data, base_path)


def _seed_default_bundles(store: BundleStore):
    log = logging.getLogger("kehrnel.bundle.seed")
    try:
        bundles_dir = Path(__file__).resolve().parents[1] / "engine" / "strategies" / "openehr" / "rps_dual" / "bundles"
        if bundles_dir.exists():
            for path in bundles_dir.glob("*.json"):
                try:
                    data = json.loads(path.read_text(encoding="utf-8"))
                    store.save_bundle(data, mode="upsert")
                except Exception as exc:
                    log.warning("Skipping invalid default bundle %s: %s", path, exc)
                    continue
    except Exception as exc:
        log.warning("Default bundle seeding failed: %s", exc)
        return


def _load_manifests() -> tuple[list[StrategyManifest], list[dict[str, object]], dict[str, str]]:
    diagnostics: list[dict[str, object]] = []
    log = logging.getLogger("kehrnel.strategy.discovery")
    seen: set[str] = set()
    manifests: list[StrategyManifest] = []
    asset_dirs: dict[str, str] = {}
    for base in _strategy_paths():
        if not base.exists():
            continue
        for manifest_path in iter_strategy_manifest_paths(base):
            try:
                manifest = load_strategy_manifest(manifest_path)
                errors: list[str] = []
                if manifest.id in seen:
                    errors.append(f"Duplicate strategy id detected during discovery: {manifest.id}")
                # Retain loaded duplicates for batch identity validation. A
                # diagnostic alone must not hide a conflicting package at boot.
                manifest.pack_root = str(strategy_pack_root(manifest_path).resolve())
                manifests.append(manifest)
                if not errors:
                    seen.add(manifest.id)
                    asset_dirs[manifest.id] = str(strategy_pack_root(manifest_path))
                diagnostics.append(
                    {
                        "id": manifest.id,
                        "domain": manifest.domain,
                        "version": manifest.version,
                        "entrypoint": manifest.entrypoint,
                        "is_valid": not errors,
                        "validation_errors": errors,
                        "structured_diagnostics": [],
                        "paths": {
                            "manifest_path": str(manifest_path),
                            "base_dir": str(strategy_pack_root(manifest_path)),
                        },
                    }
                )
            except KehrnelError as exc:
                details = exc.details or {}
                identity = details.get("manifest") or {}
                errors = list(details.get("errors") or [str(exc)])
                log.error("Failed to load manifest %s: %s", manifest_path, exc)
                diagnostics.append(
                    {
                        "id": identity.get("id"),
                        "domain": identity.get("domain"),
                        "version": identity.get("version"),
                        "entrypoint": identity.get("entrypoint"),
                        "is_valid": False,
                        "validation_errors": errors,
                        "structured_diagnostics": details.get("diagnostics") or [],
                        "paths": {
                            "manifest_path": str(manifest_path),
                            "base_dir": str(strategy_pack_root(manifest_path)),
                        },
                    }
                )
            except Exception as exc:
                log.error("Failed to load manifest %s: %s", manifest_path, exc)
                diagnostics.append(
                    {
                        "id": None,
                        "domain": None,
                        "version": None,
                        "entrypoint": None,
                        "is_valid": False,
                        "validation_errors": [f"{manifest_path}: {exc}"],
                        "structured_diagnostics": [],
                        "paths": {
                            "manifest_path": str(manifest_path),
                            "base_dir": str(strategy_pack_root(manifest_path)),
                        },
                    }
                )
    return manifests, diagnostics, asset_dirs


def create_app(registry_path: str | None = None, bundle_path: str | None = None) -> FastAPI:
    _load_local_environment()
    from kehrnel.api.core.admin.activation_routes import router as activation_router
    from kehrnel.api.core.admin.ops_by_domain import router as ops_domain_router
    from kehrnel.api.core.admin.routes import router as admin_router
    from kehrnel.api.core.blueprints import router as blueprint_router
    from kehrnel.api.core.design_catalogs import router as design_catalog_router
    from kehrnel.api.domains.fhir.routes import router as fhir_domain_router
    from kehrnel.api.internal.routes import router as internal_runtime_router
    from kehrnel.api.domains.openehr.routes import router as openehr_domain_router
    from kehrnel.api.domains.snomedct.routes import router as snomedct_domain_router
    from kehrnel.api.domains.dicom.routes import router as dicom_domain_router
    from kehrnel.api.strategies.dicom.tiered_store.routes import router as dicom_tiered_store_router
    from kehrnel.api.strategies.openehr.rps_dual_ibm.routes import router as openehr_rps_dual_ibm_router
    from kehrnel.api.terminology.routes import router as terminology_router
    from kehrnel.api.strategies.openehr.rps_dual.routes import router as openehr_rps_dual_router

    # Disable built-in docs handlers so we can control the HTML (favicon, titles, etc.)
    # and keep behavior consistent for all generated docs pages.
    from fastapi import Depends
    from kehrnel.api.core.request_context import bind_request_scope

    app = FastAPI(
        title="Kehrnel Runtime",
        version=__version__,
        root_path=os.getenv("KEHRNEL_ROOT_PATH", ""),
        docs_url=None,
        redoc_url=None,
        openapi_url=None,
        swagger_ui_parameters={"favicon_url": "/favicon.ico"},
        # Every request carries its slot (x-kehrnel-strategy) and data store
        # (x-kehrnel-data-store) to the strategy runtime.
        dependencies=[Depends(bind_request_scope)],
    )

    # ========================================================================
    # Security Middleware (order matters - first added = last executed)
    # ========================================================================

    # Execution order for a request: CORS -> RateLimit -> APIKeyAuth -> routes.
    # 1. API Key Authentication
    if _is_auth_enabled():
        app.add_middleware(APIKeyAuthMiddleware)

    # 2. Rate Limiting
    rate_limit = _get_rate_limit()
    if rate_limit > 0:
        app.add_middleware(
            RateLimitMiddleware,
            requests_per_minute=rate_limit,
            max_clients=_get_rate_limit_clients(),
        )

    # 3. CORS Configuration
    cors_origins = _get_cors_origins()
    if cors_origins:
        allow_credentials = "*" not in cors_origins
        app.add_middleware(
            CORSMiddleware,
            allow_origins=cors_origins,
            allow_credentials=allow_credentials,
            allow_methods=["GET", "POST", "PUT", "DELETE", "PATCH", "OPTIONS"],
            allow_headers=["*"],
        )

    # ========================================================================
    # Runtime Setup
    # ========================================================================

    reg_path = registry_path or os.getenv("KEHRNEL_REGISTRY_PATH") or str(Path(".kehrnel_registry.json").resolve())
    bundle_dir = Path(bundle_path) if bundle_path else Path(".kehrnel/bundles")
    implementation_artifact_root = Path(
        os.getenv("KEHRNEL_IMPLEMENTATION_ARTIFACT_STORE_PATH")
        or (Path(reg_path).parent / ".kehrnel-artifacts")
    )
    app.state.implementation_artifact_store = FileImplementationArtifactStore(
        implementation_artifact_root
    )
    bundle_store = BundleStore(bundle_dir)
    _seed_default_bundles(bundle_store)
    bindings_resolver = load_bindings_resolver_from_env()
    # Registry backend: "mongodb" persists environments / activations / history in
    # MongoDB (KEHRNEL_REGISTRY_MONGODB_URI, KEHRNEL_REGISTRY_DATABASE); the JSON
    # file at reg_path is imported once when the MongoDB registry is empty.
    backend = (os.getenv("KEHRNEL_REGISTRY_BACKEND") or "file").strip().lower()
    registry_uri = os.getenv("KEHRNEL_REGISTRY_MONGODB_URI") or os.getenv("CORE_MONGODB_URL") or ""
    if backend == "mongodb" and registry_uri and not registry_path:
        from kehrnel.persistence.registry_mongo import MongoActivationRegistry

        registry = MongoActivationRegistry(
            registry_uri,
            os.getenv("KEHRNEL_REGISTRY_DATABASE") or "kehrnel_registry",
            import_from=Path(reg_path),
        )
    else:
        registry = FileActivationRegistry(Path(reg_path))
    runtime = StrategyRuntime(
        registry,
        bundle_store=bundle_store,
        bindings_resolver=bindings_resolver,
    )
    manifests, diagnostics, asset_dirs = _load_manifests()
    # Validate the entire discovery batch before changing registry state.
    _validate_startup_manifests(runtime.registry, manifests)
    policy_path = os.getenv("KEHRNEL_STRATEGY_ACCESS_FILE")
    if policy_path:
        resolved_policy = Path(policy_path).resolve()
        if any(Path(m.pack_root).resolve() == resolved_policy or Path(m.pack_root).resolve() in resolved_policy.parents for m in manifests):
            raise ValueError("Strategy access sidecar must be outside package roots")
    app.state.architecture_input_package_roots = tuple(m.pack_root for m in manifests if m.pack_root)
    app.state.strategy_access_policy = StrategyAccessPolicy.from_file(policy_path)
    app.state.api_key_authorities = load_authority_configuration()
    runtime.registry.clear_manifests()
    for manifest in manifests:
        runtime.register_manifest(manifest)
    app.state.strategy_runtime = runtime

    # Environment scoping note (ENGSEC-729 class): kehrnel does not have a user session model,
    # so multi-tenant isolation relies on API-key scoping (KEHRNEL_API_KEY_ENV_SCOPES) and/or
    # a single shared env id (KEHRNEL_DEFAULT_ENV_ID).
    if _is_auth_enabled():
        keys = _get_api_keys()
        env_scopes = (os.getenv("KEHRNEL_API_KEY_ENV_SCOPES") or "").strip()
        default_env = (
            os.getenv("KEHRNEL_DEFAULT_ENV_ID")
            or os.getenv("DEFAULT_ENV_ID")
            or os.getenv("ENV_ID")
            or ""
        ).strip()
        if not env_scopes and default_env and len(keys) > 1:
            logging.getLogger("kehrnel.security").warning(
                "Multiple API keys configured but no KEHRNEL_API_KEY_ENV_SCOPES set; "
                "all keys will share env_id=%s (no per-key environment isolation).",
                default_env,
            )

    jobs_store = None
    try:
        jobs_uri = (os.getenv("CORE_MONGODB_URL") or "").strip()
        jobs_db = (os.getenv("CORE_DATABASE_NAME") or "hdl_core").strip()
        jobs_collection = (os.getenv("KEHRNEL_JOBS_COLLECTION") or "synthetic_data_jobs").strip()
        if jobs_uri and jobs_db and jobs_collection:
            jobs_store = MongoSyntheticJobStore(
                uri=jobs_uri,
                database=jobs_db,
                collection=jobs_collection,
            )
    except Exception as exc:
        logging.getLogger("kehrnel.jobs").warning(
            "Store initialization failed; running with reduced persistence features: %s",
            exc,
        )
        jobs_store = None
    app.state.synthetic_job_manager = SyntheticJobManager.from_environment(runtime, store=jobs_store)
    @app.on_event("shutdown")
    async def _stop_synthetic_workers():
        await app.state.synthetic_job_manager.shutdown()

    app.state.strategy_diagnostics = diagnostics
    app.state.bundle_store = bundle_store
    app.state.strategy_asset_dirs = asset_dirs
    # Store allowed strategy paths for validation
    app.state.allowed_strategy_paths = [p.resolve() for p in _strategy_paths()]

    @app.on_event("startup")
    async def _recover_persisted_strategy_jobs() -> None:
        manager = getattr(app.state, "synthetic_job_manager", None)
        if manager is None:
            return
        mode = (os.getenv("KEHRNEL_JOBS_RECOVERY") or "fail").strip().lower()
        try:
            recovered = await manager.recover_incomplete_jobs(retry=mode == "retry")
            if recovered.get("found"):
                logging.getLogger("kehrnel.jobs").info("Recovered persisted jobs: %s", recovered)
        except Exception as exc:
            logging.getLogger("kehrnel.jobs").warning("Persisted job recovery failed: %s", exc)

    @app.on_event("startup")
    async def _init_default_ingestion_runtime() -> None:
        """
        Best-effort bootstrap for domain composition/synthetic endpoints that
        depend on app.state.flattener / app.state.unflattener.
        """
        if os.getenv("KEHRNEL_INIT_INGESTION_RUNTIME", "true").lower() not in ("1", "true", "yes"):
            return
        if getattr(app.state, "flattener", None) is not None and getattr(app.state, "unflattener", None) is not None:
            return
        try:
            from kehrnel.api.bridge.app.core.config import settings as bridge_settings
            from kehrnel.api.bridge.app.utils.config_runtime import apply_ingestion_config

            config_internal = {
                "apply_shortcuts": True,
                "source": {
                    "canonical_compositions_collection": bridge_settings.COMPOSITIONS_COLL_NAME,
                    "database_name": bridge_settings.MONGODB_DB,
                },
                "target": {
                    "compositions_collection": bridge_settings.FLAT_COMPOSITIONS_COLL_NAME,
                    "search_collection": bridge_settings.SEARCH_COMPOSITIONS_COLL_NAME,
                    "codes_collection": "_codes",
                    "shortcuts_collection": "_shortcuts",
                    "rebuilt_collection": bridge_settings.FLAT_COMPOSITIONS_COLL_NAME,
                    "database_name": bridge_settings.MONGODB_DB,
                },
            }
            await apply_ingestion_config(
                app=app,
                config=config_internal,
                mappings_inline=None,
                use_mappings_file=True,
                mappings_path=None,
            )
            logging.getLogger("kehrnel.bootstrap").info("Initialized default ingestion runtime")
        except Exception as exc:
            logging.getLogger("kehrnel.bootstrap").warning(
                "Could not initialize default ingestion runtime: %s", exc
            )

    def _filtered_openapi(request: Request) -> dict:
        schema = deepcopy(app.openapi())
        visible = set()
        for manifest in runtime.list_strategies():
            try:
                require_package(request, manifest.id)
                visible.add(manifest.id)
            except KehrnelError:
                pass
        domains = {m.domain.lower() for m in runtime.list_strategies() if m.id in visible}
        paths = {}
        for path, item in schema.get("paths", {}).items():
            normalized = path[3:] if path.startswith("/v1/") else path
            parts = normalized.strip("/").split("/")
            if parts[:2] == ["api", "strategies"] and len(parts) >= 4 and f"{parts[2]}.{parts[3]}" not in visible:
                continue
            if parts[:2] == ["api", "domains"] and len(parts) >= 3 and parts[2] not in domains:
                continue
            paths[path] = item
        schema["paths"] = paths
        return _prune_components(schema)

    def _prune_components(schema):
        # Retain only components transitively referenced by admitted paths.
        components = schema.get("components", {})
        seen = set()
        pending = []
        def references(value):
            if isinstance(value, dict):
                for key, child in value.items():
                    if key == "$ref" and isinstance(child, str) and child.startswith("#/components/"):
                        pending.append(child)
                    else:
                        references(child)
            elif isinstance(value, list):
                for child in value:
                    references(child)
        references(schema.get("paths", {}))
        references(schema.get("security", []))
        # Security requirement objects name schemes without a $ref.
        for name in components.get("securitySchemes", {}):
            pending.append("#/components/securitySchemes/" + name)
        kept = {}
        while pending:
            ref = pending.pop()
            if ref in seen:
                continue
            seen.add(ref)
            parts = ref.split("/")
            if len(parts) == 4:
                category, name = parts[2:]
                value = components.get(category, {}).get(name)
                if value is not None:
                    kept.setdefault(category, {})[name] = value
                    references(value)
        schema["components"] = kept
        return schema

    @app.get("/openapi.json", include_in_schema=False)
    async def scoped_openapi(request: Request):
        return JSONResponse(content=_filtered_openapi(request), headers={"Cache-Control": "private, no-store"})

    def _strategy_openapi(domain: str, strategy: str, request: Request) -> dict:
        domain_norm = (domain or "").strip().lower()
        strategy_norm = (strategy or "").strip().lower()
        if not domain_norm or not strategy_norm:
            raise HTTPException(status_code=400, detail="domain and strategy are required")
        full_strategy_id = f"{domain_norm}.{strategy_norm}"
        require_package(request, full_strategy_id)

        prefix = f"/api/strategies/{domain_norm}/{strategy_norm}/"
        schema = _filtered_openapi(request)
        paths = schema.get("paths", {}) or {}
        strategy_paths = {path: spec for path, spec in paths.items() if path.startswith(prefix)}
        description = f"Strategy-specific API documentation for {full_strategy_id}."
        if not strategy_paths:
            # Strategies such as fhir.resource_store serve their REST API through the
            # domain routes (/api/domains/<domain>/...: search, read, import,
            # terminology operations). Document those instead of returning nothing.
            domain_prefix = f"/api/domains/{domain_norm}/"
            strategy_paths = {path: spec for path, spec in paths.items() if path.startswith(domain_prefix)}
            description = (
                f"{full_strategy_id} is served through the {domain_norm} domain API "
                f"({domain_prefix}...). Select an activation variant with the "
                "X-Kehrnel-Variant header."
            )
        if not strategy_paths:
            raise HTTPException(status_code=404, detail=f"No API paths found for strategy: {full_strategy_id}")
        schema["paths"] = strategy_paths
        schema["info"] = {
            **(schema.get("info") or {}),
            "title": f"Kehrnel Strategy API - {full_strategy_id}",
            "description": description,
        }
        return _prune_components(schema)

    def _core_openapi(request: Request) -> dict:
        schema = _filtered_openapi(request)
        paths = schema.get("paths", {}) or {}
        core_paths = {
            path: spec
            for path, spec in paths.items()
            if not path.startswith("/api/strategies/")
        }
        schema["paths"] = core_paths
        schema["info"] = {
            **(schema.get("info") or {}),
            "title": "Kehrnel Core API",
            "description": "Core/runtime API documentation (non-domain, non-strategy).",
        }
        return _prune_components(schema)

    @app.get("/docs", include_in_schema=False)
    async def docs_root():
        return get_swagger_ui_html(
            openapi_url="/openapi.json",
            title="Kehrnel Docs",
            swagger_favicon_url="/favicon.ico",
        )

    @app.get("/redoc", include_in_schema=False)
    async def redoc_root():
        return get_redoc_html(
            openapi_url="/openapi.json",
            title="Kehrnel ReDoc",
            redoc_favicon_url="/favicon.ico",
        )

    def _domain_openapi(domain: str, request: Request) -> dict:
        domain_norm = (domain or "").strip().lower()
        if not domain_norm:
            raise HTTPException(status_code=400, detail="domain is required")
        prefix = f"/api/domains/{domain_norm}/"
        schema = _filtered_openapi(request)
        paths = schema.get("paths", {}) or {}
        domain_paths = {path: spec for path, spec in paths.items() if path.startswith(prefix)}
        if not domain_paths:
            raise HTTPException(status_code=404, detail=f"No API paths found for domain: {domain_norm}")
        schema["paths"] = domain_paths
        schema["info"] = {
            **(schema.get("info") or {}),
            "title": f"Kehrnel Domain API - {domain_norm}",
            "description": f"Domain API documentation for {domain_norm}.",
        }
        return _prune_components(schema)

    @app.get("/openapi/strategies/{domain}/{strategy}.json", include_in_schema=False)
    async def strategy_openapi(domain: str, strategy: str, request: Request):
        return JSONResponse(content=_strategy_openapi(domain, strategy, request))

    @app.get("/openapi/strategies/{strategy_id}.json", include_in_schema=False)
    async def strategy_openapi_by_id(strategy_id: str, request: Request):
        strategy_id_norm = (strategy_id or "").strip().lower()
        if "." not in strategy_id_norm:
            raise HTTPException(
                status_code=400,
                detail="strategy_id must be in '<domain>.<strategy>' format",
            )
        domain_norm, strategy_norm = strategy_id_norm.split(".", 1)
        return JSONResponse(content=_strategy_openapi(domain_norm, strategy_norm, request))

    @app.get("/docs/strategies/{domain}/{strategy}", include_in_schema=False)
    async def strategy_docs(domain: str, strategy: str, request: Request):
        domain_norm = (domain or "").strip().lower()
        strategy_norm = (strategy or "").strip().lower()
        _strategy_openapi(domain_norm, strategy_norm, request)
        full_strategy_id = f"{domain_norm}.{strategy_norm}"
        return get_swagger_ui_html(
            openapi_url=f"/openapi/strategies/{domain_norm}/{strategy_norm}.json",
            title=f"Kehrnel Docs - {full_strategy_id}",
            swagger_favicon_url="/favicon.ico",
        )

    @app.get("/openapi/core.json", include_in_schema=False)
    async def core_openapi(request: Request):
        return JSONResponse(content=_core_openapi(request))

    @app.get("/openapi/domains/{domain}.json", include_in_schema=False)
    async def domain_openapi(domain: str, request: Request):
        return JSONResponse(content=_domain_openapi(domain, request))

    @app.get("/docs/domains/{domain}", include_in_schema=False)
    async def domain_docs(domain: str, request: Request):
        domain_norm = (domain or "").strip().lower()
        _domain_openapi(domain_norm, request)
        return get_swagger_ui_html(
            openapi_url=f"/openapi/domains/{domain_norm}.json",
            title=f"Kehrnel Docs - domain {domain_norm}",
            swagger_favicon_url="/favicon.ico",
        )

    @app.get("/docs/core", include_in_schema=False)
    async def core_docs(request: Request):
        _core_openapi(request)
        return get_swagger_ui_html(
            openapi_url="/openapi/core.json",
            title="Kehrnel Docs - Core",
            swagger_favicon_url="/favicon.ico",
        )

    @app.get("/redoc/core", include_in_schema=False)
    async def core_redoc(request: Request):
        _core_openapi(request)
        return get_redoc_html(
            openapi_url="/openapi/core.json",
            title="Kehrnel ReDoc - Core",
            redoc_favicon_url="/favicon.ico",
        )

    @app.get("/redoc/strategies/{domain}/{strategy}", include_in_schema=False)
    async def strategy_redoc(domain: str, strategy: str, request: Request):
        domain_norm = (domain or "").strip().lower()
        strategy_norm = (strategy or "").strip().lower()
        _strategy_openapi(domain_norm, strategy_norm, request)
        full_strategy_id = f"{domain_norm}.{strategy_norm}"
        return get_redoc_html(
            openapi_url=f"/openapi/strategies/{domain_norm}/{strategy_norm}.json",
            title=f"Kehrnel ReDoc - {full_strategy_id}",
            redoc_favicon_url="/favicon.ico",
        )

    @app.get("/redoc/domains/{domain}", include_in_schema=False)
    async def domain_redoc(domain: str, request: Request):
        domain_norm = (domain or "").strip().lower()
        _domain_openapi(domain_norm, request)
        return get_redoc_html(
            openapi_url=f"/openapi/domains/{domain_norm}.json",
            title=f"Kehrnel ReDoc - domain {domain_norm}",
            redoc_favicon_url="/favicon.ico",
        )

    @app.exception_handler(KehrnelError)
    async def policy_error(request: Request, exc: KehrnelError):
        return await global_exception_handler(request, exc)

    @app.exception_handler(Exception)
    async def global_exception_handler(request: Request, exc: Exception):
        debug_enabled = os.getenv("KEHRNEL_DEBUG", "false").lower() in ("1", "true", "yes")
        code = "INTERNAL_ERROR"
        status = 500
        message = str(exc) if debug_enabled else "Internal server error"
        details = {}
        if isinstance(exc, KehrnelError):
            code = exc.code
            status = exc.status
            message = str(exc)
            details = getattr(exc, "details", {}) or {}
        elif isinstance(exc, ValueError):
            code = "INVALID_INPUT"
            status = 400
        elif isinstance(exc, KeyError):
            code = "NOT_FOUND"
            status = 404
        # Defense-in-depth: avoid leaking credentials / filesystem internals in exception messages.
        message = redact_sensitive(message) or message
        return JSONResponse(status_code=status, content={"error": {"code": code, "message": message, "details": details}})
    from kehrnel.api.domains.openehr.rest import build_rest_router
    from kehrnel.api.domains.openehr.identity import system_id
    system_id()  # Validate creating-system identity before accepting writes.
    app.include_router(build_rest_router())
    from kehrnel.api.mcp.routes import router as mcp_router
    app.include_router(mcp_router)
    @app.exception_handler(RequestValidationError)
    async def validation_exception_handler(request: Request, exc: RequestValidationError):
        # FHIR endpoints must return OperationOutcome (application/fhir+json), even
        # for request-body validation errors that fire before the route handler.
        if _is_fhir_route(request.url.path):
            from kehrnel.engine.strategies.fhir.resource_store.scripts.serialization import (
                operation_outcome,
            )
            detail = "; ".join(
                f"{'.'.join(str(p) for p in e.get('loc', []))}: {e.get('msg', 'invalid')}"
                for e in exc.errors()
            ) or "Invalid request body"
            return JSONResponse(
                status_code=422,
                media_type="application/fhir+json",
                content=operation_outcome(code="INVALID_INPUT", message=detail),
            )
        # Default behavior for non-FHIR routes.
        return JSONResponse(
            status_code=422,
            content={"detail": _json_safe_validation_value(exc.errors())},
        )

    runtime_routers = [
        admin_router,
        ops_domain_router,
        activation_router,
        fhir_domain_router,
        openehr_domain_router,
        snomedct_domain_router,
        dicom_domain_router,
        terminology_router,
        openehr_rps_dual_router,
        openehr_rps_dual_ibm_router,
        dicom_tiered_store_router,
    ]

    # Backward/forward compatibility:
    # - legacy clients call root paths (e.g. /environments/{env}/...)
    # - newer clients call versioned paths (e.g. /v1/environments/{env}/...)
    for router in runtime_routers:
        app.include_router(router)
        # HTTP aliases remain available; document the shared contract once so
        # explicit operation IDs identify a single OpenAPI operation.
        app.include_router(router, prefix="/v1", include_in_schema=False)

    # Internal runtime paths use explicit versioning in the router prefix to avoid
    # duplicate /v1 prefixes and keep the service-to-service contract stable.
    app.include_router(internal_runtime_router)

    @app.get("/", include_in_schema=False)
    async def root_redirect():
        return RedirectResponse(url="/guide/", status_code=307)

    app.include_router(blueprint_router, prefix="/v1")
    app.include_router(design_catalog_router, prefix="/v1")

    # Mount Docusaurus documentation if build exists
    docs_build_path = Path(__file__).resolve().parents[3] / "docs" / "website" / "build"
    if docs_build_path.exists():
        app.mount("/guide", StaticFiles(directory=str(docs_build_path), html=True), name="documentation")
        logging.getLogger("kehrnel.docs").info("Documentation mounted at /guide from %s", docs_build_path)
    else:
        @app.get("/guide", include_in_schema=False)
        @app.get("/guide/", include_in_schema=False)
        async def guide_not_built():
            # Keep this public and explicit: it avoids confusion when running the API without building docs.
            return HTMLResponse(
                status_code=200,
                content=(
                    "<html><head><title>kehrnel docs</title></head><body>"
                    "<h2>Documentation is not built</h2>"
                    "<p>The kehrnel runtime serves the static Docusaurus site from <code>docs/website/build</code>.</p>"
                    "<p>Build it with:</p>"
                    "<pre><code>cd docs/website\nnpm install\nnpm run build</code></pre>"
                    "<p>Then restart the API and open <code>/guide</code> again.</p>"
                    "</body></html>"
                ),
            )

    # Serve favicon for API docs (Swagger/ReDoc) and the mounted docs site.
    # Prefer the built asset, fall back to the Docusaurus static asset during dev.
    favicon_candidates = [
        docs_build_path / "img" / "favicon.png",
        Path(__file__).resolve().parents[3] / "docs" / "website" / "static" / "img" / "favicon.png",
    ]
    favicon_path = next((p for p in favicon_candidates if p.exists()), None)
    if favicon_path:
        @app.get("/favicon.ico", include_in_schema=False)
        async def favicon():
            return FileResponse(str(favicon_path), media_type="image/png")

    return app


@lru_cache(maxsize=1)
def _default_app() -> FastAPI:
    return create_app()


class _LazyFastAPIApp:
    """Delay app construction until the ASGI server or caller actually uses it."""

    async def __call__(self, scope, receive, send):
        await _default_app()(scope, receive, send)

    def __getattr__(self, name):
        return getattr(_default_app(), name)


app = _LazyFastAPIApp()


def main(argv: list[str] | None = None):
    import argparse

    default_host = os.getenv("KEHRNEL_API_HOST", "0.0.0.0")
    default_port = int(os.getenv("KEHRNEL_API_PORT", os.getenv("API_PORT", "8000")))
    default_reload = os.getenv("KEHRNEL_API_RELOAD", "false").lower() in ("1", "true", "yes")

    parser = argparse.ArgumentParser(description="Run kehrnel API server.")
    parser.add_argument("--host", default=default_host, help=f"Bind host (default: {default_host})")
    parser.add_argument("--port", type=int, default=default_port, help=f"Bind port (default: {default_port})")
    parser.add_argument("--reload", action="store_true", default=default_reload, help="Enable auto-reload")
    args = parser.parse_args(argv)

    import uvicorn
    uvicorn.run("kehrnel.api.app:app", host=args.host, port=args.port, reload=args.reload)
