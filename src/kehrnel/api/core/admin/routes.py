"""
Admin/runtime API for strategy discovery and environment operations.
"""
import json
import os
import tempfile
import secrets
import logging
import ipaddress
import base64
from importlib.metadata import PackageNotFoundError, version as package_version
from traceback import extract_tb
from pathlib import Path
from fastapi import APIRouter, Request, Body, Query, Response
from kehrnel.api.core import request_context
from fastapi.encoders import jsonable_encoder
from fastapi.responses import JSONResponse, FileResponse
from typing import Any, Dict, List
import yaml
from lxml import etree
from bson import ObjectId
from bson.binary import Binary, UuidRepresentation

from kehrnel.engine.core.manifest import StrategyManifest
from kehrnel.engine.core.errors import KehrnelError
from kehrnel.engine.core.bundle_store import BundleStore
from kehrnel.engine.core.pack_loader import load_strategy
from kehrnel.engine.core.strategy_portfolio import load_strategy_portfolio
from kehrnel.contracts.strategy_portfolio import StrategyPortfolio
from kehrnel.engine.core.source_profiles import load_source_profile_catalog
from kehrnel.engine.core.source_categories import load_source_category_catalog
from kehrnel.engine.core.outcome_catalog import (
    IndustryOutcomeCatalogError,
    load_bundled_industry_outcome_catalog,
)
from kehrnel.engine.core.blueprint_templates import (
    BlueprintTemplateCatalogError,
    ReferenceArchitectureInstantiationError,
    instantiate_reference_architecture,
)
from kehrnel.engine.core.strategy_candidate_compiler import (
    StrategyCompilationError,
    compile_strategy_candidate,
)
from kehrnel.engine.core.semantic_execution_planner import compile_semantic_execution_plan
from kehrnel.engine.core.context_object_definitions import load_context_object_definition_catalog
from kehrnel.engine.core.access_planner import compile_architecture_proposal
from kehrnel.engine.core.architecture_plan_compiler import (
    ArchitectureResolutionError,
    compile_architecture_resolution,
    load_architecture_resolution_inputs,
)
from kehrnel.contracts.architecture_foundation import (
    ArchitectureResolutionInputCatalog,
    ArchitectureResolutionRequest,
    ArchitectureResolutionResult,
    ImplementationPackage,
    SolutionBlueprint,
)
from kehrnel.contracts.implementation_package_build import (
    ImplementationPackageBuildRequest,
)
from kehrnel.contracts.implementation_package_activation import (
    ApprovedStrategyActivationSpecification,
    ImplementationPackageActivationReceipt,
    ImplementationPackageActivationRequest,
)
from kehrnel.contracts.implementation_package_installation import (
    ImplementationPackageInstallationRequest,
    ImplementationPackageInstallationStage,
)
from kehrnel.contracts.implementation_package_materialization import (
    ImplementationPackageMaterializationReceipt,
    ImplementationPackageMaterializationRequest,
)
from kehrnel.contracts.implementation_package_preparation import (
    ImplementationPackagePreparationReadiness,
    ImplementationPackagePreparationReadinessRequest,
)
from kehrnel.contracts.implementation_package_preparation_execution import (
    ImplementationPackagePreparationExecutionReceipt,
    ImplementationPackagePreparationExecutionRequest,
)
from kehrnel.contracts.implementation_package_runtime_execution import (
    ImplementationPackageRuntimeExecutionReceipt,
    ImplementationPackageRuntimeExecutionRequest,
    ImplementationPackageRuntimeExecutionResponse,
)
from kehrnel.contracts.implementation_package_promotion import (
    ImplementationPackagePromotionReceipt,
    ImplementationPackagePromotionRequest,
)
from kehrnel.contracts.implementation_package_operational_readiness import (
    ImplementationPackageOperationalReadinessReceipt,
    ImplementationPackageOperationalReadinessRequest,
)
from kehrnel.contracts.implementation_package_deployment import (
    ImplementationPackageDeploymentReceipt,
    ImplementationPackageDeploymentRequest,
    ImplementationPackageDeploymentStatus,
    ImplementationPackageRollbackReceipt,
    ImplementationPackageRollbackRequest,
)
from kehrnel.contracts.implementation_package_observation import ImplementationPackageOperationalObservationHistory, ImplementationPackageOperationalObservationReceipt, ImplementationPackageOperationalObservationRequest, ImplementationPackageOperationalObservationTriggerRequest
from kehrnel.engine.core.implementation_package_builder import (
    ImplementationPackageBuildError,
    build_implementation_package,
)
from kehrnel.engine.core.implementation_package_activation import (
    ImplementationPackageActivationError,
    activate_implementation_package_strategies,
)
from kehrnel.contracts.implementation_package_proof import (
    ImplementationPackageProofEvidence,
    ImplementationPackageProofRequest,
    ImplementationPackageProofRun,
)
from kehrnel.engine.core.implementation_package_proof import (
    run_implementation_package_proof,
)
from kehrnel.engine.core.implementation_artifact_store import (
    ImplementationArtifactConflict,
    ImplementationArtifactNotFound,
)
from kehrnel.engine.core.implementation_package_installation import (
    ImplementationPackageInstallationError,
    stage_implementation_package_installation,
)
from kehrnel.engine.core.implementation_package_materialization import (
    ImplementationPackageMaterializationError,
    build_package_assembly,
    materialize_implementation_package,
)
from kehrnel.engine.core.implementation_package_preparation import (
    ImplementationPackagePreparationError,
    assess_implementation_package_preparation_readiness,
)
from kehrnel.engine.core.implementation_package_preparation_execution import (
    ImplementationPackagePreparationExecutionError,
    execute_implementation_package_preparation,
)
from kehrnel.engine.core.implementation_package_runtime_execution import (
    ImplementationPackageRuntimeExecutionError,
    execute_implementation_package_runtime_contract,
)
from kehrnel.engine.core.implementation_package_promotion import (
    ImplementationPackagePromotionError,
    promote_implementation_package,
)
from kehrnel.engine.core.implementation_package_operational_readiness import (
    ImplementationPackageOperationalReadinessError,
    assess_implementation_package_operational_readiness,
)
from kehrnel.engine.core.implementation_package_deployment import (
    ImplementationPackageDeploymentError,
    deploy_implementation_package,
    get_implementation_package_deployment_status,
    rollback_implementation_package,
)
from kehrnel.engine.core.implementation_package_observation import (
    ImplementationPackageOperationalObservationError,
    get_implementation_package_observation_history,
    observe_implementation_package_operation,
    trigger_implementation_package_operational_observation,
)
from kehrnel.engine.core.implementation_package_proof import ImplementationPackageProofEvidenceNotFound, PROOF_EVIDENCE_STORE
from kehrnel.engine.core.blueprint_canonicalization import (
    canonicalize_solution_blueprint,
)
from kehrnel.contracts.blueprint_canonicalization import (
    SolutionBlueprintCanonicalizationResult,
)
from kehrnel.contracts.access_planning import ArchitectureProposal
from kehrnel.contracts.semantic_execution import (
    ContextObjectDefinitionCatalog,
    SemanticExecutionPlan,
    SemanticExecutionPlanningRequest,
)
from kehrnel.contracts.mapping_ir import (
    MappingCatalog,
    MappingSimulationRequest,
    MappingSimulationResult,
)
from kehrnel.contracts.outcome_catalog import IndustryOutcomeCatalog
from kehrnel.engine.core.mapping_executor import simulate_mapping
from kehrnel.engine.core.mappings import load_mapping_catalog
from kehrnel.contracts.source_architecture import ReferenceArchitectureInstantiationRequest, ReferenceArchitectureInstantiationResult, SourceCategoryCatalog, SourceProfileCatalog, StrategyCandidate, StrategyCompilationRequest

from kehrnel.api.common.delegated_principal import require_package, require_runtime_package, request_authority
from kehrnel.engine.common.mapping.mapping_engine import apply_mapping
from kehrnel.engine.common.mapping.handlers.csv_handler import CSVHandler
from kehrnel.engine.common.mapping.handlers.xml_handler import XMLHandler
from kehrnel.engine.common.mapping.utils.expr import evaluate as eval_expr
from kehrnel.engine.domains.openehr.templates.parser import TemplateParser
from kehrnel.engine.domains.openehr.templates.generator import kehrnelGenerator
from kehrnel.engine.domains.openehr.templates.validator import kehrnelValidator
from kehrnel.api.bridge.app.core.config import settings as bridge_settings
from kehrnel.engine.core.redaction import redact_sensitive
from kehrnel.contracts.deployment_configuration import DeploymentCompilationRequest
from kehrnel.engine.core.deployment_configuration import compile_deployment_configuration
from kehrnel.engine.core.deployment_identity import SUPPORTED_STRATEGIES, package_identity


from kehrnel.contracts.deployment_configuration import DeploymentCompilationRequest
from kehrnel.engine.core.deployment_configuration import compile_deployment_configuration
from kehrnel.engine.core.deployment_identity import SUPPORTED_STRATEGIES, package_identity

router = APIRouter()
logger = logging.getLogger(__name__)

RPS_DUAL_STRATEGY_IDS = {"openehr.rps_dual", "openehr.rps_dual_ibm"}




def _is_rps_dual_strategy_id(strategy_id: Any) -> bool:
    return str(strategy_id or "").strip().lower() in RPS_DUAL_STRATEGY_IDS


@router.post("/strategies/{strategy_id}/deployment-config/compile")
async def compile_strategy_deployment(strategy_id: str, request: Request, body: DeploymentCompilationRequest):
    """Compile supplied configuration only; never activate or connect to a target database."""
    try:
        _require_admin_access(request)
        rt = getattr(request.app.state, "strategy_runtime", None)
        manifest = require_package(request, strategy_id, "strategy:compile")
        return await compile_deployment_configuration(manifest, body)
    except Exception as exc:
        return _error_response(exc)



ALLOWED_DOC_EXTENSIONS = {".xml", ".csv", ".cda", ".json", ".txt", ".hl7"}
ALLOWED_DOC_MIME_TYPES = {
    "application/xml",
    "text/xml",
    "text/csv",
    "application/csv",
    "application/json",
    "text/json",
    "text/plain",
    "application/hl7-v2",
    "application/octet-stream",
}


def _validate_upload_metadata(upload, allowed_exts: set[str], allowed_mimes: set[str]) -> str:
    filename = (getattr(upload, "filename", None) or "").strip()
    if not filename:
        raise KehrnelError(code="INVALID_INPUT", status=400, message="document filename is required")
    if filename != filename.strip():
        raise KehrnelError(code="INVALID_INPUT", status=400, message="Invalid document filename")
    if ".." in filename or "/" in filename or "\\" in filename or "\0" in filename:
        raise KehrnelError(code="INVALID_INPUT", status=400, message="Invalid document filename")

    ext = Path(filename).suffix.lower()
    if ext not in allowed_exts:
        raise KehrnelError(code="INVALID_INPUT", status=400, message="Unsupported document file type")

    content_type = (getattr(upload, "content_type", None) or "").lower()
    if content_type and content_type not in allowed_mimes:
        raise KehrnelError(code="INVALID_INPUT", status=400, message="Unsupported document content type")

    return filename


def _error_response(exc: Exception) -> JSONResponse:
    debug_enabled = os.getenv("KEHRNEL_DEBUG", "false").lower() in ("1", "true", "yes")
    code = "INTERNAL_ERROR"
    status = 500
    details = {}
    if hasattr(exc, "code"):
        code = getattr(exc, "code")
        status = getattr(exc, "status", status)
        details = getattr(exc, "details", {}) or {}
    elif isinstance(exc, KeyError):
        status = 404
        code = "NOT_FOUND"
    elif isinstance(exc, ValueError):
        status = 400
        code = "INVALID_INPUT"
    elif isinstance(exc, NotImplementedError):
        status = 422
        code = "AQL_FEATURE_UNSUPPORTED"
        details = {}
        exc = KehrnelError(
            code=code,
            status=status,
            message="The AQL query uses a feature this Kehrnel build does not support.",
        )
    if debug_enabled or status < 500 or code == "JOB_MEMORY_PRESSURE":
        message = str(exc)
    else:
        message = "Internal server error"
    # Avoid leaking secrets or filesystem internals (absolute paths) via error strings.
    message = redact_sensitive(message) or message
    headers = {"Retry-After": "30"} if code in {"JOBS_BUSY", "JOB_MEMORY_PRESSURE"} else None
    return JSONResponse(status_code=status, headers=headers, content={"error": {"code": code, "message": message, "details": details}})


def _json_safe_binary(value: bytes) -> Dict[str, str]:
    return {
        "$binary": base64.b64encode(bytes(value)).decode("ascii"),
        "encoding": "base64",
    }


def _json_safe(payload: Any) -> Any:
    """Encode runtime payloads so BSON/ObjectId values do not break API responses."""
    def encode_binary(value: Binary):
        try:
            return str(value.as_uuid(UuidRepresentation.STANDARD))
        except ValueError:
            return _json_safe_binary(value)

    return jsonable_encoder(payload, custom_encoder={ObjectId: str, Binary: encode_binary, bytes: _json_safe_binary})


def _require_admin_access(request: Request) -> None:
    """Require authenticated admin API key for privileged routes."""
    auth_enabled = os.getenv("KEHRNEL_AUTH_ENABLED", "true").lower() in ("1", "true", "yes")
    if not auth_enabled:
        # Auth is globally disabled for this runtime (dev/test mode).
        return

    api_key = (request.headers.get("x-api-key") or "").strip()
    if not api_key:
        raise KehrnelError(code="UNAUTHORIZED", status=401, message="Invalid or missing API key")

    valid_keys = [k.strip() for k in (os.getenv("KEHRNEL_API_KEYS", "") or "").split(",") if k.strip()]
    if not valid_keys or not any(secrets.compare_digest(api_key, k) for k in valid_keys):
        raise KehrnelError(code="UNAUTHORIZED", status=401, message="Invalid or missing API key")

    # Optional stricter admin key separation; fallback to KEHRNEL_API_KEYS when unset.
    admin_keys = [k.strip() for k in (os.getenv("KEHRNEL_ADMIN_API_KEYS", "") or "").split(",") if k.strip()]
    if admin_keys and not any(secrets.compare_digest(api_key, k) for k in admin_keys):
        raise KehrnelError(code="FORBIDDEN", status=403, message="Admin privileges required")


def _local_developer_runtime_allowed(request: Request, env_id: str) -> bool:
    """An opt-in isolated loopback workspace, never a production authorization bypass."""
    from urllib.parse import urlsplit
    if os.getenv("KEHRNEL_LOCAL_DEVELOPER_RUNTIME", "false").lower() != "true":
        return False
    uri = urlsplit(os.getenv("CORE_MONGODB_URL", ""))
    if (uri.scheme != "mongodb" or uri.hostname not in {"127.0.0.1", "localhost", "::1"}
            or uri.username or uri.password or "," in uri.netloc
            or uri.query or uri.fragment or uri.path not in {"", "/"}
            or os.getenv("CORE_DATABASE_NAME") != "hdl_dev_core" or env_id != "env-hdl-developer"):
        return False
    key = (request.headers.get("x-api-key") or "").strip()
    keys = [k.strip() for k in os.getenv("KEHRNEL_API_KEYS", "").split(",") if k.strip()]
    scopes = _parse_api_key_env_scopes()
    return bool(key and any(secrets.compare_digest(key, k) for k in keys)
                and scopes.get(key) == [env_id])


def _require_environment_runtime_access(request: Request, env_id: str) -> None:
    if not _local_developer_runtime_allowed(request, env_id):
        _require_admin_access(request)
    _require_env_access(request, env_id)


def _parse_api_key_env_scopes() -> dict[str, object]:
    return request_context.parse_api_key_env_scopes()


def _default_env_id() -> str | None:
    return request_context.default_env_id()


def _env_access_allowed(request: Request, env_id: str) -> bool:
    return request_context.env_access_allowed(request, env_id)


def _require_env_access(request: Request, env_id: str) -> None:
    if not _env_access_allowed(request, env_id):
        raise KehrnelError(
            code="FORBIDDEN",
            status=403,
            message=f"Access to env_id={env_id} is not permitted for this API key.",
        )


def _global_scope_allowed(request: Request) -> bool:
    """True when the key may act on process-wide state shared by every environment.

    With KEHRNEL_API_KEY_ENV_SCOPES configured only keys scoped to "*" qualify, so a
    tenant key limited to its own env_id can never reconfigure other tenants.
    Only when the variable is unset is the runtime single-tenant and admin access
    sufficient; a set-but-empty or invalid policy fails closed.
    """
    auth_enabled = os.getenv("KEHRNEL_AUTH_ENABLED", "true").lower() in ("1", "true", "yes")
    if not auth_enabled:
        return True
    if not (os.getenv("KEHRNEL_API_KEY_ENV_SCOPES") or "").strip():
        return True
    scopes = _parse_api_key_env_scopes()
    api_key = (request.headers.get("x-api-key") or "").strip()
    if not api_key:
        return False
    return any(secrets.compare_digest(api_key, str(key)) and scope == "*" for key, scope in scopes.items())


def _require_global_admin_access(request: Request) -> None:
    """Admin key with unrestricted environment scope (for process-wide runtime config)."""
    _require_admin_access(request)
    if not _global_scope_allowed(request):
        raise KehrnelError(
            code="FORBIDDEN",
            status=403,
            message="This operation changes runtime-wide configuration and requires an unscoped admin API key.",
        )


def _truthy_env(name: str, default: str = "false") -> bool:
    return (os.getenv(name, default) or "").strip().lower() in ("1", "true", "yes")


def _trusted_proxy_identity_enabled() -> bool:
    return _truthy_env("KEHRNEL_TRUST_PROXY_IDENTITY", "false")


def _trusted_proxy_networks() -> list[ipaddress.IPv4Network | ipaddress.IPv6Network]:
    """
    Parse trusted proxy CIDRs from KEHRNEL_TRUSTED_PROXY_CIDRS.
    Empty means no proxy source is trusted for identity headers.
    """
    raw = (os.getenv("KEHRNEL_TRUSTED_PROXY_CIDRS") or "").strip()
    if not raw:
        return []
    networks: list[ipaddress.IPv4Network | ipaddress.IPv6Network] = []
    for item in raw.split(","):
        value = item.strip()
        if not value:
            continue
        try:
            networks.append(ipaddress.ip_network(value, strict=False))
        except ValueError:
            logger.warning("Ignoring invalid trusted proxy CIDR: %s", value)
    return networks


def _is_trusted_proxy_source(request: Request) -> bool:
    """
    Only trust identity headers when request source IP is from configured proxy CIDRs.
    """
    client_host = ((request.client.host if request.client else "") or "").strip()
    if not client_host:
        return False
    try:
        client_ip = ipaddress.ip_address(client_host)
    except ValueError:
        return False
    trusted_networks = _trusted_proxy_networks()
    if not trusted_networks:
        return False
    return any(client_ip in network for network in trusted_networks)


def _request_identity(request: Request) -> dict[str, str | None]:
    """
    Read user/team identity propagated by trusted upstream proxy (HDL backend).
    Headers are ignored unless KEHRNEL_TRUST_PROXY_IDENTITY=true.
    """
    api_key_fingerprint = getattr(request.state, "authenticated_api_key", None)
    user_id = None
    team_id = None
    user_role = None
    if _trusted_proxy_identity_enabled() and _is_trusted_proxy_source(request):
        user_id = (
            request.headers.get("x-user-id")
            or request.headers.get("x-auth-user")
            or request.headers.get("x-forwarded-user")
            or None
        )
        team_id = (
            request.headers.get("x-team-id")
            or request.headers.get("x-org-id")
            or request.headers.get("x-workspace-id")
            or None
        )
        user_role = request.headers.get("x-user-role") or None
        user_id = (user_id or "").strip() or None
        team_id = (team_id or "").strip() or None
        user_role = ((user_role or "").strip().lower() or None)
    elif _trusted_proxy_identity_enabled():
        logger.warning(
            "Ignoring forwarded identity headers from untrusted source ip=%s",
            request.client.host if request.client else None,
        )
    return {
        "api_key_fingerprint": api_key_fingerprint,
        "user_id": user_id,
        "team_id": team_id,
        "user_role": user_role,
    }


def _enforce_synthetic_team_scope(identity: dict[str, str | None], job: dict[str, Any]) -> None:
    """
    Optional second-level isolation: restrict synthetic jobs to caller team.
    Team scope is enforced only when KEHRNEL_SYNTHETIC_ENFORCE_TEAM_SCOPE=true.
    """
    if not _truthy_env("KEHRNEL_SYNTHETIC_ENFORCE_TEAM_SCOPE", "false"):
        return
    if identity.get("user_role") == "admin":
        return
    job_team = (str(job.get("team_id") or "").strip() or None)
    if not job_team:
        return
    caller_team = (identity.get("team_id") or "").strip() or None
    if not caller_team or not secrets.compare_digest(caller_team, job_team):
        raise KehrnelError(
            code="FORBIDDEN",
            status=403,
            message="This job belongs to a different team.",
        )


def _get_max_upload_bytes() -> int:
    try:
        return max(1024 * 1024, int(os.getenv("KEHRNEL_MAX_UPLOAD_BYTES", str(10 * 1024 * 1024))))
    except ValueError:
        return 10 * 1024 * 1024


def _get_max_opt_bytes() -> int:
    try:
        return max(1024 * 1024, int(os.getenv("KEHRNEL_MAX_OPT_BYTES", str(5 * 1024 * 1024))))
    except ValueError:
        return 5 * 1024 * 1024


def _history_summary(rt, env_id: str, domain: str):
    history_entries = rt.registry.list_history(env_id, domain) if hasattr(rt.registry, "list_history") else []
    recent = history_entries[-3:] if history_entries else []

    def _safe_entry(entry):
        activation = (entry or {}).get("activation") or {}
        return {
            "activation_id": activation.get("activation_id"),
            "strategy_id": activation.get("strategy_id"),
            "version": activation.get("version"),
            "manifest_digest": activation.get("manifest_digest"),
            "config_hash": activation.get("config_hash"),
            "timestamp": (entry or {}).get("timestamp"),
            "reason": (entry or {}).get("reason"),
        }

    return {"count": len(history_entries or []), "recent": [_safe_entry(e) for e in recent]}


def _sync_bridge_openehr_settings_from_activation(rt, activation) -> None:
    """
    Keep bridge domain-scoped openEHR API routes aligned with strategy-pack config.
    This is global process state (bridge API is not env-scoped), so the latest activation wins.
    """
    try:
        if os.getenv("KEHRNEL_ENABLE_LEGACY_GLOBAL_SYNC", "false").lower() not in ("1", "true", "yes"):
            return
        # Hard safety guard: bridge global sync is allowed only for a dedicated default env.
        default_env = _default_env_id()
        if not default_env or (activation.env_id or "").strip() != default_env:
            logger.warning(
                "Skipping bridge global sync for env_id=%s (default env is %s)",
                getattr(activation, "env_id", None),
                default_env,
            )
            return

        cfg = activation.config or {}
        collections = cfg.get("collections") or {}

        comp_name = ((collections.get("compositions") or {}).get("name") or "").strip()
        search_name = ((collections.get("search") or {}).get("name") or "").strip()
        ehr_name = ((collections.get("ehr") or {}).get("name") or "").strip()
        contrib_name = ((collections.get("contributions") or {}).get("name") or "").strip()
        if comp_name:
            bridge_settings.COMPOSITIONS_COLL_NAME = comp_name
            bridge_settings.FLAT_COMPOSITIONS_COLL_NAME = comp_name
        if search_name:
            bridge_settings.SEARCH_COMPOSITIONS_COLL_NAME = search_name
            bridge_settings.search_config.search_collection = search_name
        if ehr_name:
            bridge_settings.EHR_COLL_NAME = ehr_name
        if contrib_name:
            bridge_settings.EHR_CONTRIBUTIONS_COLL = contrib_name

        # DB selection priority: strategy config database > bindings(db.name) > unchanged.
        # The strategy-owned database is mandatory at activation; a connection binding's
        # default database (often the environment's working or platform database) must not
        # receive clinical data.
        db_name = cfg.get("database") if isinstance(cfg.get("database"), str) and cfg.get("database").strip() else None
        if not db_name:
            db_bindings = (getattr(activation, "bindings", None) or {}).get("db") or {}
            if isinstance(db_bindings, dict):
                db_name = db_bindings.get("name")
        if not db_name and getattr(activation, "bindings_ref", None) and getattr(rt, "resolver", None):
            try:
                resolved = rt.resolver.resolve(
                    bindings_ref=activation.bindings_ref,
                    env_id=activation.env_id,
                    domain=activation.domain,
                    strategy_id=activation.strategy_id,
                    operation="activate",
                    context={"activation_config": cfg},
                )
                db_name = ((resolved or {}).get("db") or {}).get("name")
            except Exception:
                db_name = None
        if db_name:
            bridge_settings.MONGODB_DB = db_name
    except Exception:
        # Never break activation because bridge sync failed.
        return


async def _initialize_activation_artifacts(rt, env_id: str, activation) -> Dict[str, Any]:
    """Provision declared seeds, initialize each store, then check readiness."""
    from kehrnel.engine.core import store_setup
    manifest = rt.registry.get_manifest(activation.strategy_id)
    if not rt._uses_mongodb(manifest):
        return {"artifacts": None, "dictionaries": None, "seed": None, "readiness": None}
    activation_block = getattr(manifest, "activation", None)
    seed_declared = bool(getattr(activation_block, "seed", None))
    readiness_op = getattr(activation_block, "readiness_op", None)
    stores = rt._activation_data_stores(env_id, activation, manifest)
    results = []
    seed_result = readiness_result = None
    for store in stores:
        if store_setup.is_ready(store, activation, manifest):
            continue
        try:
            if seed_declared:
                seed_result = await rt.provision_activation_seed(env_id, activation, data_store=store['id'])
                if seed_result and seed_result.get("ok") is False:
                    raise KehrnelError("DATA_STORE_SEED_INCOMPLETE", 409, "Declared seed provisioning did not complete.")
            for step in store_setup.STEPS:
                result = await store_setup.setup_step(rt, env_id, activation.domain, store['id'], step)
            results.append(result)
            if seed_declared and readiness_op:
                readiness_result = await rt.dispatch(env_id, "op", {
                    "domain": activation.domain, "data_store": store['id'],
                    "op": readiness_op, "payload": {},
                })
                if isinstance(readiness_result, dict) and readiness_result.get("ok") is False:
                    raise KehrnelError("DATA_STORE_SEED_NOT_READY", 409, "The seeded store did not pass its readiness check.")
        except Exception as exc:
            message = str(exc) if isinstance(exc, KehrnelError) and exc.code.startswith('DATA_STORE_') else 'Data store initialization failed. Review setup in Strategy Studio.'
            if seed_declared:
                fresh, _ = rt._require_activation(env_id, activation.domain)
                if fresh.activation_id == activation.activation_id and fresh.config_hash == activation.config_hash:
                    current = rt._activation_data_stores(env_id, fresh, manifest)
                    rt._save_data_stores(env_id, fresh, [
                        {**item, 'setup': {**(item.get('setup') or {}), 'status': 'blocked', 'message': message}}
                        if item['id'] == store['id'] and item.get('release') == store.get('release') else item
                        for item in current
                    ])
            return {"artifacts": {"ok": False, "warning": message}, "dictionaries": {"ok": False, "warning": message},
                    "data_stores": results, "seed": seed_result, "readiness": readiness_result}
    return {"artifacts": {"ok": True}, "dictionaries": {"ok": True}, "data_stores": results,
            "seed": seed_result, "readiness": readiness_result}


def _load_mapping_payload(mapping_raw: str) -> Dict[str, Any]:
    """Parse mapping payload from YAML first, then JSON fallback."""
    if not mapping_raw or not str(mapping_raw).strip():
        raise KehrnelError(code="INVALID_INPUT", status=400, message="mapping payload is required")
    try:
        parsed = yaml.safe_load(mapping_raw)
        if isinstance(parsed, dict):
            return parsed
    except Exception:
        pass
    try:
        parsed_json = json.loads(mapping_raw)
        if isinstance(parsed_json, dict):
            return parsed_json
    except Exception as exc:
        raise KehrnelError(code="INVALID_INPUT", status=400, message=f"Invalid mapping payload: {exc}") from exc
    raise KehrnelError(code="INVALID_INPUT", status=400, message="mapping payload must decode to an object")


def _pick_source_handler(source_path: Path):
    handlers = [CSVHandler(), XMLHandler()]
    for handler in handlers:
        if handler.can_handle(source_path):
            return handler
    raise KehrnelError(
        code="UNSUPPORTED_MEDIA_TYPE",
        status=415,
        message=f"Unsupported source format for '{source_path.name}'",
    )


def _compat_flat_map_from_path_mapping(mapping: Dict[str, Any], source_tree: etree._Element) -> Dict[str, Dict[str, Any]]:
    """
    Fallback converter for path-keyed YAML mappings.
    Supports direct path rules like:
      /a/b/c: "constant: foo"
      /a/b/c:
        xpath: //...
        map: {a: b}
        default: x
        when: "..."
      /a/b/c:
        template: "{{ xpath('//...') }}"
    Ignores dynamic/template append rules and meta sections.
    """
    if not isinstance(mapping, dict):
        return {}

    ns = ((mapping.get("_metadata") or {}).get("namespaces") or {}) if isinstance(mapping.get("_metadata"), dict) else {}
    if not isinstance(ns, dict) or not ns:
        ns = XMLHandler.NS_DEFAULT

    def _xpath(expr: str):
        try:
            res = source_tree.xpath(expr, namespaces=ns)
        except Exception:
            return None
        if not res:
            return None
        if len(res) == 1:
            item = res[0]
            return item.text if isinstance(item, etree._Element) else item
        vals = []
        for item in res:
            vals.append(item.text if isinstance(item, etree._Element) else item)
        return vals

    out: Dict[str, Dict[str, Any]] = {}
    reserved_prefixes = ("_metadata", "_options", "_preprocessing", "_inputs", "_hints", "_gui")

    for raw_path, rule in mapping.items():
        if not isinstance(raw_path, str):
            continue
        if raw_path.startswith(reserved_prefixes):
            continue
        # dynamic append/template keys are not directly representable in flat_map
        if raw_path.startswith('_"') or "{append}" in raw_path or "{i}" in raw_path:
            continue

        path = raw_path.lstrip("/")
        literal = None

        if isinstance(rule, str):
            if rule.startswith("constant:"):
                literal = rule.split("constant:", 1)[1].strip()
            else:
                literal = rule
        elif isinstance(rule, (int, float, bool)):
            literal = rule
        elif isinstance(rule, dict):
            when = rule.get("when")
            if when and not eval_expr(str(when), row={"_xml": True}, vars={"xpath": _xpath}):
                continue

            if "template" in rule:
                try:
                    from kehrnel.engine.common.mapping.utils.jinja_env import env as JINJA
                    rendered = JINJA.from_string(str(rule.get("template") or "")).render({"xpath": _xpath})
                    literal = rendered
                except Exception:
                    literal = None
            elif "xpath" in rule:
                literal = _xpath(str(rule.get("xpath") or ""))
                if isinstance(literal, list):
                    literal = literal[0] if literal else None
            m = rule.get("map")
            if isinstance(m, dict) and literal is not None:
                literal = m.get(str(literal), literal)

            if (literal is None or str(literal).strip() == "") and "default" in rule:
                literal = rule.get("default")

        if literal is None:
            continue
        out[path] = {"literal": literal}

    return out


def _apply_flat_map_safe(gen: kehrnelGenerator, composition: Dict[str, Any], flat_map: Dict[str, Dict[str, Any]]) -> Dict[str, int]:
    """Best-effort application for compatibility maps; skips malformed/non-leaf paths."""
    set_fn = getattr(gen, "set_at_path", None) or getattr(gen, "_set_value_at_path", None)
    if set_fn is None:
        raise KehrnelError(code="INTERNAL_ERROR", status=500, message="Generator has no path setter")

    applied = 0
    skipped = 0
    for path, spec in (flat_map or {}).items():
        if not isinstance(spec, dict) or "literal" not in spec:
            continue
        try:
            set_fn(composition, path, spec["literal"])
            applied += 1
        except Exception:
            skipped += 1
            continue
    return {"applied": applied, "skipped": skipped}


def _transform_document_with_mapping(source_path: Path, mapping: Dict[str, Any], opt_path: Path) -> Dict[str, Any]:
    """
    Build canonical composition from source document using mapping + OPT.
    Uses the same generator/mapping pipeline as kehrnel-map CLI.
    """
    tpl = TemplateParser(opt_path)
    gen = kehrnelGenerator(tpl)
    handler = _pick_source_handler(source_path)
    source_tree = handler.load_source(source_path)
    groups = handler.preprocess_mapping_new(mapping, source_tree)
    if not groups:
        raise KehrnelError(code="INVALID_INPUT", status=400, message="Mapping produced no groups")

    first_group = groups[0]
    flat_map = first_group.get("map") or {}
    used_compat_fallback = False
    if not isinstance(flat_map, dict) or not flat_map:
        # Compatibility fallback for path-keyed mappings used in HDL.
        flat_map = _compat_flat_map_from_path_mapping(mapping, source_tree)
        used_compat_fallback = True
    if not isinstance(flat_map, dict) or not flat_map:
        raise KehrnelError(
            code="INVALID_INPUT",
            status=400,
            message="Mapping produced no path rules",
            details={"hint": "Provide mappings.* grammar or path-keyed rules with xpath/template/constant entries."},
        )

    composition = gen.generate_minimal()
    if used_compat_fallback:
        stats = _apply_flat_map_safe(gen, composition, flat_map)
        if stats.get("applied", 0) <= 0:
            raise KehrnelError(
                code="INVALID_INPUT",
                status=400,
                message="Mapping rules could not be applied to target template paths",
                details=stats,
            )
    else:
        composition = apply_mapping(gen, flat_map, composition)
    composition = gen._normalize_for_rm(composition)
    composition = gen._prune_incomplete_datavalues(composition)
    if bool(first_group.get("prune_empty")):
        gen._prune_empty(composition)
    return composition


@router.get("/strategies", response_model=Dict[str, List[StrategyManifest]])
async def list_strategies(request: Request):
    try:
        rt = getattr(request.app.state, "strategy_runtime", None)
        if not rt:
            return {"strategies": []}
        manifests = []
        for m in rt.list_strategies():
            try:
                require_package(request, m.id)
            except KehrnelError:
                continue
            m_dict = m.model_dump()
            if m.pack_root:
                m_dict.update(request.app.state.strategy_access_policy.reference(m).as_dict())
            # expose pack spec meta (but not full spec body) for clients
            if hasattr(m, "pack_spec") and m.pack_spec:
                m_dict["pack_spec_meta"] = {
                    "has_spec": True,
                    "encoding_profiles": [p.get("id") for p in (m.pack_spec or {}).get("encodingProfiles", []) if isinstance(p, dict)],
                    "stores": [(s or {}).get("role") or (s or {}).get("destinationType") for s in (m.pack_spec or {}).get("storage", {}).get("stores", []) if isinstance(s, dict)],
                }
                m_dict.pop("pack_spec", None)
            manifests.append(m_dict)
        return {"strategies": manifests}
    except Exception as exc:
        return _error_response(exc)


@router.post("/architecture-proposals/compile", response_model=ArchitectureProposal)
async def architecture_proposals_compile(payload: StrategyCompilationRequest):
    """Compile a source-aware strategy and its minimal justified access fabric."""

    try:
        return compile_architecture_proposal(payload)
    except Exception as exc:
        return _error_response(exc)


@router.get("/strategy-portfolio", response_model=StrategyPortfolio)
async def strategy_portfolio():
    """Return the product delivery track for every bundled strategy."""

    return load_strategy_portfolio()




@router.get("/source-categories", response_model=SourceCategoryCatalog)
async def source_categories():
    """Return product-neutral industry source categories."""

    return load_source_category_catalog()


def _if_none_match_matches(value: str | None, etag: str) -> bool:
    """Apply the weak comparison required for ``If-None-Match`` on GET."""

    if not value:
        return False
    for candidate in value.split(","):
        candidate = candidate.strip()
        if candidate == "*":
            return True
        if candidate.startswith("W/"):
            candidate = candidate[2:].lstrip()
        if candidate == etag:
            return True
    return False


@router.get("/outcome-catalog", response_model=IndustryOutcomeCatalog)
async def outcome_catalog(request: Request, response: Response):
    """Return the versioned outcome, reference architecture, and demo graph."""

    try:
        catalog = load_bundled_industry_outcome_catalog()
    except IndustryOutcomeCatalogError:
        return _error_response(
            KehrnelError(
                code="OUTCOME_CATALOG_UNAVAILABLE",
                status=503,
                message="The industry outcome catalog is unavailable",
            )
        )

    etag = f'"{catalog.artifact_ref.digest}"'
    cache_headers = {"ETag": etag, "Cache-Control": "private, max-age=60"}
    if _if_none_match_matches(request.headers.get("if-none-match"), etag):
        return Response(status_code=304, headers=cache_headers)
    response.headers.update(cache_headers)
    return catalog


@router.post(
    "/reference-architectures/{architecture_id}/instantiate",
    response_model=ReferenceArchitectureInstantiationResult,
)
async def instantiate_catalog_reference_architecture(
    architecture_id: str,
    body: ReferenceArchitectureInstantiationRequest,
):
    """Derive an editable Blueprint without persisting or activating anything."""

    if architecture_id != body.reference_architecture_ref.id:
        return _error_response(
            KehrnelError(
                code="REFERENCE_ARCHITECTURE_REFERENCE_MISMATCH",
                status=400,
                message=(
                    "The path architecture id and referenceArchitectureRef.id "
                    "must match."
                ),
            )
        )
    try:
        catalog = load_bundled_industry_outcome_catalog()
        return instantiate_reference_architecture(body, catalog=catalog)
    except IndustryOutcomeCatalogError:
        return _error_response(
            KehrnelError(
                code="OUTCOME_CATALOG_UNAVAILABLE",
                status=503,
                message="The industry outcome catalog is unavailable",
            )
        )
    except BlueprintTemplateCatalogError:
        return _error_response(
            KehrnelError(
                code="BLUEPRINT_TEMPLATE_CATALOG_UNAVAILABLE",
                status=503,
                message="The Solution Blueprint template catalog is unavailable",
            )
        )
    except ReferenceArchitectureInstantiationError as exc:
        return _error_response(exc)


@router.post(
    "/implementation-packages/build",
    response_model=ImplementationPackage,
    response_model_exclude_none=True,
)
async def build_canonical_implementation_package(
    request: Request,
    body: ImplementationPackageBuildRequest,
):
    """Build a content-addressed package from the expected canonical plan."""

    try:
        package = build_implementation_package(body)
        resolution = compile_architecture_resolution(body.resolution_request)
        assembly = build_package_assembly(package, body, resolution)
        store = request.app.state.implementation_artifact_store
        store.put_package(package)
        store.put_package_assembly(assembly)
        return package
    except ImplementationPackageBuildError as exc:
        return _error_response(
            KehrnelError(
                code=exc.code,
                status=exc.status,
                message=str(exc),
            )
        )
    except ImplementationArtifactConflict as exc:
        return _error_response(
            KehrnelError(
                code="IMPLEMENTATION_ARTIFACT_CONFLICT",
                status=409,
                message=str(exc),
            )
        )


@router.get(
    "/implementation-packages/{package_id}/versions/{version}",
    response_model=ImplementationPackage,
    response_model_exclude_none=True,
)
async def get_implementation_package(
    package_id: str,
    version: str,
    request: Request,
):
    """Retrieve one durably stored Implementation Package."""

    try:
        return request.app.state.implementation_artifact_store.find_package(
            package_id,
            version,
        )
    except ImplementationArtifactNotFound as exc:
        return _error_response(
            KehrnelError(
                code="IMPLEMENTATION_PACKAGE_NOT_FOUND",
                status=404,
                message=str(exc),
            )
        )
    except ImplementationArtifactConflict as exc:
        return _error_response(
            KehrnelError(
                code="IMPLEMENTATION_ARTIFACT_CONFLICT",
                status=409,
                message=str(exc),
            )
        )


@router.post(
    "/implementation-package-proofs/run",
    response_model=ImplementationPackageProofRun,
    response_model_exclude_none=True,
)
async def run_canonical_implementation_package_proof(
    request: Request,
    body: ImplementationPackageProofRequest,
):
    """Run bounded qualification and durably retain its evidence."""

    store = request.app.state.implementation_artifact_store
    try:
        persisted = store.get_package(body.package.artifact_ref)
        if persisted != body.package:
            raise ImplementationArtifactConflict(
                "The submitted package differs from its persisted artifact."
            )
        return run_implementation_package_proof(body, store=store)
    except ImplementationArtifactNotFound as exc:
        return _error_response(
            KehrnelError(
                code="IMPLEMENTATION_PACKAGE_NOT_FOUND",
                status=404,
                message=str(exc),
            )
        )
    except ImplementationArtifactConflict as exc:
        return _error_response(
            KehrnelError(
                code="IMPLEMENTATION_ARTIFACT_CONFLICT",
                status=409,
                message=str(exc),
            )
        )
@router.get(
    "/implementation-package-proof-evidence/{evidence_id}/versions/{version}",
    response_model=ImplementationPackageProofEvidence,
    response_model_exclude_none=True,
)
async def get_implementation_package_proof_evidence(
    evidence_id: str,
    version: str,
    request: Request,
):
    """Retrieve immutable qualification evidence from durable storage."""

    try:
        return request.app.state.implementation_artifact_store.get(
            evidence_id,
            version,
        )
    except ImplementationArtifactNotFound as exc:
        return _error_response(
            KehrnelError(
                code="IMPLEMENTATION_PACKAGE_PROOF_EVIDENCE_NOT_FOUND",
                status=404,
                message=str(exc),
            )
        )
    except ImplementationArtifactConflict as exc:
        return _error_response(
            KehrnelError(
                code="IMPLEMENTATION_ARTIFACT_CONFLICT",
                status=409,
                message=str(exc),
            )
        )


@router.post(
    "/environments/{env_id}/implementation-package-installations/stage",
    response_model=ImplementationPackageInstallationStage,
    response_model_exclude_none=True,
)
async def stage_canonical_implementation_package(
    env_id: str,
    request: Request,
    body: ImplementationPackageInstallationRequest,
):
    """Stage a qualified package for one tenant sandbox without executing it."""

    try:
        _require_admin_access(request)
        _require_env_access(request, env_id)
        runtime = getattr(request.app.state, "strategy_runtime", None)
        if runtime is None or runtime.registry.get_environment(env_id) is None:
            raise ImplementationPackageInstallationError(
                "IMPLEMENTATION_ENVIRONMENT_NOT_FOUND",
                f"Environment '{env_id}' does not exist.",
                status=404,
            )
        return stage_implementation_package_installation(
            env_id,
            body,
            store=request.app.state.implementation_artifact_store,
        )
    except ImplementationArtifactNotFound as exc:
        return _error_response(
            KehrnelError(
                code="IMPLEMENTATION_ARTIFACT_NOT_FOUND",
                status=404,
                message=str(exc),
            )
        )
    except ImplementationPackageInstallationError as exc:
        return _error_response(
            KehrnelError(code=exc.code, status=exc.status, message=str(exc))
        )
@router.get(
    "/environments/{env_id}/implementation-package-installations/"
    "{installation_id}/versions/{version}",
    response_model=ImplementationPackageInstallationStage,
    response_model_exclude_none=True,
)
async def get_canonical_implementation_package_stage(
    env_id: str,
    installation_id: str,
    version: str,
    request: Request,
):
    """Retrieve a tenant-scoped package installation stage."""

    try:
        _require_admin_access(request)
        _require_env_access(request, env_id)
        stage = request.app.state.implementation_artifact_store.find_installation_stage(
            installation_id,
            version,
        )
        if stage.environment_id != env_id:
            raise ImplementationArtifactNotFound(
                f"Installation stage '{installation_id}@{version}' is not stored."
            )
        return stage
    except ImplementationArtifactNotFound as exc:
        return _error_response(
            KehrnelError(
                code="IMPLEMENTATION_PACKAGE_INSTALLATION_NOT_FOUND",
                status=404,
                message=str(exc),
            )
        )
    except ImplementationArtifactConflict as exc:
        return _error_response(
            KehrnelError(
                code="IMPLEMENTATION_ARTIFACT_CONFLICT",
                status=409,
                message=str(exc),
            )
        )


@router.post(
    "/environments/{env_id}/implementation-package-installations/materialize",
    response_model=ImplementationPackageMaterializationReceipt,
    response_model_exclude_none=True,
)
async def materialize_canonical_implementation_package(
    env_id: str,
    request: Request,
    body: ImplementationPackageMaterializationRequest,
):
    """Retain and verify a staged package closure without executing its plans."""

    try:
        _require_admin_access(request)
        _require_env_access(request, env_id)
        runtime = getattr(request.app.state, "strategy_runtime", None)
        if runtime is None or runtime.registry.get_environment(env_id) is None:
            raise ImplementationPackageMaterializationError(
                "IMPLEMENTATION_ENVIRONMENT_NOT_FOUND",
                f"Environment '{env_id}' does not exist.",
                status=404,
            )
        return materialize_implementation_package(
            env_id,
            body,
            store=request.app.state.implementation_artifact_store,
        )
    except ImplementationArtifactNotFound as exc:
        return _error_response(
            KehrnelError(
                code="IMPLEMENTATION_ARTIFACT_NOT_FOUND",
                status=404,
                message=str(exc),
            )
        )
    except ImplementationPackageMaterializationError as exc:
        return _error_response(
            KehrnelError(code=exc.code, status=exc.status, message=str(exc))
        )
    except ImplementationArtifactConflict as exc:
        return _error_response(
            KehrnelError(
                code="IMPLEMENTATION_ARTIFACT_CONFLICT",
                status=409,
                message=str(exc),
            )
        )
@router.get(
    "/environments/{env_id}/implementation-package-materializations/"
    "{materialization_id}/versions/{version}",
    response_model=ImplementationPackageMaterializationReceipt,
    response_model_exclude_none=True,
)
async def get_canonical_implementation_package_materialization(
    env_id: str,
    materialization_id: str,
    version: str,
    request: Request,
):
    """Retrieve a durable tenant-scoped artifact materialization receipt."""

    try:
        _require_admin_access(request)
        _require_env_access(request, env_id)
        receipt = request.app.state.implementation_artifact_store.find_materialization_receipt(
            materialization_id,
            version,
        )
        if receipt.environment_id != env_id:
            raise ImplementationArtifactNotFound(
                f"Materialization '{materialization_id}@{version}' is not stored."
            )
        return receipt
    except ImplementationArtifactNotFound as exc:
        return _error_response(
            KehrnelError(
                code="IMPLEMENTATION_PACKAGE_MATERIALIZATION_NOT_FOUND",
                status=404,
                message=str(exc),
            )
        )
    except ImplementationArtifactConflict as exc:
        return _error_response(
            KehrnelError(
                code="IMPLEMENTATION_ARTIFACT_CONFLICT",
                status=409,
                message=str(exc),
            )
        )


@router.post(
    "/environments/{env_id}/implementation-package-preparation/readiness",
    response_model=ImplementationPackagePreparationReadiness,
    response_model_exclude_none=True,
)
async def assess_canonical_implementation_package_preparation_readiness(
    env_id: str,
    request: Request,
    body: ImplementationPackagePreparationReadinessRequest,
):
    """Review tenant activation inputs without activating or executing strategies."""

    try:
        _require_admin_access(request)
        _require_env_access(request, env_id)
        runtime = request.app.state.strategy_runtime
        return assess_implementation_package_preparation_readiness(
            env_id,
            body,
            store=request.app.state.implementation_artifact_store,
            runtime=runtime,
        )
    except ImplementationArtifactNotFound as exc:
        return _error_response(
            KehrnelError(
                code="IMPLEMENTATION_ARTIFACT_NOT_FOUND",
                status=404,
                message=str(exc),
            )
        )
    except ImplementationPackagePreparationError as exc:
        return _error_response(
            KehrnelError(code=exc.code, status=exc.status, message=str(exc))
        )
    except ImplementationArtifactConflict as exc:
        return _error_response(
            KehrnelError(
                code="IMPLEMENTATION_ARTIFACT_CONFLICT",
                status=409,
                message=str(exc),
            )
        )


@router.get(
    "/environments/{env_id}/implementation-package-preparation-readiness/"
    "{readiness_id}/versions/{version}",
    response_model=ImplementationPackagePreparationReadiness,
    response_model_exclude_none=True,
)
async def get_canonical_implementation_package_preparation_readiness(
    env_id: str,
    readiness_id: str,
    version: str,
    request: Request,
):
    """Retrieve a durable tenant-scoped preparation readiness assessment."""

    try:
        _require_admin_access(request)
        _require_env_access(request, env_id)
        readiness = request.app.state.implementation_artifact_store.find_preparation_readiness(
            readiness_id,
            version,
        )
        if readiness.environment_id != env_id:
            raise ImplementationArtifactNotFound(
                f"Preparation readiness '{readiness_id}@{version}' is not stored."
            )
        return readiness
    except ImplementationArtifactNotFound as exc:
        return _error_response(
            KehrnelError(
                code="IMPLEMENTATION_PACKAGE_PREPARATION_READINESS_NOT_FOUND",
                status=404,
                message=str(exc),
            )
        )
    except ImplementationArtifactConflict as exc:
        return _error_response(
            KehrnelError(
                code="IMPLEMENTATION_ARTIFACT_CONFLICT",
                status=409,
                message=str(exc),
            )
        )


@router.post(
    "/environments/{env_id}/implementation-package-activations/run",
    response_model=ImplementationPackageActivationReceipt,
    response_model_exclude_none=True,
)
async def activate_canonical_implementation_package(
    env_id: str,
    request: Request,
    body: ImplementationPackageActivationRequest,
):
    """Persist exact approvals and idempotently activate package strategies."""

    try:
        _require_admin_access(request)
        _require_env_access(request, env_id)
        return await activate_implementation_package_strategies(
            env_id,
            body,
            store=request.app.state.implementation_artifact_store,
            runtime=request.app.state.strategy_runtime,
        )
    except ImplementationArtifactNotFound as exc:
        return _error_response(
            KehrnelError(
                code="IMPLEMENTATION_ARTIFACT_NOT_FOUND",
                status=404,
                message=str(exc),
            )
        )
    except ImplementationPackageActivationError as exc:
        return _error_response(
            KehrnelError(code=exc.code, status=exc.status, message=str(exc))
        )
    except ImplementationArtifactConflict as exc:
        return _error_response(
            KehrnelError(
                code="IMPLEMENTATION_ARTIFACT_CONFLICT",
                status=409,
                message=str(exc),
            )
        )
    except Exception as exc:
        return _error_response(exc)


@router.post(
    "/environments/{env_id}/implementation-package-preparation-executions/run",
    response_model=ImplementationPackagePreparationExecutionReceipt,
    response_model_exclude_none=True,
)
async def execute_canonical_implementation_package_preparation(
    env_id: str,
    request: Request,
    body: ImplementationPackagePreparationExecutionRequest,
):
    """Apply package preparation setup without moving data or running a contract."""

    try:
        _require_admin_access(request)
        _require_env_access(request, env_id)
        return await execute_implementation_package_preparation(
            env_id,
            body,
            store=request.app.state.implementation_artifact_store,
            runtime=request.app.state.strategy_runtime,
        )
    except ImplementationArtifactNotFound as exc:
        return _error_response(
            KehrnelError(
                code="IMPLEMENTATION_ARTIFACT_NOT_FOUND",
                status=404,
                message=str(exc),
            )
        )
    except ImplementationPackagePreparationExecutionError as exc:
        return _error_response(
            KehrnelError(code=exc.code, status=exc.status, message=str(exc))
        )
    except ImplementationArtifactConflict as exc:
        return _error_response(
            KehrnelError(
                code="IMPLEMENTATION_ARTIFACT_CONFLICT",
                status=409,
                message=str(exc),
            )
        )
    except Exception as exc:
        return _error_response(exc)


@router.post(
    "/environments/{env_id}/implementation-package-runtime-executions/run",
    response_model=ImplementationPackageRuntimeExecutionResponse,
    response_model_exclude_none=True,
)
async def execute_canonical_implementation_package_runtime_contract(
    env_id: str,
    request: Request,
    body: ImplementationPackageRuntimeExecutionRequest,
):
    """Execute one governed query or authoritative-write route from the exact package."""

    try:
        _require_admin_access(request)
        _require_env_access(request, env_id)
        return await execute_implementation_package_runtime_contract(
            env_id,
            body,
            store=request.app.state.implementation_artifact_store,
            runtime=request.app.state.strategy_runtime,
        )
    except ImplementationArtifactNotFound as exc:
        return _error_response(
            KehrnelError(
                code="IMPLEMENTATION_ARTIFACT_NOT_FOUND",
                status=404,
                message=str(exc),
            )
        )
    except ImplementationPackageRuntimeExecutionError as exc:
        return _error_response(
            KehrnelError(code=exc.code, status=exc.status, message=str(exc))
        )
    except ImplementationArtifactConflict as exc:
        return _error_response(
            KehrnelError(
                code="IMPLEMENTATION_ARTIFACT_CONFLICT",
                status=409,
                message=str(exc),
            )
        )
    except Exception as exc:
        return _error_response(exc)


@router.post(
    "/environments/{env_id}/implementation-package-promotions/run",
    response_model=ImplementationPackagePromotionReceipt,
    response_model_exclude_none=True,
)
async def promote_canonical_implementation_package(
    env_id: str,
    request: Request,
    body: ImplementationPackagePromotionRequest,
):
    """Approve an exactly proven package revision as a release candidate."""

    try:
        _require_admin_access(request)
        _require_env_access(request, env_id)
        return promote_implementation_package(
            env_id,
            body,
            store=request.app.state.implementation_artifact_store,
        )
    except ImplementationArtifactNotFound as exc:
        return _error_response(
            KehrnelError(
                code="IMPLEMENTATION_ARTIFACT_NOT_FOUND",
                status=404,
                message=str(exc),
            )
        )
    except ImplementationPackagePromotionError as exc:
        return _error_response(
            KehrnelError(code=exc.code, status=exc.status, message=str(exc))
        )
    except ImplementationArtifactConflict as exc:
        return _error_response(
            KehrnelError(
                code="IMPLEMENTATION_ARTIFACT_CONFLICT",
                status=409,
                message=str(exc),
            )
        )
    except Exception as exc:
        return _error_response(exc)


@router.post(
    "/environments/{env_id}/implementation-package-operational-readiness/assess",
    response_model=ImplementationPackageOperationalReadinessReceipt,
    response_model_exclude_none=True,
)
async def assess_canonical_implementation_package_operational_readiness(
    env_id: str,
    request: Request,
    body: ImplementationPackageOperationalReadinessRequest,
):
    """Review an exact promoted candidate without deploying it."""

    try:
        _require_admin_access(request)
        _require_env_access(request, env_id)
        return assess_implementation_package_operational_readiness(
            env_id,
            body,
            store=request.app.state.implementation_artifact_store,
        )
    except ImplementationArtifactNotFound as exc:
        return _error_response(
            KehrnelError(
                code="IMPLEMENTATION_ARTIFACT_NOT_FOUND",
                status=404,
                message=str(exc),
            )
        )
    except ImplementationPackageOperationalReadinessError as exc:
        return _error_response(
            KehrnelError(code=exc.code, status=exc.status, message=str(exc))
        )
    except ImplementationArtifactConflict as exc:
        return _error_response(
            KehrnelError(
                code="IMPLEMENTATION_ARTIFACT_CONFLICT",
                status=409,
                message=str(exc),
            )
        )
    except Exception as exc:
        return _error_response(exc)


@router.post(
    "/environments/{env_id}/implementation-package-deployments/run",
    response_model=ImplementationPackageDeploymentReceipt,
    response_model_exclude_none=True,
)
async def deploy_canonical_implementation_package(
    env_id: str,
    request: Request,
    body: ImplementationPackageDeploymentRequest,
):
    """Make an operationally-ready package the environment's active release."""

    try:
        _require_admin_access(request)
        _require_env_access(request, env_id)
        return deploy_implementation_package(
            env_id,
            body,
            store=request.app.state.implementation_artifact_store,
        )
    except ImplementationArtifactNotFound as exc:
        return _error_response(
            KehrnelError(
                code="IMPLEMENTATION_ARTIFACT_NOT_FOUND",
                status=404,
                message=str(exc),
            )
        )
    except ImplementationPackageDeploymentError as exc:
        return _error_response(
            KehrnelError(code=exc.code, status=exc.status, message=str(exc))
        )
    except ImplementationArtifactConflict as exc:
        return _error_response(
            KehrnelError(
                code="IMPLEMENTATION_PACKAGE_ACTIVE_RELEASE_CONFLICT",
                status=409,
                message=str(exc),
            )
        )
    except Exception as exc:
        return _error_response(exc)


@router.post(
    "/environments/{env_id}/implementation-package-deployments/rollback",
    response_model=ImplementationPackageRollbackReceipt,
    response_model_exclude_none=True,
)
async def rollback_canonical_implementation_package(
    env_id: str,
    request: Request,
    body: ImplementationPackageRollbackRequest,
):
    """Revert the currently active package release binding."""

    try:
        _require_admin_access(request)
        _require_env_access(request, env_id)
        return rollback_implementation_package(
            env_id,
            body,
            store=request.app.state.implementation_artifact_store,
        )
    except ImplementationArtifactNotFound as exc:
        return _error_response(
            KehrnelError(
                code="IMPLEMENTATION_ARTIFACT_NOT_FOUND",
                status=404,
                message=str(exc),
            )
        )
    except ImplementationPackageDeploymentError as exc:
        return _error_response(
            KehrnelError(code=exc.code, status=exc.status, message=str(exc))
        )
    except ImplementationArtifactConflict as exc:
        return _error_response(
            KehrnelError(
                code="IMPLEMENTATION_PACKAGE_ACTIVE_RELEASE_CONFLICT",
                status=409,
                message=str(exc),
            )
        )
    except Exception as exc:
        return _error_response(exc)


@router.post(
    "/environments/{env_id}/implementation-package-operational-observations/run",
    response_model=ImplementationPackageOperationalObservationReceipt,
    response_model_exclude_none=True,
)
async def observe_canonical_implementation_package_operation(
    env_id: str,
    request: Request,
    body: ImplementationPackageOperationalObservationRequest,
):
    """Record health and release drift for one expected active deployment."""

    try:
        _require_admin_access(request)
        _require_env_access(request, env_id)
        return await observe_implementation_package_operation(
            env_id,
            body,
            store=request.app.state.implementation_artifact_store,
            runtime=request.app.state.strategy_runtime,
        )
    except ImplementationArtifactNotFound as exc:
        return _error_response(
            KehrnelError(
                code="IMPLEMENTATION_ARTIFACT_NOT_FOUND",
                status=404,
                message=str(exc),
            )
        )
    except ImplementationPackageOperationalObservationError as exc:
        return _error_response(
            KehrnelError(code=exc.code, status=exc.status, message=str(exc))
        )
    except ImplementationArtifactConflict as exc:
        return _error_response(
            KehrnelError(
                code="IMPLEMENTATION_ARTIFACT_CONFLICT",
                status=409,
                message=str(exc),
            )
        )
    except Exception as exc:
        return _error_response(exc)


@router.post(
    "/environments/{env_id}/implementation-package-operational-observations/trigger",
    response_model=ImplementationPackageOperationalObservationReceipt,
    response_model_exclude_none=True,
)
async def trigger_canonical_implementation_package_operational_observation(
    env_id: str,
    request: Request,
    body: ImplementationPackageOperationalObservationTriggerRequest,
):
    """Run one retry-safe observation slot from an external scheduler."""

    try:
        _require_admin_access(request)
        _require_env_access(request, env_id)
        return await trigger_implementation_package_operational_observation(
            env_id,
            body,
            store=request.app.state.implementation_artifact_store,
            runtime=request.app.state.strategy_runtime,
        )
    except ImplementationArtifactNotFound as exc:
        return _error_response(
            KehrnelError(
                code="IMPLEMENTATION_ARTIFACT_NOT_FOUND",
                status=404,
                message=str(exc),
            )
        )
    except ImplementationPackageOperationalObservationError as exc:
        return _error_response(
            KehrnelError(code=exc.code, status=exc.status, message=str(exc))
        )
    except ImplementationArtifactConflict as exc:
        return _error_response(
            KehrnelError(
                code="IMPLEMENTATION_ARTIFACT_CONFLICT",
                status=409,
                message=str(exc),
            )
        )
    except Exception as exc:
        return _error_response(exc)


@router.get(
    "/environments/{env_id}/implementation-package-deployments/"
    "{deployment_id}/versions/{version}/operational-observations",
    response_model=ImplementationPackageOperationalObservationHistory,
    response_model_exclude_none=True,
)
async def list_canonical_implementation_package_operational_observations(
    env_id: str,
    deployment_id: str,
    version: str,
    request: Request,
    limit: int = Query(default=20, ge=1, le=50),
):
    """List immutable observations for one exact deployment baseline."""

    try:
        _require_admin_access(request)
        _require_env_access(request, env_id)
        deployment = request.app.state.implementation_artifact_store.find_deployment(
            deployment_id,
            version,
        )
        return get_implementation_package_observation_history(
            env_id,
            deployment.artifact_ref,
            store=request.app.state.implementation_artifact_store,
            limit=limit,
        )
    except ImplementationArtifactNotFound as exc:
        return _error_response(
            KehrnelError(
                code="IMPLEMENTATION_PACKAGE_DEPLOYMENT_NOT_FOUND",
                status=404,
                message=str(exc),
            )
        )
    except ImplementationPackageOperationalObservationError as exc:
        return _error_response(
            KehrnelError(code=exc.code, status=exc.status, message=str(exc))
        )
    except ImplementationArtifactConflict as exc:
        return _error_response(
            KehrnelError(
                code="IMPLEMENTATION_ARTIFACT_CONFLICT",
                status=409,
                message=str(exc),
            )
        )


@router.get(
    "/environments/{env_id}/implementation-package-operational-observations/"
    "{observation_id}/versions/{version}",
    response_model=ImplementationPackageOperationalObservationReceipt,
    response_model_exclude_none=True,
)
async def get_canonical_implementation_package_operational_observation(
    env_id: str,
    observation_id: str,
    version: str,
    request: Request,
):
    """Retrieve immutable health and release-drift evidence."""

    try:
        _require_admin_access(request)
        _require_env_access(request, env_id)
        receipt = request.app.state.implementation_artifact_store.find_operational_observation(
            observation_id,
            version,
        )
        if receipt.environment_id != env_id:
            raise ImplementationArtifactNotFound(
                f"Operational observation '{observation_id}@{version}' is not stored."
            )
        return receipt
    except ImplementationArtifactNotFound as exc:
        return _error_response(
            KehrnelError(
                code="IMPLEMENTATION_PACKAGE_OPERATIONAL_OBSERVATION_NOT_FOUND",
                status=404,
                message=str(exc),
            )
        )
    except ImplementationArtifactConflict as exc:
        return _error_response(
            KehrnelError(
                code="IMPLEMENTATION_ARTIFACT_CONFLICT",
                status=409,
                message=str(exc),
            )
        )


@router.get(
    "/environments/{env_id}/approved-strategy-activation-specifications/"
    "{specification_id}/versions/{version}",
    response_model=ApprovedStrategyActivationSpecification,
    response_model_exclude_none=True,
)
async def get_canonical_approved_strategy_activation_specification(
    env_id: str,
    specification_id: str,
    version: str,
    request: Request,
):
    """Retrieve one immutable tenant-scoped strategy activation approval."""

    try:
        _require_admin_access(request)
        _require_env_access(request, env_id)
        specification = request.app.state.implementation_artifact_store.find_activation_specification(
            specification_id,
            version,
        )
        if specification.environment_id != env_id:
            raise ImplementationArtifactNotFound(
                f"Activation specification '{specification_id}@{version}' is not stored."
            )
        return specification
    except ImplementationArtifactNotFound as exc:
        return _error_response(
            KehrnelError(
                code="IMPLEMENTATION_PACKAGE_ACTIVATION_SPECIFICATION_NOT_FOUND",
                status=404,
                message=str(exc),
            )
        )
@router.get(
    "/environments/{env_id}/implementation-package-activations/"
    "{activation_id}/versions/{version}",
    response_model=ImplementationPackageActivationReceipt,
    response_model_exclude_none=True,
)
async def get_canonical_implementation_package_activation(
    env_id: str,
    activation_id: str,
    version: str,
    request: Request,
):
    """Retrieve a durable package strategy-activation receipt."""

    try:
        _require_admin_access(request)
        _require_env_access(request, env_id)
        receipt = request.app.state.implementation_artifact_store.find_activation_receipt(
            activation_id,
            version,
        )
        if receipt.environment_id != env_id:
            raise ImplementationArtifactNotFound(
                f"Package activation '{activation_id}@{version}' is not stored."
            )
        return receipt
    except ImplementationArtifactNotFound as exc:
        return _error_response(
            KehrnelError(
                code="IMPLEMENTATION_PACKAGE_ACTIVATION_NOT_FOUND",
                status=404,
                message=str(exc),
            )
        )
    except ImplementationArtifactConflict as exc:
        return _error_response(
            KehrnelError(
                code="IMPLEMENTATION_ARTIFACT_CONFLICT",
                status=409,
                message=str(exc),
            )
        )


@router.get(
    "/environments/{env_id}/implementation-package-preparation-executions/"
    "{execution_id}/versions/{version}",
    response_model=ImplementationPackagePreparationExecutionReceipt,
    response_model_exclude_none=True,
)
async def get_canonical_implementation_package_preparation_execution(
    env_id: str,
    execution_id: str,
    version: str,
    request: Request,
):
    """Retrieve a durable package preparation-setup execution receipt."""

    try:
        _require_admin_access(request)
        _require_env_access(request, env_id)
        receipt = request.app.state.implementation_artifact_store.find_preparation_execution(
            execution_id,
            version,
        )
        if receipt.environment_id != env_id:
            raise ImplementationArtifactNotFound(
                f"Package preparation execution '{execution_id}@{version}' is not stored."
            )
        return receipt
    except ImplementationArtifactNotFound as exc:
        return _error_response(
            KehrnelError(
                code="IMPLEMENTATION_PACKAGE_PREPARATION_EXECUTION_NOT_FOUND",
                status=404,
                message=str(exc),
            )
        )
    except ImplementationArtifactConflict as exc:
        return _error_response(
            KehrnelError(
                code="IMPLEMENTATION_ARTIFACT_CONFLICT",
                status=409,
                message=str(exc),
            )
        )


@router.get(
    "/environments/{env_id}/implementation-package-runtime-executions/"
    "{execution_id}/versions/{version}",
    response_model=ImplementationPackageRuntimeExecutionReceipt,
    response_model_exclude_none=True,
)
async def get_canonical_implementation_package_runtime_execution(
    env_id: str,
    execution_id: str,
    version: str,
    request: Request,
):
    """Retrieve durable runtime evidence; clinical result data is never retained."""

    try:
        _require_admin_access(request)
        _require_env_access(request, env_id)
        receipt = request.app.state.implementation_artifact_store.find_runtime_execution(
            execution_id,
            version,
        )
        if receipt.environment_id != env_id:
            raise ImplementationArtifactNotFound(
                f"Package runtime execution '{execution_id}@{version}' is not stored."
            )
        return receipt
    except ImplementationArtifactNotFound as exc:
        return _error_response(
            KehrnelError(
                code="IMPLEMENTATION_PACKAGE_RUNTIME_EXECUTION_NOT_FOUND",
                status=404,
                message=str(exc),
            )
        )
    except ImplementationArtifactConflict as exc:
        return _error_response(
            KehrnelError(
                code="IMPLEMENTATION_ARTIFACT_CONFLICT",
                status=409,
                message=str(exc),
            )
        )


@router.get(
    "/environments/{env_id}/implementation-package-promotions/"
    "{promotion_id}/versions/{version}",
    response_model=ImplementationPackagePromotionReceipt,
    response_model_exclude_none=True,
)
async def get_canonical_implementation_package_promotion(
    env_id: str,
    promotion_id: str,
    version: str,
    request: Request,
):
    """Retrieve one immutable tenant release-candidate approval."""

    try:
        _require_admin_access(request)
        _require_env_access(request, env_id)
        receipt = request.app.state.implementation_artifact_store.find_promotion(
            promotion_id,
            version,
        )
        if receipt.environment_id != env_id:
            raise ImplementationArtifactNotFound(
                f"Package promotion '{promotion_id}@{version}' is not stored."
            )
        return receipt
    except ImplementationArtifactNotFound as exc:
        return _error_response(
            KehrnelError(
                code="IMPLEMENTATION_PACKAGE_PROMOTION_NOT_FOUND",
                status=404,
                message=str(exc),
            )
        )
    except ImplementationArtifactConflict as exc:
        return _error_response(
            KehrnelError(
                code="IMPLEMENTATION_ARTIFACT_CONFLICT",
                status=409,
                message=str(exc),
            )
        )


@router.get(
    "/environments/{env_id}/implementation-package-operational-readiness/"
    "{readiness_id}/versions/{version}",
    response_model=ImplementationPackageOperationalReadinessReceipt,
    response_model_exclude_none=True,
)
async def get_canonical_implementation_package_operational_readiness(
    env_id: str,
    readiness_id: str,
    version: str,
    request: Request,
):
    """Retrieve one immutable operational-readiness review."""

    try:
        _require_admin_access(request)
        _require_env_access(request, env_id)
        receipt = (
            request.app.state.implementation_artifact_store.find_operational_readiness(
                readiness_id,
                version,
            )
        )
        if receipt.environment_id != env_id:
            raise ImplementationArtifactNotFound(
                f"Package operational readiness '{readiness_id}@{version}' is not stored."
            )
        return receipt
    except ImplementationArtifactNotFound as exc:
        return _error_response(
            KehrnelError(
                code="IMPLEMENTATION_PACKAGE_OPERATIONAL_READINESS_NOT_FOUND",
                status=404,
                message=str(exc),
            )
        )
    except ImplementationArtifactConflict as exc:
        return _error_response(
            KehrnelError(
                code="IMPLEMENTATION_ARTIFACT_CONFLICT",
                status=409,
                message=str(exc),
            )
        )


@router.get(
    "/environments/{env_id}/implementation-package-deployments/active",
    response_model=ImplementationPackageDeploymentStatus,
    response_model_exclude_none=True,
)
async def get_canonical_implementation_package_deployment_status(
    env_id: str,
    request: Request,
):
    """Return the environment's current Kehrnel-managed release binding."""

    try:
        _require_admin_access(request)
        _require_env_access(request, env_id)
        return get_implementation_package_deployment_status(
            env_id,
            store=request.app.state.implementation_artifact_store,
        )
    except ImplementationPackageDeploymentError as exc:
        return _error_response(
            KehrnelError(code=exc.code, status=exc.status, message=str(exc))
        )
    except ImplementationArtifactConflict as exc:
        return _error_response(
            KehrnelError(
                code="IMPLEMENTATION_PACKAGE_ACTIVE_RELEASE_CONFLICT",
                status=409,
                message=str(exc),
            )
        )
    except Exception as exc:
        return _error_response(exc)


@router.get(
    "/environments/{env_id}/implementation-package-deployments/"
    "{deployment_id}/versions/{version}",
    response_model=ImplementationPackageDeploymentReceipt,
    response_model_exclude_none=True,
)
async def get_canonical_implementation_package_deployment(
    env_id: str,
    deployment_id: str,
    version: str,
    request: Request,
):
    """Retrieve one immutable package deployment receipt."""

    try:
        _require_admin_access(request)
        _require_env_access(request, env_id)
        receipt = request.app.state.implementation_artifact_store.find_deployment(
            deployment_id,
            version,
        )
        if receipt.environment_id != env_id:
            raise ImplementationArtifactNotFound(
                f"Package deployment '{deployment_id}@{version}' is not stored."
            )
        return receipt
    except ImplementationArtifactNotFound as exc:
        return _error_response(
            KehrnelError(
                code="IMPLEMENTATION_PACKAGE_DEPLOYMENT_NOT_FOUND",
                status=404,
                message=str(exc),
            )
        )
    except ImplementationArtifactConflict as exc:
        return _error_response(
            KehrnelError(
                code="IMPLEMENTATION_ARTIFACT_CONFLICT",
                status=409,
                message=str(exc),
            )
        )


@router.get(
    "/environments/{env_id}/implementation-package-rollbacks/"
    "{rollback_id}/versions/{version}",
    response_model=ImplementationPackageRollbackReceipt,
    response_model_exclude_none=True,
)
async def get_canonical_implementation_package_rollback(
    env_id: str,
    rollback_id: str,
    version: str,
    request: Request,
):
    """Retrieve one immutable package rollback receipt."""

    try:
        _require_admin_access(request)
        _require_env_access(request, env_id)
        receipt = request.app.state.implementation_artifact_store.find_rollback(
            rollback_id,
            version,
        )
        if receipt.environment_id != env_id:
            raise ImplementationArtifactNotFound(
                f"Package rollback '{rollback_id}@{version}' is not stored."
            )
        return receipt
    except ImplementationArtifactNotFound as exc:
        return _error_response(
            KehrnelError(
                code="IMPLEMENTATION_PACKAGE_ROLLBACK_NOT_FOUND",
                status=404,
                message=str(exc),
            )
        )
    except ImplementationArtifactConflict as exc:
        return _error_response(
            KehrnelError(
                code="IMPLEMENTATION_ARTIFACT_CONFLICT",
                status=409,
                message=str(exc),
            )
        )


@router.post(
    "/architecture-resolutions/compile",
    response_model=ArchitectureResolutionResult,
    response_model_exclude_none=True,
)
async def compile_canonical_architecture_resolution(body: ArchitectureResolutionRequest):
    """Resolve a canonical Blueprint into target, materialization, and runtime plans."""
    try:
        return compile_architecture_resolution(body)
    except ArchitectureResolutionError as exc:
        return _error_response(
            KehrnelError(code="ARCHITECTURE_RESOLUTION_INVALID", status=422, message=str(exc))
        )




@router.get(
    "/context-object-definitions",
    response_model=ContextObjectDefinitionCatalog,
)
async def context_object_definitions():
    """List the exact versioned ContextObject definitions Core can resolve."""

    return load_context_object_definition_catalog()


@router.post(
    "/internal/legacy/reference-architectures/{architecture_id}/instantiate",
    response_model=ReferenceArchitectureInstantiationResult,
    include_in_schema=False,
)
async def instantiate_legacy_reference_architecture(
    architecture_id: str,
    body: ReferenceArchitectureInstantiationRequest,
):
    """Temporary adapter for the pre-canonical Builder; never a public contract."""

    if architecture_id != body.reference_architecture_ref.id:
        return _error_response(
            KehrnelError(
                code="REFERENCE_ARCHITECTURE_REFERENCE_MISMATCH",
                status=400,
                message="The path architecture id and referenceArchitectureRef.id must match.",
            )
        )
    try:
        return instantiate_reference_architecture(
            body,
            catalog=load_bundled_industry_outcome_catalog(),
        )
    except IndustryOutcomeCatalogError:
        return _error_response(KehrnelError(code="OUTCOME_CATALOG_UNAVAILABLE", status=503, message="The industry outcome catalog is unavailable"))
    except BlueprintTemplateCatalogError:
        return _error_response(KehrnelError(code="BLUEPRINT_TEMPLATE_CATALOG_UNAVAILABLE", status=503, message="The legacy Blueprint template catalog is unavailable"))
    except ReferenceArchitectureInstantiationError as exc:
        return _error_response(exc)




@router.get("/mappings", response_model=MappingCatalog)
async def mappings():
    """Return governed mappings, including their exact scope and maturity."""

    return load_mapping_catalog()


@router.post(
    "/mappings/{mapping_id}/simulate",
    response_model=MappingSimulationResult,
)
async def simulate_governed_mapping(
    mapping_id: str,
    body: MappingSimulationRequest,
):
    """Run one exact mapping over supplied records without persisting data."""

    try:
        if mapping_id != body.mapping_ref.id:
            raise KehrnelError(
                code="MAPPING_REFERENCE_MISMATCH",
                status=400,
                message="mapping path id and mappingRef.id must match",
            )
        return simulate_mapping(body)
    except Exception as exc:
        return _error_response(exc)


@router.post("/internal/legacy/strategy-candidates/compile", response_model=StrategyCandidate, include_in_schema=False)
async def compile_legacy_strategy_candidate(body: StrategyCompilationRequest):
    try:
        return compile_strategy_candidate(body)
    except StrategyCompilationError as exc:
        return _error_response(KehrnelError(code="STRATEGY_CANDIDATE_NOT_COMPILABLE", status=422, message=str(exc)))


@router.post("/internal/legacy/architecture-proposals/compile", response_model=ArchitectureProposal, include_in_schema=False)
async def compile_legacy_architecture_proposal(body: StrategyCompilationRequest):
    try:
        return compile_architecture_proposal(body)
    except StrategyCompilationError as exc:
        return _error_response(KehrnelError(code="ARCHITECTURE_PROPOSAL_NOT_COMPILABLE", status=422, message=str(exc)))


@router.post("/internal/legacy/semantic-execution-plans/compile", response_model=SemanticExecutionPlan, response_model_exclude_none=True, include_in_schema=False)
async def compile_legacy_semantic_plan(body: SemanticExecutionPlanningRequest):
    try:
        return compile_semantic_execution_plan(body)
    except StrategyCompilationError as exc:
        return _error_response(KehrnelError(code="SEMANTIC_EXECUTION_PLAN_NOT_COMPILABLE", status=422, message=str(exc)))


@router.get("/health", include_in_schema=False)
async def health(request: Request = None):
    try:
        runtime_version = package_version("kehrnel-core")
    except PackageNotFoundError:
        runtime_version = "unknown"
    build_sha = os.getenv("KEHRNEL_BUILD_SHA", "").strip()
    capabilities = ["activation-reconciliation", "data-stores", "configuration-releases"]
    if request is not None:
        mounted_posts = {
            path for path, methods in request.app.openapi().get("paths", {}).items()
            if "post" in methods
        }
        prepared_routes = {
            "/api/domains/openehr/query/aql/prepare",
            "/api/domains/openehr/query/prepared/{query_id}/execute",
        }
        if prepared_routes.issubset(mounted_posts):
            capabilities.append("prepared-queries")
    return {
        "ok": True,
        "service": "kehrnel",
        "capabilities": capabilities,
        "version": runtime_version,
        "build_sha": build_sha if len(build_sha) == 40 and all(c in "0123456789abcdefABCDEF" for c in build_sha) else None,
    }


@router.post("/api/transform", include_in_schema=False)
async def api_transform(request: Request):
    """
    Compatibility endpoint for HDL Mapping Studio.

    Expects multipart/form-data:
    - document: uploaded source file (.xml/.csv)
    - mapping_yaml (or mapping): mapping definition (YAML/JSON string)
    - opt_content (or opt): OPT XML content
    - template_id/templateId (optional, informational)
    """
    temp_files: list[Path] = []
    try:
        _require_admin_access(request)
        form = await request.form()
        upload = form.get("document")
        mapping_raw = form.get("mapping_yaml") or form.get("mapping")
        opt_content = form.get("opt_content") or form.get("opt")
        template_id = form.get("template_id") or form.get("templateId")

        if upload is None or not hasattr(upload, "read"):
            raise KehrnelError(code="INVALID_INPUT", status=400, message="document file is required")
        if not opt_content or not str(opt_content).strip():
            raise KehrnelError(code="INVALID_INPUT", status=400, message="opt_content is required")
        if len(str(opt_content).encode("utf-8")) > _get_max_opt_bytes():
            raise KehrnelError(code="PAYLOAD_TOO_LARGE", status=413, message="opt_content exceeds upload limit")

        mapping = _load_mapping_payload(str(mapping_raw or ""))

        filename = _validate_upload_metadata(upload, ALLOWED_DOC_EXTENSIONS, ALLOWED_DOC_MIME_TYPES)
        suffix = Path(filename).suffix or ".xml"
        max_upload_bytes = _get_max_upload_bytes()
        with tempfile.NamedTemporaryFile("wb", suffix=suffix, delete=False) as src_tmp:
            total = 0
            while True:
                chunk = await upload.read(1024 * 1024)
                if not chunk:
                    break
                total += len(chunk)
                if total > max_upload_bytes:
                    raise KehrnelError(code="PAYLOAD_TOO_LARGE", status=413, message="document exceeds upload limit")
                src_tmp.write(chunk)
            src_path = Path(src_tmp.name)
            temp_files.append(src_path)

        with tempfile.NamedTemporaryFile("w", suffix=".opt", encoding="utf-8", delete=False) as opt_tmp:
            opt_tmp.write(str(opt_content))
            opt_path = Path(opt_tmp.name)
            temp_files.append(opt_path)

        composition = _transform_document_with_mapping(src_path, mapping, opt_path)
        if template_id:
            try:
                ad = composition.setdefault("archetype_details", {})
                if isinstance(ad, dict):
                    ad.setdefault("template_id", {"value": str(template_id)})
            except Exception:
                pass
        return JSONResponse(content=composition)
    except Exception as exc:
        return _error_response(exc)
    finally:
        for p in temp_files:
            try:
                p.unlink(missing_ok=True)
            except Exception:
                pass


@router.post("/api/validate-composition", include_in_schema=False)
async def api_validate_composition(request: Request):
    """
    Compatibility endpoint for HDL Mapping Studio composition validation.

    Expects JSON body:
    - composition: canonical composition object
    - opt_content (or opt): OPT XML content
    - template_id/templateId (optional, informational)
    """
    temp_files: list[Path] = []
    try:
        _require_admin_access(request)
        payload = await request.json()
        composition = payload.get("composition")
        opt_content = payload.get("opt_content") or payload.get("opt")

        if not isinstance(composition, dict):
            raise KehrnelError(code="INVALID_INPUT", status=400, message="composition object is required")
        if not opt_content or not str(opt_content).strip():
            raise KehrnelError(code="INVALID_INPUT", status=400, message="opt_content is required")
        if len(str(opt_content).encode("utf-8")) > _get_max_opt_bytes():
            raise KehrnelError(code="PAYLOAD_TOO_LARGE", status=413, message="opt_content exceeds upload limit")

        with tempfile.NamedTemporaryFile("w", suffix=".opt", encoding="utf-8", delete=False) as opt_tmp:
            opt_tmp.write(str(opt_content))
            opt_path = Path(opt_tmp.name)
            temp_files.append(opt_path)

        tpl = TemplateParser(opt_path)
        validator = kehrnelValidator(tpl)
        issues = validator.validate(composition)

        errors = []
        warnings = []
        infos = []
        for issue in issues:
            issue_obj = {
                "path": issue.path,
                "message": issue.message,
                "code": issue.code,
                "expected": issue.expected,
                "found": issue.found,
            }
            severity = (str(issue.severity.value) if hasattr(issue.severity, "value") else str(issue.severity)).lower()
            if severity == "warning":
                warnings.append(issue_obj)
            elif severity == "info":
                infos.append(issue_obj)
            else:
                errors.append(issue_obj)

        return {
            "valid": len(errors) == 0,
            "errors": errors,
            "warnings": warnings,
            "info": infos,
            "summary": {
                "errors": len(errors),
                "warnings": len(warnings),
                "info": len(infos),
                "issues": len(issues),
            },
        }
    except Exception as exc:
        return _error_response(exc)
    finally:
        for p in temp_files:
            try:
                p.unlink(missing_ok=True)
            except Exception:
                pass


@router.get("/agentic", include_in_schema=False)
async def agentic_capabilities():
    """Capability probe endpoint for clients that support agentic features."""
    return {"ok": True, "enabled": False, "features": []}


def _validate_strategy_path(pack_path: str, request: Request) -> Path:
    """Validate that pack_path is within allowed strategy directories."""
    import os
    resolved = Path(pack_path).resolve()
    # Get allowed strategy paths from app state or environment
    allowed_paths = getattr(request.app.state, "allowed_strategy_paths", None)
    if not allowed_paths:
        # Default: only allow paths under the engine strategies directory
        base_strategies = Path(__file__).resolve().parents[3] / "engine" / "strategies"
        allowed_paths = [base_strategies.resolve()]
        # Add paths from environment variable
        extra = os.getenv("KEHRNEL_STRATEGY_PATHS")
        if extra:
            for sep in (":", ","):
                if sep in extra:
                    extra_paths = [p for p in extra.split(sep) if p]
                    break
            else:
                extra_paths = [extra] if extra else []
            for part in extra_paths:
                if part:
                    allowed_paths.append(Path(part).resolve())
    # Check if resolved path is under any allowed path
    for allowed in allowed_paths:
        try:
            resolved.relative_to(allowed)
            return resolved
        except ValueError:
            continue
    raise KehrnelError(
        code="PATH_NOT_ALLOWED",
        status=403,
        message="Strategy path is outside allowed directories"
    )


@router.post("/strategies/load", include_in_schema=False)
async def load_strategy_pack(request: Request, body: Dict[str, Any] = Body(default_factory=dict)):
    try:
        _require_admin_access(request)
        if os.getenv("KEHRNEL_ENABLE_STRATEGY_LOAD", "true").lower() not in ("1", "true", "yes"):
            raise KehrnelError(
                code="FEATURE_DISABLED",
                status=403,
                message="Dynamic strategy loading is disabled",
            )
        rt = getattr(request.app.state, "strategy_runtime", None)
        if not rt:
            raise KehrnelError(code="RUNTIME_NOT_INITIALIZED", status=503, message="Strategy runtime not initialized")
        pack_path = body.get("path") or body.get("packPath")
        strategy_id = body.get("strategy_id") or body.get("strategyId")
        if not pack_path:
            raise KehrnelError(code="INVALID_INPUT", status=400, message="path is required")
        # Validate path is within allowed directories
        validated_path = _validate_strategy_path(pack_path, request)
        manifest = load_strategy(strategy_id, str(validated_path))
        # Reject identity conflicts before any registry/access-record mutation.
        rt.registry.validate_manifest_registration(manifest)
        if set(body) & {"owner", "publication", "dependencies", "assets"}:
            raise KehrnelError("ACCESS_RECORDS_OPERATOR_OWNED", 403, "Package access records are operator-owned")
        if _truthy_env("KEHRNEL_AUTH_ENABLED", "true"):
            policy = request.app.state.strategy_access_policy
            class CandidateRegistry:
                def get_manifest(self, candidate_id):
                    return manifest if candidate_id == manifest.id else rt.registry.get_manifest(candidate_id)
            ref = policy.reference(manifest)
            if not policy.allowed(CandidateRegistry(), ref, request_authority(request), "strategy:compile"):
                raise KehrnelError("STRATEGY_NOT_FOUND", 404, "Strategy not found")
        rt.register_manifest(manifest)
        request.app.state.strategy_asset_dirs[manifest.id] = manifest.pack_root
        return {"ok": True, "strategy": manifest}
    except Exception as exc:
        return _error_response(exc)


@router.get("/endpoints", include_in_schema=False)
async def endpoints_registry(request: Request):
    _require_admin_access(request)
    base = ""
    endpoints = {
        "health": f"{base}/health",
        "strategies": f"{base}/strategies",
        "strategy_portfolio": f"{base}/strategy-portfolio",
        "source_profiles": f"{base}/source-profiles",
        "compile_architecture_resolution": f"{base}/architecture-resolutions/compile",
        "architecture_resolution_inputs": f"{base}/architecture-resolution-inputs",
        "context_object_definitions": f"{base}/context-object-definitions",
        "build_implementation_package": f"{base}/implementation-packages/build",
        "get_implementation_package": f"{base}/implementation-packages/{{package_id}}/versions/{{version}}",
        "run_implementation_package_proof": f"{base}/implementation-package-proofs/run",
        "get_implementation_package_proof_evidence": f"{base}/implementation-package-proof-evidence/{{evidence_id}}/versions/{{version}}",
        "stage_implementation_package": f"{base}/environments/{{env_id}}/implementation-package-installations/stage",
        "get_implementation_package_stage": f"{base}/environments/{{env_id}}/implementation-package-installations/{{installation_id}}/versions/{{version}}",
        "materialize_implementation_package": f"{base}/environments/{{env_id}}/implementation-package-installations/materialize",
        "get_implementation_package_materialization": f"{base}/environments/{{env_id}}/implementation-package-materializations/{{materialization_id}}/versions/{{version}}",
        "source_categories": f"{base}/source-categories",
        "outcome_catalog": f"{base}/outcome-catalog",
        "canonicalize_solution_blueprint": (
            f"{base}/solution-blueprints/canonicalize"
        ),
        "assess_implementation_package_preparation_readiness": (
            f"{base}/environments/{{env_id}}/"
            "implementation-package-preparation/readiness"
        ),
        "get_implementation_package_preparation_readiness": (
            f"{base}/environments/{{env_id}}/"
            "implementation-package-preparation-readiness/"
            "{readiness_id}/versions/{version}"
        ),
        "activate_implementation_package": (
            f"{base}/environments/{{env_id}}/"
            "implementation-package-activations/run"
        ),
        "get_approved_strategy_activation_specification": (
            f"{base}/environments/{{env_id}}/"
            "approved-strategy-activation-specifications/"
            "{specification_id}/versions/{version}"
        ),
        "get_implementation_package_activation": (
            f"{base}/environments/{{env_id}}/implementation-package-activations/"
            "{activation_id}/versions/{version}"
        ),
        "execute_implementation_package_preparation": (
            f"{base}/environments/{{env_id}}/"
            "implementation-package-preparation-executions/run"
        ),
        "get_implementation_package_preparation_execution": (
            f"{base}/environments/{{env_id}}/"
            "implementation-package-preparation-executions/"
            "{execution_id}/versions/{version}"
        ),
        "execute_implementation_package_runtime_contract": (
            f"{base}/environments/{{env_id}}/"
            "implementation-package-runtime-executions/run"
        ),
        "get_implementation_package_runtime_execution": (
            f"{base}/environments/{{env_id}}/"
            "implementation-package-runtime-executions/"
            "{execution_id}/versions/{version}"
        ),
        "promote_implementation_package": (
            f"{base}/environments/{{env_id}}/"
            "implementation-package-promotions/run"
        ),
        "get_implementation_package_promotion": (
            f"{base}/environments/{{env_id}}/"
            "implementation-package-promotions/"
            "{promotion_id}/versions/{version}"
        ),
        "assess_implementation_package_operational_readiness": (
            f"{base}/environments/{{env_id}}/"
            "implementation-package-operational-readiness/assess"
        ),
        "get_implementation_package_operational_readiness": (
            f"{base}/environments/{{env_id}}/"
            "implementation-package-operational-readiness/"
            "{readiness_id}/versions/{version}"
        ),
        "deploy_implementation_package": (
            f"{base}/environments/{{env_id}}/"
            "implementation-package-deployments/run"
        ),
        "rollback_implementation_package": (
            f"{base}/environments/{{env_id}}/"
            "implementation-package-deployments/rollback"
        ),
        "get_implementation_package_deployment_status": (
            f"{base}/environments/{{env_id}}/"
            "implementation-package-deployments/active"
        ),
        "get_implementation_package_deployment": (
            f"{base}/environments/{{env_id}}/"
            "implementation-package-deployments/"
            "{deployment_id}/versions/{version}"
        ),
        "get_implementation_package_rollback": (
            f"{base}/environments/{{env_id}}/"
            "implementation-package-rollbacks/"
            "{rollback_id}/versions/{version}"
        ),
        "observe_implementation_package_operation": (
            f"{base}/environments/{{env_id}}/"
            "implementation-package-operational-observations/run"
        ),
        "trigger_implementation_package_operational_observation": (
            f"{base}/environments/{{env_id}}/"
            "implementation-package-operational-observations/trigger"
        ),
        "get_implementation_package_operational_observation": (
            f"{base}/environments/{{env_id}}/"
            "implementation-package-operational-observations/"
            "{observation_id}/versions/{version}"
        ),
        "list_implementation_package_operational_observations": (
            f"{base}/environments/{{env_id}}/"
            "implementation-package-deployments/{deployment_id}/versions/{version}/"
            "operational-observations"
        ),
        "mappings": f"{base}/mappings",
        "simulate_mapping": f"{base}/mappings/{{mapping_id}}/simulate",
        "compile_strategy_candidate": f"{base}/strategy-candidates/compile",
        "compile_architecture_proposal": f"{base}/architecture-proposals/compile",
        "strategy_detail": f"{base}/strategies/{{strategy_id}}",
        "strategy_spec": f"{base}/strategies/{{strategy_id}}/spec",
        "openehr_domain": f"{base}/api/domains/openehr/...",
        "openehr_rps_dual": f"{base}/api/strategies/openehr/rps_dual/...",
        "strategy_docs": f"{base}/docs/strategies/{{domain}}/{{strategy}}",
        "domain_docs": f"{base}/redoc/domains/{{domain}}",
        "core_docs": f"{base}/docs/core",
        "bundles": f"{base}/bundles",
        "ops": f"{base}/ops",
        "activations": f"{base}/environments/{{env_id}}/activate",
        "capabilities": f"{base}/environments/{{env_id}}/capabilities",
        "run": f"{base}/environments/{{env_id}}/run",
    }
    return {"endpoints": endpoints}


@router.get("/strategies/{strategy_id}/endpoints", include_in_schema=False)
async def strategy_endpoints(strategy_id: str, request: Request):
    require_package(request, strategy_id)
    base = ""
    if _is_rps_dual_strategy_id(strategy_id):
        return {
            "strategy_id": strategy_id,
            "endpoints": {
                "domain_base": f"{base}/api/domains/openehr",
                "ehr": f"{base}/api/domains/openehr/ehr",
                "ehr_status": f"{base}/api/domains/openehr/ehr/{{ehr_id}}/ehr_status",
                "composition": f"{base}/api/domains/openehr/ehr/{{ehr_id}}/composition",
                "contribution": f"{base}/api/domains/openehr/ehr/{{ehr_id}}/contribution",
                "directory": f"{base}/api/domains/openehr/ehr/{{ehr_id}}/directory",
                "template": f"{base}/api/domains/openehr/definition/template/adl1.4",
                "aql": f"{base}/api/domains/openehr/query/aql",
                "strategy_ingest": f"{base}/api/strategies/openehr/rps_dual/ingest",
                "strategy_config": f"{base}/api/strategies/openehr/rps_dual/config",
                "strategy_synthetic": f"{base}/api/strategies/openehr/rps_dual/synthetic",
                "docs": f"{base}/docs/strategies/openehr/rps_dual",
                "domain_docs": f"{base}/redoc/domains/openehr",
            },
        }
    return {
        "strategy_id": strategy_id,
        "endpoints": {
            "activate": f"{base}/environments/{{env_id}}/activate",
            "capabilities": f"{base}/environments/{{env_id}}/capabilities",
            "run": f"{base}/environments/{{env_id}}/run",
            "compile_query": f"{base}/environments/{{env_id}}/compile_query",
            "query": f"{base}/environments/{{env_id}}/query",
            "ops": f"{base}/environments/{{env_id}}/activations/{{domain}}/ops/{{op}}",
        },
    }


@router.get("/strategies/diagnostics", include_in_schema=False)
async def get_strategy_diagnostics(request: Request):
    try:
        _require_inventory_access(request)
        diagnostics = getattr(request.app.state, "strategy_diagnostics", None) or []
        return {"strategies": diagnostics}
    except Exception as exc:
        return _error_response(exc)


def _standard_env_operations() -> List[Dict[str, Any]]:
    return [
        {
            "name": "plan",
            "kind": "runtime",
            "summary": "Build execution plan for the active strategy",
            "scope": "environment",
            "route": "POST /environments/{env_id}/plan",
        },
        {
            "name": "apply",
            "kind": "runtime",
            "summary": "Apply previously generated plan",
            "scope": "environment",
            "route": "POST /environments/{env_id}/apply",
        },
        {
            "name": "transform",
            "kind": "runtime",
            "summary": "Transform source payload into strategy output documents",
            "scope": "environment",
            "route": "POST /environments/{env_id}/transform",
        },
        {
            "name": "ingest",
            "kind": "runtime",
            "summary": "Ingest payload using active strategy",
            "scope": "environment",
            "route": "POST /environments/{env_id}/ingest",
        },
        {
            "name": "query",
            "kind": "runtime",
            "summary": "Execute a domain query",
            "scope": "domain",
            "route": "POST /environments/{env_id}/query",
        },
        {
            "name": "compile_query",
            "kind": "runtime",
            "summary": "Compile domain query into execution plan",
            "scope": "domain",
            "route": "POST /environments/{env_id}/compile_query",
        },
    ]


def _serialize_manifest_op(manifest: StrategyManifest, op: Any, include_schemas: bool = True) -> Dict[str, Any]:
    row: Dict[str, Any] = {
        "strategy_id": manifest.id,
        "domain": manifest.domain,
        "name": getattr(op, "name", None),
        "kind": getattr(op, "kind", None),
        "summary": getattr(op, "summary", None),
        "scope": "strategy",
        "route": "POST /environments/{env_id}/activations/{domain}/ops/{op}",
    }
    if include_schemas:
        row["input_schema"] = getattr(op, "input_schema", None) or {}
        row["output_schema"] = getattr(op, "output_schema", None) or {}
    return row


def _serialize_interaction_contract(contract: Any) -> Dict[str, Any]:
    if hasattr(contract, "model_dump"):
        return contract.model_dump(mode="json", exclude_none=True)
    return dict(contract or {})


@router.get("/ops", include_in_schema=False)
async def list_ops(request: Request):
    try:
        _require_admin_access(request)
        rt = getattr(request.app.state, "strategy_runtime", None)
        if not rt:
            raise ValueError("Strategy runtime not initialized")
        ops = []
        for manifest in rt.list_strategies():
            try:
                require_package(request, manifest.id)
            except KehrnelError:
                continue
            for op in manifest.ops:
                ops.append(_serialize_manifest_op(manifest, op, include_schemas=False))
        return {"ops": ops}
    except Exception as exc:
        return _error_response(exc)


@router.post("/ops", include_in_schema=False)
async def run_op(request: Request, body: Dict[str, Any] = Body(default_factory=dict)):
    try:
        _require_admin_access(request)
        env_id = body.get("environment") or body.get("env_id")
        domain = body.get("domain")
        op = body.get("op")
        payload = body.get("payload") or {}
        if not env_id or not domain or not op:
            raise KehrnelError(code="INVALID_INPUT", status=400, message="environment, domain, and op are required")
        env_id = str(env_id).strip()
        _require_env_access(request, env_id)
        rt = getattr(request.app.state, "strategy_runtime", None)
        if not rt:
            raise ValueError("Strategy runtime not initialized")
        _require_env_access(request, env_id)
        _require_bound_package(request, env_id, domain)
        result = await rt.dispatch(env_id, "op", {"op": op, "payload": payload, "domain": domain})
        return _json_safe({"ok": True, "result": result})
    except Exception as exc:
        return _error_response(exc)


@router.get("/environments/{env_id}/capabilities", include_in_schema=False)
async def env_capabilities(env_id: str, request: Request, include_schemas: bool = True):
    try:
        _require_environment_runtime_access(request, env_id)
        rt = getattr(request.app.state, "strategy_runtime", None)
        if not rt:
            raise ValueError("Strategy runtime not initialized")

        activations = rt.registry.list_activations(env_id) or {}
        domains: List[Dict[str, Any]] = []
        strategy_ops: List[Dict[str, Any]] = []
        interaction_contracts: List[Dict[str, Any]] = []

        for domain_key, activation in activations.items():
            try:
                manifest = require_package(request, activation.strategy_id)
            except KehrnelError:
                continue
            op_rows = [_serialize_manifest_op(manifest, op, include_schemas=include_schemas) for op in (manifest.ops or [])]
            strategy_ops.extend(op_rows)
            contract_rows = [
                {
                    **_serialize_interaction_contract(contract),
                    "domain": domain_key,
                    "strategy_id": manifest.id,
                    "strategy_version": activation.version,
                }
                for contract in (manifest.interaction_contracts or [])
            ]
            interaction_contracts.extend(contract_rows)
            domains.append(
                {
                    "domain": domain_key,
                    "strategy_id": activation.strategy_id,
                    "strategy_version": activation.version,
                    "activation_id": activation.activation_id,
                    "ops": [row.get("name") for row in op_rows if row.get("name")],
                    "interaction_contracts": contract_rows,
                }
            )

        return {
            "env_id": env_id,
            "domains": domains,
            "interaction_contracts": interaction_contracts,
            "operations": {
                "standard": _standard_env_operations(),
                "strategy": strategy_ops,
            },
        }
    except Exception as exc:
        return _error_response(exc)


@router.post("/environments/{env_id}/run", include_in_schema=False)
async def run_env_op(env_id: str, request: Request, body: Dict[str, Any] = Body(default_factory=dict)):
    try:
        _require_environment_runtime_access(request, env_id)
        rt = getattr(request.app.state, "strategy_runtime", None)
        if not rt:
            raise ValueError("Strategy runtime not initialized")

        operation = str(body.get("operation") or body.get("op") or "").strip()
        if not operation:
            raise KehrnelError(code="INVALID_INPUT", status=400, message="operation is required")

        op_key = operation.lower().replace("-", "_")
        if _local_developer_runtime_allowed(request, env_id) and op_key not in {
            "transform", "ingest", "query", "compile_query", "snomed_readiness",
            "snomed_search", "snomed_lookup", "snomed_expand",
        }:
            _require_admin_access(request)
        direct_ops = {"plan", "apply", "transform", "ingest", "query", "compile_query", "prepare_query"}
        payload = body.get("payload") if isinstance(body.get("payload"), dict) else {}
        payload = dict(payload or {})

        # Lift top-level universal keys into payload if not already provided.
        for key in ("domain", "strategy_id", "strategy", "data_mode", "source", "sink", "query", "aql", "dry_run", "debug", "allow_mismatch"):
            if key in body and key not in payload:
                payload[key] = body.get(key)

        requested_domain = str(payload.get("domain") or body.get("domain") or "").strip().lower()
        strategy_id = str(payload.get("strategy_id") or payload.get("strategy") or body.get("strategy_id") or body.get("strategy") or "").strip()

        dispatch_op = op_key
        dispatch_payload: Dict[str, Any] = payload
        route_scope = "runtime"

        if op_key in direct_ops:
            if op_key in {"query", "compile_query", "prepare_query"} and not requested_domain:
                activations = rt.registry.list_activations(env_id) or {}
                if len(activations) == 1:
                    requested_domain = str(next(iter(activations.keys())))
            if op_key in {"query", "compile_query", "prepare_query"} and not requested_domain:
                raise KehrnelError(code="DOMAIN_REQUIRED", status=400, message="domain is required for query and compile_query operations")
            if requested_domain and "domain" not in dispatch_payload:
                dispatch_payload["domain"] = requested_domain
        else:
            if not requested_domain:
                if strategy_id:
                    activation = rt.registry.get_activation_by_strategy(env_id, strategy_id)
                    if activation:
                        requested_domain = str(activation.domain or "").strip().lower()
                if not requested_domain:
                    activations = rt.registry.list_activations(env_id) or {}
                    if len(activations) == 1:
                        requested_domain = str(next(iter(activations.keys())))
            if not requested_domain:
                raise KehrnelError(code="DOMAIN_REQUIRED", status=400, message="domain is required for strategy operations")
            dispatch_op = "op"
            # Strip routing/envelope keys before passing to the op so that op input
            # schemas with additionalProperties:false don't reject them.
            _routing_keys = {"domain", "strategy_id", "strategy", "data_mode", "allow_mismatch"}
            op_inner_payload = {k: v for k, v in payload.items() if k not in _routing_keys}
            dispatch_payload = {"domain": requested_domain, "op": operation, "payload": op_inner_payload}
            route_scope = "strategy"

        if dispatch_op in {"query", "compile_query", "prepare_query"}:
            require_runtime_package(request, env_id, requested_domain, "runtime:query" if dispatch_op == "query" else "strategy:compile")
        else:
            _require_bound_package(request, env_id, requested_domain or None)
        result = await rt.dispatch(env_id, dispatch_op, dispatch_payload)
        return _json_safe(
            {
                "ok": True,
                "env_id": env_id,
                "operation": operation,
                "dispatch": {
                    "scope": route_scope,
                    "op": dispatch_op,
                    "domain": requested_domain or None,
                },
                "result": result,
            }
        )
    except Exception as exc:
        return _error_response(exc)


@router.get("/bundles", include_in_schema=False)
async def list_bundles(request: Request):
    try:
        _require_admin_access(request)
        store: BundleStore = getattr(request.app.state, "bundle_store", None)
        bundles = store.list_bundles() if store else []
        return {"bundles": bundles}
    except Exception as exc:
        return _error_response(exc)


@router.get("/bundles/{bundle_id}", include_in_schema=False)
async def get_bundle(bundle_id: str, request: Request):
    try:
        _require_admin_access(request)
        store: BundleStore = getattr(request.app.state, "bundle_store", None)
        if not store:
            raise KehrnelError(code="BUNDLE_NOT_AVAILABLE", status=503, message="Bundle store not configured")
        bundle = store.get_bundle(bundle_id)
        return {"bundle": bundle}
    except Exception as exc:
        return _error_response(exc)


@router.post("/bundles", include_in_schema=False)
async def import_bundle(request: Request, body: Dict[str, Any] = Body(default_factory=dict), mode: str = "error"):
    try:
        _require_admin_access(request)
        store: BundleStore = getattr(request.app.state, "bundle_store", None)
        if not store:
            raise KehrnelError(code="BUNDLE_NOT_AVAILABLE", status=503, message="Bundle store not configured")
        res = store.save_bundle(body, mode=mode)
        return {"bundle": res}
    except Exception as exc:
        return _error_response(exc)


@router.delete("/bundles/{bundle_id}", include_in_schema=False)
async def delete_bundle(bundle_id: str, request: Request):
    try:
        _require_admin_access(request)
        store: BundleStore = getattr(request.app.state, "bundle_store", None)
        if not store:
            raise KehrnelError(code="BUNDLE_NOT_AVAILABLE", status=503, message="Bundle store not configured")
        store.delete_bundle(bundle_id)
        return {"ok": True}
    except Exception as exc:
        return _error_response(exc)


@router.get("/strategies/installed", include_in_schema=False)
async def installed_strategies(request: Request):
    try:
        _require_inventory_access(request)
        return {"strategies": [m.model_dump() for m in request.app.state.strategy_runtime.list_strategies()]}
    except Exception as exc:
        return _error_response(exc)


@router.get("/strategies/{strategy_id}", response_model=StrategyManifest)
async def get_strategy(strategy_id: str, request: Request):
    try:
        rt = getattr(request.app.state, "strategy_runtime", None)
        if not rt:
            raise ValueError("Strategy runtime not initialized")
        manifest = require_package(request, strategy_id)
        data = manifest.model_dump()
        if manifest.pack_root:
            data.update(request.app.state.strategy_access_policy.reference(manifest).as_dict())
        if manifest.id in SUPPORTED_STRATEGIES:
            data.update(package_identity(manifest))
        if hasattr(manifest, "pack_spec") and manifest.pack_spec:
            data["pack_spec"] = manifest.pack_spec
        return data
    except Exception as exc:
        return _error_response(exc)


@router.get("/api/persistence-strategies/{strategy_id}", include_in_schema=False)
async def get_persistence_strategy_compat(strategy_id: str, request: Request):
    """Compatibility endpoint for HDL strategy fetches."""
    try:
        rt = getattr(request.app.state, "strategy_runtime", None)
        if not rt:
            raise ValueError("Strategy runtime not initialized")
        manifest = require_package(request, strategy_id)
        data = manifest.model_dump()
        return {
            "id": data.get("id"),
            "strategy_id": data.get("id"),
            "name": data.get("name"),
            "version": data.get("version"),
            "domain": data.get("domain"),
            "default_config": data.get("default_config") or {},
            "config_schema": data.get("config_schema") or {},
            "manifest": data,
        }
    except Exception as exc:
        return _error_response(exc)


@router.get("/strategies/{strategy_id}/assets/{asset_path:path}")
async def get_strategy_asset(strategy_id: str, asset_path: str, request: Request):
    try:
        candidate = request.app.state.strategy_access_policy.asset(
            request.app.state.strategy_runtime.registry, strategy_id, asset_path, request_authority(request))
        return FileResponse(str(candidate), headers={"Cache-Control": "private, no-store"})
    except Exception as exc:
        return _error_response(exc)


@router.get("/strategies/{strategy_id}/spec")
async def get_strategy_spec(strategy_id: str, request: Request):
    """Return the full spec.json for a strategy pack."""
    try:
        rt = getattr(request.app.state, "strategy_runtime", None)
        if not rt:
            raise ValueError("Strategy runtime not initialized")
        manifest = require_package(request, strategy_id)
        pack_spec = getattr(manifest, "pack_spec", None)
        if not pack_spec:
            raise KehrnelError(
                code="SPEC_NOT_AVAILABLE",
                status=404,
                message=f"Strategy {strategy_id} does not have a spec.json (pack_format must be strategy-pack/v1)",
            )
        return {"strategy_id": strategy_id, "spec": pack_spec}
    except Exception as exc:
        return _error_response(exc)


@router.post("/environments/{env_id}/extensions/{strategy_id}/{op}", include_in_schema=False)
async def run_extension(env_id: str, strategy_id: str, op: str, request: Request, payload: Dict[str, Any] = Body(default_factory=dict)):
    try:
        _require_admin_access(request)
        _require_env_access(request, env_id)
        rt = getattr(request.app.state, "strategy_runtime", None)
        if not rt:
            raise ValueError("Strategy runtime not initialized")
        activation = rt.registry.get_activation_by_strategy(env_id, strategy_id)
        if not activation:
            raise KeyError(f"No activation for env {env_id}")
        require_package(request, strategy_id)
        if activation.strategy_id != strategy_id:
            raise ValueError(f"Environment {env_id} active with {activation.strategy_id}, not {strategy_id}")
        result = await rt.dispatch(
            env_id,
            "op",
            {"op": op, "payload": payload or {}, "strategy_id": strategy_id, "domain": activation.domain},
        )
        return _json_safe({"ok": True, "result": result})
    except Exception as exc:
        return _error_response(exc)


def _coerce_request_bool(value: Any) -> bool:
    if isinstance(value, bool):
        return value
    return str(value or "").strip().lower() in ("1", "true", "yes", "on")


def _normalize_environment_metadata(value: Any) -> Dict[str, Any]:
    if value is None:
        return {}
    if isinstance(value, dict):
        return value
    raise KehrnelError(code="INVALID_INPUT", status=400, message="metadata must be an object")


def _serialize_environment(rt, env_id: str, env=None) -> Dict[str, Any] | None:
    record = env or rt.get_environment(env_id)
    if not record:
        return None
    activations = rt.registry.list_activations(env_id) or {}
    return {
        "env_id": record.env_id,
        "name": record.name or record.env_id,
        "description": record.description or "",
        "metadata": record.metadata or {},
        "bindings_ref": record.bindings_ref,
        "domain": getattr(record, "domain", None),
        "supporting_domains": list(getattr(record, "supporting_domains", None) or []),
        "domains": list(getattr(record, "domains", None) or []),
        "created_at": record.created_at,
        "updated_at": record.updated_at,
        "activation_domains": sorted(activations.keys()),
        "activation_count": len(activations),
    }


def _summarize_env_activations(rt, env_id: str, request: Request) -> tuple[Dict[str, Any], Dict[str, Any]]:
    activations = rt.registry.list_activations(env_id)
    summary = {}
    history_summary = {}
    for proto, activation in activations.items():
        try:
            manifest = require_package(request, activation.strategy_id)
        except KehrnelError:
            continue
        summary[proto] = {
            "strategy_id": activation.strategy_id,
            "strategy_version": activation.version,
            "version": activation.version,
            "manifest_digest": activation.manifest_digest,
            "domain": getattr(manifest, "domain", proto),
            "config": activation.config,
            "bindings_meta": activation.bindings_meta,
            "bindings_ref": activation.bindings_ref,
            "activation_id": activation.activation_id,
            "activated_at": activation.activated_at,
            "updated_at": activation.updated_at,
            "config_hash": activation.config_hash,
            "slot": proto,
            "data_stores": rt._activation_data_stores(env_id, activation, manifest),
            "factory_database": activation.factory_database,
        }
        history_summary[proto] = _history_summary(rt, env_id, proto)
    return summary, history_summary


@router.get("/environments", include_in_schema=False)
async def list_environments(request: Request):
    try:
        _require_admin_access(request)
        rt = getattr(request.app.state, "strategy_runtime", None)
        if not rt:
            raise ValueError("Strategy runtime not initialized")
        environments = []
        for env_id, env in sorted(rt.list_environments().items(), key=lambda item: item[0]):
            if _env_access_allowed(request, env_id):
                environments.append(_serialize_environment(rt, env_id, env))
        return {"environments": environments}
    except Exception as exc:
        return _error_response(exc)


@router.post("/environments", include_in_schema=False)
async def create_environment(request: Request, body: Dict[str, Any] = Body(default_factory=dict)):
    try:
        _require_admin_access(request)
        rt = getattr(request.app.state, "strategy_runtime", None)
        if not rt:
            raise ValueError("Strategy runtime not initialized")
        env_id = body.get("env_id") or body.get("envId") or body.get("id") or body.get("environment")
        if not env_id:
            raise KehrnelError(code="INVALID_INPUT", status=400, message="env_id is required")
        _require_env_access(request, env_id)
        existing = rt.get_environment(env_id)
        env = rt.upsert_environment(
            env_id,
            name=body.get("name"),
            description=body.get("description"),
            metadata=_normalize_environment_metadata(body.get("metadata")),
            bindings_ref=body.get("bindings_ref") or body.get("bindingsRef"),
            domain=body.get("domain"),
            supporting_domains=body.get("supporting_domains") or body.get("supportingDomains"),
            domains=body.get("domains") if isinstance(body.get("domains"), list) else None,
        )
        return {"ok": True, "created": existing is None, "environment": _serialize_environment(rt, env_id, env)}
    except Exception as exc:
        return _error_response(exc)


@router.patch("/environments/{env_id}", include_in_schema=False)
async def update_environment(env_id: str, request: Request, body: Dict[str, Any] = Body(default_factory=dict)):
    try:
        _require_admin_access(request)
        _require_env_access(request, env_id)
        rt = getattr(request.app.state, "strategy_runtime", None)
        if not rt:
            raise ValueError("Strategy runtime not initialized")
        existing = rt.get_environment(env_id)
        if not existing:
            raise KehrnelError(code="ENVIRONMENT_NOT_FOUND", status=404, message=f"Environment {env_id} not found")
        metadata = existing.metadata
        if "metadata" in body:
            metadata = _normalize_environment_metadata(body.get("metadata"))
        env = rt.upsert_environment(
            env_id,
            name=body["name"] if "name" in body else existing.name,
            description=body["description"] if "description" in body else existing.description,
            metadata=metadata,
            bindings_ref=(body.get("bindings_ref") if "bindings_ref" in body else body.get("bindingsRef"))
            if ("bindings_ref" in body or "bindingsRef" in body)
            else existing.bindings_ref,
            domain=body.get("domain") if "domain" in body else None,
            domains=body.get("domains") if isinstance(body.get("domains"), list) else None,
            supporting_domains=(body.get("supporting_domains") or body.get("supportingDomains"))
            if ("supporting_domains" in body or "supportingDomains" in body)
            else None,
        )
        return {"ok": True, "environment": _serialize_environment(rt, env_id, env)}
    except Exception as exc:
        return _error_response(exc)


@router.delete("/environments/{env_id}", include_in_schema=False)
async def delete_environment(env_id: str, request: Request):
    try:
        _require_admin_access(request)
        _require_env_access(request, env_id)
        rt = getattr(request.app.state, "strategy_runtime", None)
        if not rt:
            raise ValueError("Strategy runtime not initialized")
        force = _coerce_request_bool(request.query_params.get("force") or request.query_params.get("purge_activations"))
        removed = rt.delete_environment(env_id, remove_activations=force)
        return {"ok": True, "force": force, "environment": {
            "env_id": removed.env_id,
            "name": removed.name or removed.env_id,
            "description": removed.description or "",
            "metadata": removed.metadata or {},
            "bindings_ref": removed.bindings_ref,
            "created_at": removed.created_at,
            "updated_at": removed.updated_at,
        }}
    except Exception as exc:
        return _error_response(exc)


@router.post("/environments/{env_id}/reconcile-activation", include_in_schema=False)
async def reconcile_activation(env_id: str, request: Request, body: Dict[str, Any] = Body(default_factory=dict)):
    # A dedicated endpoint prevents older runtimes from silently treating a
    # missing-only restoration as an ordinary configuration replacement.
    return await activate_env(env_id, request, {**body, "if_missing": True, "force": False})


@router.post("/environments/{env_id}/activate", include_in_schema=False)
async def activate_env(env_id: str, request: Request, body: Dict[str, Any] = Body(default_factory=dict)):
    try:
        _require_admin_access(request)
        _require_env_access(request, env_id)
        rt = getattr(request.app.state, "strategy_runtime", None)
        if not rt:
            raise ValueError("Strategy runtime not initialized")
        strategy_id = body.get("strategy_id") or body.get("strategyId")
        version = body.get("version") or "latest"
        config = body.get("config") or {}
        bindings = body.get("bindings") or {}
        bindings_ref = body.get("bindings_ref") or body.get("bindingsRef")
        domain = (body.get("domain") or "").lower()
        allow_plain = body.get("allow_plaintext_bindings", False)
        force = bool(body.get("force"))
        replace_reason = body.get("reason")
        condition_acceptances = (
            body.get("condition_acceptances")
            or body.get("conditionAcceptances")
            or []
        )
        if not isinstance(condition_acceptances, list):
            raise KehrnelError(
                code="INVALID_CONDITION_ACCEPTANCE",
                status=400,
                message="condition_acceptances must be a list of {id, accepted} objects.",
            )
        auth_enabled = os.getenv("KEHRNEL_AUTH_ENABLED", "true").lower() in ("1", "true", "yes")
        if not strategy_id:
            raise KehrnelError(code="INVALID_INPUT", status=400, message="strategy_id is required")
        if not domain:
            raise KehrnelError(code="DOMAIN_REQUIRED", status=400, message="domain is required")
        require_package(request, strategy_id)

        # Security model:
        # - In production (auth enabled): require bindings_ref; do not accept plaintext bindings.
        # - In dev/test (auth disabled): allow plaintext bindings when explicitly requested.
        if auth_enabled:
            if bindings and not bindings_ref:
                raise KehrnelError(
                    code="PLAINTEXT_BINDINGS_FORBIDDEN",
                    status=400,
                    message="bindings payload is not allowed. Use bindings_ref.",
                )
            if allow_plain and not bindings_ref:
                raise KehrnelError(
                    code="PLAINTEXT_BINDINGS_FORBIDDEN",
                    status=400,
                    message="allow_plaintext_bindings is not supported when auth is enabled. Use bindings_ref.",
                )
            if not bindings_ref:
                raise KehrnelError(code="BINDINGS_REF_REQUIRED", status=400, message="bindings_ref is required")
        else:
            if bindings and not allow_plain:
                raise KehrnelError(
                    code="PLAINTEXT_BINDINGS_FORBIDDEN",
                    status=400,
                    message="bindings payload requires allow_plaintext_bindings=true in dev/test mode.",
                )
        from kehrnel.strategy_sdk import StrategyBindings
        activation = await rt.activate(
            env_id,
            strategy_id,
            version,
            config,
            StrategyBindings(**bindings),
            allow_plaintext_bindings=allow_plain,
            domain=domain,
            force=force,
            replace_reason=replace_reason,
            bindings_ref=bindings_ref,
            condition_acceptances=condition_acceptances,
            data_stores=body.get("data_stores") or body.get("dataStores"),
            factory_database=body.get("factory_database") or body.get("factoryDatabase"),
            if_missing=body.get("if_missing") is True,
        )
        if not (body.get("if_missing") is True and activation.already_active):
            _sync_bridge_openehr_settings_from_activation(rt, activation)
        initialization = None if body.get("if_missing") is True and activation.already_active else await _initialize_activation_artifacts(rt, env_id, activation)
        return {
            "ok": True,
            "activation": {
                "data_stores": activation.data_stores,
                "factory_database": activation.factory_database,
                "env_id": activation.env_id,
                "strategy_id": activation.strategy_id,
                "version": activation.version,
                "strategy_version": activation.version,
                "domain": activation.domain,
                "config": activation.config,
                "bindings_meta": activation.bindings_meta,
                "bindings_ref": activation.bindings_ref,
                "config_hash": activation.config_hash,
                "manifest_digest": activation.manifest_digest,
                "activation_id": activation.activation_id,
                "replaced": activation.replaced,
                "previous_activation_id": activation.previous_activation_id,
                "replaced_from": activation.replaced_from,
                "already_active": activation.already_active,
                "condition_acceptances": activation.condition_acceptances,
                "seed": activation.seed,
            },
            "initialization": initialization,
        }
    except Exception as exc:
        return _error_response(exc)


@router.put("/environments/strategy", include_in_schema=False)
async def activate_strategy_compat(request: Request, body: Dict[str, Any] = Body(default_factory=dict)):
    """Compatibility activation endpoint for HDL proxy."""
    env_id = body.get("envId") or body.get("environment") or body.get("env_id")
    if not env_id:
        return _error_response(KehrnelError(code="INVALID_INPUT", status=400, message="envId is required"))
    auth_enabled = os.getenv("KEHRNEL_AUTH_ENABLED", "true").lower() in ("1", "true", "yes")
    mapped = {
        "strategy_id": body.get("strategyId") or body.get("strategy_id"),
        "version": body.get("version") or body.get("strategyVersion") or "latest",
        "config": body.get("configOverrides") or body.get("config") or {},
        "bindings": body.get("bindings") or {},
        "bindings_ref": body.get("bindingsRef") or body.get("bindings_ref"),
        "allow_plaintext_bindings": bool(
            body.get("allowPlaintextBindings", False) or body.get("allow_plaintext_bindings", False)
        ),
        "domain": (body.get("domain") or "").lower() or body.get("domain"),
        "force": body.get("force") or False,
        "reason": body.get("reason"),
        "condition_acceptances": body.get("conditionAcceptances")
        or body.get("condition_acceptances")
        or [],
    }
    # In dev/test mode, compatibility clients often omit bindings fields entirely.
    # If auth is disabled and no bindings_ref is provided, default to plaintext mode.
    if not auth_enabled and not mapped.get("bindings_ref") and not mapped.get("allow_plaintext_bindings"):
        mapped["allow_plaintext_bindings"] = True
    return await activate_env(env_id, request, mapped)


@router.post("/strategies/activate", include_in_schema=False)
async def activate_env_v2(request: Request, body: Dict[str, Any] = Body(default_factory=dict)):
    env_id = body.get("environment")
    if not env_id:
        return _error_response(KehrnelError(code="INVALID_INPUT", status=400, message="environment is required"))
    return await activate_env(env_id, request, body)


@router.get("/environments/{env_id}", include_in_schema=False)
async def get_env(env_id: str, request: Request):
    try:
        _require_admin_access(request)
        _require_env_access(request, env_id)
        rt = getattr(request.app.state, "strategy_runtime", None)
        if not rt:
            raise ValueError("Strategy runtime not initialized")
        env = rt.get_environment(env_id)
        summary, history_summary = _summarize_env_activations(rt, env_id, request)
        if not env and not summary:
            raise KeyError("Environment not found")
        return {
            "env_id": env_id,
            "environment": _serialize_environment(rt, env_id, env),
            "activations": summary,
            "history": history_summary,
        }
    except Exception as exc:
        return _error_response(exc)


@router.get("/environments/{env_id}/activations", include_in_schema=False)
async def list_env_activations(env_id: str, request: Request):
    return await get_env(env_id, request)


@router.post("/environments/{env_id}/activations/{domain}/upgrade", include_in_schema=False)
async def upgrade_activation(env_id: str, domain: str, request: Request):
    try:
        _require_admin_access(request)
        _require_env_access(request, env_id)
        rt = getattr(request.app.state, "strategy_runtime", None)
        if not rt:
            raise ValueError("Strategy runtime not initialized")
        _require_bound_package(request, env_id, domain)
        new_act = await rt.upgrade_activation(env_id, domain)
        _sync_bridge_openehr_settings_from_activation(rt, new_act)
        initialization = await _initialize_activation_artifacts(rt, env_id, new_act)
        return {
            "ok": True,
            "activation": {
                "activation_id": new_act.activation_id,
                "strategy_id": new_act.strategy_id,
                "version": new_act.version,
                "domain": new_act.domain,
                "manifest_digest": new_act.manifest_digest,
                "config": new_act.config,
                "bindings_meta": new_act.bindings_meta,
                "bindings_ref": new_act.bindings_ref,
            },
            "initialization": initialization,
        }
    except Exception as exc:
        return _error_response(exc)


@router.post("/environments/{env_id}/activations/{domain}/rollback", include_in_schema=False)
async def rollback_activation(env_id: str, domain: str, request: Request):
    try:
        _require_admin_access(request)
        _require_env_access(request, env_id)
        rt = getattr(request.app.state, "strategy_runtime", None)
        if not rt:
            raise ValueError("Strategy runtime not initialized")
        history = rt.registry.list_history(env_id, domain)
        if history:
            previous = history[-1].get("activation", {})
            require_package(request, previous.get("strategy_id"))
        act = await rt.rollback_activation(env_id, domain)
        _sync_bridge_openehr_settings_from_activation(rt, act)
        initialization = await _initialize_activation_artifacts(rt, env_id, act)
        return {
            "ok": True,
            "activation": {
                "activation_id": act.activation_id,
                "strategy_id": act.strategy_id,
                "version": act.version,
                "domain": act.domain,
                "manifest_digest": act.manifest_digest,
                "config": act.config,
                "bindings_meta": act.bindings_meta,
                "bindings_ref": act.bindings_ref,
                "config_hash": act.config_hash,
            },
            "initialization": initialization,
        }
    except Exception as exc:
        return _error_response(exc)


@router.delete("/environments/{env_id}/activations/{domain}", include_in_schema=False)
async def delete_activation(env_id: str, domain: str, request: Request):
    try:
        _require_admin_access(request)
        _require_env_access(request, env_id)
        rt = getattr(request.app.state, "strategy_runtime", None)
        if not rt:
            raise ValueError("Strategy runtime not initialized")
        _require_bound_package(request, env_id, domain)
        act = rt.delete_activation(env_id, domain)
        return {"ok": True, "activation": {"activation_id": act.activation_id, "domain": act.domain}}
    except Exception as exc:
        return _error_response(exc)


# ---------------------------------------------------------------------------
# Data stores of an activation (docs/strategy-factory-and-targets.md).
# `{slot}` is the activation slot: the domain ("fhir") or "<domain>:<variant>".
# ---------------------------------------------------------------------------


def _runtime(request: Request):
    rt = getattr(request.app.state, "strategy_runtime", None)
    if not rt:
        raise ValueError("Strategy runtime not initialized")
    return rt


@router.get("/environments/{env_id}/activations/{slot}/data-stores", tags=["Data stores"])
async def list_data_stores(env_id: str, slot: str, request: Request):
    try:
        _require_admin_access(request)
        _require_env_access(request, env_id)
        return {"ok": True, **_runtime(request).list_data_stores(env_id, slot)}
    except Exception as exc:
        return _error_response(exc)


@router.post("/environments/{env_id}/activations/{slot}/data-stores", tags=["Data stores"])
async def create_data_store(env_id: str, slot: str, request: Request, body: Dict[str, Any] = Body(default_factory=dict)):
    """Add a data store: `{database, purpose?, id?, copy_release_from?}`."""
    try:
        _require_admin_access(request)
        _require_env_access(request, env_id)
        store = _runtime(request).create_data_store(
            env_id,
            slot,
            database=body.get("database"),
            purpose=body.get("purpose") or "test",
            store_id=body.get("id"),
            copy_release_from=body.get("copy_release_from") or body.get("copyReleaseFrom"),
        )
        return {"ok": True, "data_store": store}
    except Exception as exc:
        return _error_response(exc)


@router.post("/environments/{env_id}/activations/{slot}/data-stores/{store_id}/setup", tags=["Data stores"])
async def setup_data_store(env_id: str, slot: str, store_id: str, request: Request, body: Dict[str, Any] = Body(default_factory=dict)):
    try:
        _require_admin_access(request)
        _require_env_access(request, env_id)
        from kehrnel.engine.core.store_setup import setup_step
        return await setup_step(_runtime(request), env_id, slot, store_id, body.get("step"))
    except Exception as exc:
        return _error_response(exc)


@router.patch("/environments/{env_id}/activations/{slot}/data-stores/{store_id}", tags=["Data stores"])
async def update_data_store(env_id: str, slot: str, store_id: str, request: Request, body: Dict[str, Any] = Body(default_factory=dict)):
    """Change a store's purpose: `{purpose, confirm?}`. Production to test needs `confirm` = the store id."""
    try:
        _require_admin_access(request)
        _require_env_access(request, env_id)
        store = _runtime(request).update_data_store(env_id, slot, store_id, purpose=body.get("purpose"), confirm=body.get("confirm"))
        return {"ok": True, "data_store": store}
    except Exception as exc:
        return _error_response(exc)


@router.post("/environments/{env_id}/activations/{slot}/data-stores/{store_id}/detach", tags=["Data stores"])
async def detach_data_store(env_id: str, slot: str, store_id: str, request: Request, body: Dict[str, Any] = Body(default_factory=dict)):
    """Remove this activation's store registration without dropping its database."""
    try:
        _require_admin_access(request)
        _require_env_access(request, env_id)
        return {"ok": True, **_runtime(request).detach_data_store(env_id, slot, store_id,
            expected_database=body.get("expected_database"))}
    except Exception as exc:
        return _error_response(exc)


@router.post("/environments/{env_id}/activations/{slot}/data-stores/{store_id}/recreate", tags=["Data stores"])
async def recreate_data_store(env_id: str, slot: str, store_id: str, request: Request, body: Dict[str, Any] = Body(default_factory=dict)):
    """Drop the store's database and keep the empty store. Production stores need `confirm` = the store id."""
    try:
        _require_admin_access(request)
        _require_env_access(request, env_id)
        result = await _runtime(request).drop_data_store(env_id, slot, store_id, confirm=body.get("confirm"), recreate=True)
        return {"ok": True, **result}
    except Exception as exc:
        return _error_response(exc)


@router.delete("/environments/{env_id}/activations/{slot}/data-stores/{store_id}", tags=["Data stores"])
async def drop_data_store(env_id: str, slot: str, store_id: str, request: Request, confirm: str | None = None):
    """Drop the store's database and remove the store. Production stores need `?confirm=<store id>`."""
    try:
        _require_admin_access(request)
        _require_env_access(request, env_id)
        result = await _runtime(request).drop_data_store(env_id, slot, store_id, confirm=confirm, recreate=False)
        return {"ok": True, **result}
    except Exception as exc:
        return _error_response(exc)


@router.post("/environments/{env_id}/activations/{slot}/data-stores/{store_id}/pin", tags=["Data stores"])
async def pin_data_store(env_id: str, slot: str, store_id: str, request: Request, body: Dict[str, Any] = Body(default_factory=dict)):
    """Pin a data store to a configuration release: `{release, confirm?}`. Production stores need `confirm` = the store id."""
    try:
        _require_admin_access(request)
        _require_env_access(request, env_id)
        result = await _runtime(request).pin_data_store(env_id, slot, store_id, body.get("release"), confirm=body.get("confirm"))
        return {"ok": True, **result}
    except Exception as exc:
        return _error_response(exc)


# ---------------------------------------------------------------------------
# Configuration releases of an activation, kept in its factory database.
# ---------------------------------------------------------------------------


@router.get("/environments/{env_id}/activations/{slot}/releases", tags=["Configuration releases"])
async def list_config_releases(env_id: str, slot: str, request: Request, limit: int = 50):
    try:
        _require_admin_access(request)
        _require_env_access(request, env_id)
        return {"ok": True, **(await _runtime(request).list_releases(env_id, slot, limit=limit))}
    except Exception as exc:
        return _error_response(exc)


@router.post("/environments/{env_id}/activations/{slot}/releases", tags=["Configuration releases"])
async def compile_config_release(env_id: str, slot: str, request: Request, body: Dict[str, Any] = Body(default_factory=dict)):
    """Compile the activation's configuration into an immutable release: `{note?}`. Unchanged configuration returns the existing release."""
    try:
        _require_admin_access(request)
        _require_env_access(request, env_id)
        return {"ok": True, **(await _runtime(request).compile_release(env_id, slot, note=body.get("note")))}
    except Exception as exc:
        return _error_response(exc)


@router.get("/environments/{env_id}/activations/{slot}/releases/{release}", tags=["Configuration releases"])
async def get_config_release(env_id: str, slot: str, release: str, request: Request):
    try:
        _require_admin_access(request)
        _require_env_access(request, env_id)
        return {"ok": True, "release": await _runtime(request).get_release(env_id, slot, release)}
    except Exception as exc:
        return _error_response(exc)


@router.post("/environments/{env_id}/plan", include_in_schema=False)
async def plan_env(env_id: str, request: Request, payload: Dict[str, Any] = Body(default_factory=dict)):
    try:
        _require_admin_access(request)
        _require_env_access(request, env_id)
        rt = getattr(request.app.state, "strategy_runtime", None)
        if not rt:
            raise ValueError("Strategy runtime not initialized")
        _require_bound_package(request, env_id, (payload or {}).get("domain"))
        res = await rt.dispatch(env_id, "plan", payload or {})
        return {"ok": True, "result": res}
    except Exception as exc:
        return _error_response(exc)


@router.post("/environments/{env_id}/apply", include_in_schema=False)
async def apply_env(env_id: str, request: Request, payload: Dict[str, Any] = Body(default_factory=dict)):
    try:
        _require_admin_access(request)
        _require_env_access(request, env_id)
        rt = getattr(request.app.state, "strategy_runtime", None)
        if not rt:
            raise ValueError("Strategy runtime not initialized")
        _require_bound_package(request, env_id, (payload or {}).get("domain"))
        res = await rt.dispatch(env_id, "apply", payload or {})
        return {"ok": True, "result": res}
    except Exception as exc:
        return _error_response(exc)


@router.post("/environments/{env_id}/transform", include_in_schema=False)
async def transform_env(env_id: str, request: Request, payload: Dict[str, Any] = Body(default_factory=dict)):
    try:
        _require_environment_runtime_access(request, env_id)
        rt = getattr(request.app.state, "strategy_runtime", None)
        if not rt:
            raise ValueError("Strategy runtime not initialized")
        _require_bound_package(request, env_id, (payload or {}).get("domain"))
        res = await rt.dispatch(env_id, "transform", payload or {})
        return _json_safe({"ok": True, "result": res})
    except Exception as exc:
        return _error_response(exc)


@router.post("/environments/{env_id}/ingest", include_in_schema=False)
async def ingest_env(env_id: str, request: Request, payload: Dict[str, Any] = Body(default_factory=dict)):
    try:
        _require_environment_runtime_access(request, env_id)
        rt = getattr(request.app.state, "strategy_runtime", None)
        if not rt:
            raise ValueError("Strategy runtime not initialized")
        _require_bound_package(request, env_id, (payload or {}).get("domain"))
        res = await rt.dispatch(env_id, "ingest", payload or {})
        return _json_safe({"ok": True, "result": res})
    except Exception as exc:
        return _error_response(exc)


@router.post("/environments/{env_id}/query", include_in_schema=False)
async def query_env(env_id: str, request: Request, payload: Dict[str, Any] = Body(default_factory=dict)):
    try:
        _require_environment_runtime_access(request, env_id)
        rt = getattr(request.app.state, "strategy_runtime", None)
        if not rt:
            raise ValueError("Strategy runtime not initialized")
        domain = (payload or {}).get("domain")
        if not domain:
            raise KehrnelError(code="DOMAIN_REQUIRED", status=400, message="domain is required")
        require_runtime_package(request, env_id, domain, "runtime:query")
        payload["domain"] = domain
        res = await rt.dispatch(env_id, "query", payload or {})
        # when dispatch returns QueryResult dict or simple, wrap as ok/result if needed
        if isinstance(res, dict) and "ok" in res:
            return _json_safe(res)
        return _json_safe({"ok": True, "result": res})
    except Exception as exc:
        return _error_response(exc)


@router.post("/environments/{env_id}/compile_query", include_in_schema=False)
async def compile_query_env(env_id: str, request: Request, payload: Dict[str, Any] = Body(default_factory=dict), debug: bool = False):
    try:
        _require_environment_runtime_access(request, env_id)
        rt = getattr(request.app.state, "strategy_runtime", None)
        if not rt:
            raise ValueError("Strategy runtime not initialized")
        domain = (payload or {}).get("domain")
        if not domain:
            raise KehrnelError(code="DOMAIN_REQUIRED", status=400, message="domain is required")
        require_runtime_package(request, env_id, domain, "strategy:compile")
        payload["domain"] = domain
        if debug and isinstance(payload, dict):
            payload["debug"] = True
        res = await rt.dispatch(env_id, "compile_query", payload or {})
        return _json_safe({"ok": True, "result": res})
    except Exception as exc:
        request_id = request.headers.get("x-request-id", "")
        if not request_id or len(request_id) > 64 or not all(ch.isalnum() or ch in "-_" for ch in request_id):
            request_id = "unavailable"
        logger.error(
            "Kehrnel compile failed request_id=%s env_id=%s domain=%s error_type=%s error_code=%s frames=%s",
            request_id,
            env_id,
            (payload or {}).get("domain") if isinstance(payload, dict) else None,
            type(exc).__name__,
            getattr(exc, "code", None),
            [f"{Path(frame.filename).name}:{frame.lineno}:{frame.name}" for frame in extract_tb(exc.__traceback__)[-12:]],
        )
        return _error_response(exc)


@router.get("/environments/{env_id}/endpoints", include_in_schema=False)
async def list_env_endpoints(env_id: str, request: Request):
    try:
        _require_environment_runtime_access(request, env_id)
        base = str(request.base_url).rstrip("/")
        rt = getattr(request.app.state, "strategy_runtime", None)
        activations = rt.registry.list_activations(env_id) if rt else {}
        domains = []
        for domain_key, activation in activations.items():
            domains.append(
                {
                    "domain": domain_key,
                    "activation_id": activation.activation_id,
                    "strategy_id": activation.strategy_id,
                    "strategy_version": activation.version,
                }
            )
        sample_domain = domains[0]["domain"] if domains else "domain"
        return {
            "env_id": env_id,
            "domains": domains,
            "endpoints": {
                "capabilities": {
                    "url": f"{base}/environments/{env_id}/capabilities",
                    "method": "GET",
                },
                "run": {
                    "url": f"{base}/environments/{env_id}/run",
                    "method": "POST",
                    "required_params": ["operation"],
                    "payload_example": {
                        "operation": "synthetic_generate_batch",
                        "domain": sample_domain,
                        "payload": {"patient_count": 100, "dry_run": True},
                    },
                },
                "compile_query": {
                    "url": f"{base}/environments/{env_id}/compile_query",
                    "method": "POST",
                    "required_params": ["domain"],
                    "payload_example": {"domain": sample_domain, "query": {"scope": "patient", "predicates": [], "select": []}},
                },
                "query": {
                    "url": f"{base}/environments/{env_id}/query",
                    "method": "POST",
                    "required_params": ["domain"],
                    "payload_example": {"domain": sample_domain, "query": {"scope": "patient", "predicates": [], "select": []}},
                },
                "activations": {"url": f"{base}/environments/{env_id}/activations", "method": "GET"},
                "ops": {
                    "url": f"{base}/environments/{env_id}/extensions/{{strategy_id}}/{{op}}",
                    "method": "POST",
                    "required_params": ["strategy_id", "op"],
                    "payload_example": {"payload": {}, "domain": sample_domain},
                },
                "synthetic_jobs_create": {
                    "url": f"{base}/environments/{env_id}/synthetic/jobs",
                    "method": "POST",
                    "required_params": ["domain", "payload"],
                    "payload_example": {
                        "domain": sample_domain,
                        "op": "synthetic_generate_batch",
                        "payload": {
                            "patient_count": 100,
                            "source_collection": "samples",
                            "model_source": {
                                "catalog_collection": "semantic_models",
                                "links_collection": "semantic_links"
                            },
                            "models": [
                                {"model_id": "opt.tumour_summary.v1", "min_per_patient": 1, "max_per_patient": 2}
                            ],
                        },
                    },
                },
                "synthetic_jobs_list": {"url": f"{base}/environments/{env_id}/synthetic/jobs", "method": "GET"},
                "synthetic_job_get": {"url": f"{base}/environments/{env_id}/synthetic/jobs/{{job_id}}", "method": "GET"},
                "synthetic_job_cancel": {
                    "url": f"{base}/environments/{env_id}/synthetic/jobs/{{job_id}}/cancel",
                    "method": "POST",
                },
            },
        }
    except Exception as exc:
        return _error_response(exc)


@router.post("/environments/{env_id}/synthetic/jobs")
async def create_synthetic_job(env_id: str, request: Request, body: Dict[str, Any] = Body(default_factory=dict)):
    try:
        _require_admin_access(request)
        _require_env_access(request, env_id)
        identity = _request_identity(request)
        manager = getattr(request.app.state, "synthetic_job_manager", None)
        if not manager:
            raise KehrnelError(code="JOBS_NOT_AVAILABLE", status=503, message="Synthetic job manager not initialized")
        rt = getattr(request.app.state, "strategy_runtime", None)
        if not rt:
            raise KehrnelError(code="RUNTIME_NOT_INITIALIZED", status=503, message="Strategy runtime not initialized")
        domain = (body.get("domain") or request.query_params.get("domain") or "").strip().lower()
        if not domain:
            raise KehrnelError(code="DOMAIN_REQUIRED", status=400, message="domain is required")
        op = body.get("op") or "synthetic_generate_batch"
        payload = body.get("payload") or {}
        if not isinstance(payload, dict):
            raise KehrnelError(code="INVALID_INPUT", status=400, message="payload must be an object")
        scope = request_context.current_scope()
        if ":" not in domain:
            domain = scope.slot_for(domain)

        activation = rt.registry.get_activation(env_id, domain)
        if not activation:
            raise KehrnelError(
                code="ACTIVATION_NOT_FOUND",
                status=404,
                message=f"No activation for env {env_id} (domain={domain})",
            )
        require_package(request, activation.strategy_id)
        # Resolve the data store now: the job runs later, outside this request.
        # Synthetic data never goes to a production store.
        from kehrnel.engine.core import data_stores as _ds

        job_manifest = rt.registry.get_manifest(activation.strategy_id)
        job_precondition = rt._job_precondition(activation, job_manifest)
        job_store = _ds.select(
            rt._activation_data_stores(env_id, activation, job_manifest),
            body.get("data_store") or body.get("dataStore") or scope.data_store_for(activation.domain),
        )
        job_op_def = next((o for o in (getattr(job_manifest, "ops", None) or []) if o.name == op), None)
        if _ds.is_synthetic_op(op, getattr(job_op_def, "kind", None)):
            _ds.refuse_synthetic_on_production(job_store, op)
        if not activation.bindings_ref and not activation.bindings:
            raise KehrnelError(
                code="BINDINGS_REF_REQUIRED",
                status=400,
                message="Activation must include bindings_ref.",
            )
        if activation.bindings_ref and not getattr(rt, "bindings_resolver", None):
            raise KehrnelError(
                code="BINDINGS_RESOLVER_NOT_CONFIGURED",
                status=400,
                message=(
                    "Activation uses bindings_ref but no bindings resolver is configured. "
                    "Set KEHRNEL_BINDINGS_RESOLVER or configure HDL resolver env vars."
                ),
                details={
                    "env_id": env_id,
                    "domain": domain,
                    "strategy_id": activation.strategy_id,
                    "activation_id": activation.activation_id,
                    "bindings_ref": activation.bindings_ref,
                    "required_env": [
                        "KEHRNEL_BINDINGS_RESOLVER",
                        "ENV_SECRETS_KEY",
                        "CORE_MONGODB_URL",
                        "CORE_DATABASE_NAME",
                    ],
                },
            )

        prepared_job = await rt.prepare_synthetic_job(
            env_id=env_id, domain=domain, op=op, payload=payload,
            data_store=job_store["id"] if job_store else None,
            activation_precondition=job_precondition,
        )
        job_precondition = prepared_job["activation_precondition"]

        requested_by = (
            identity.get("api_key_fingerprint")
            or request.headers.get("x-api-key")
        )
        activation_now = rt.registry.get_activation(env_id, domain)
        cfg_now = activation_now.config if activation_now else {}
        collections_cfg = cfg_now.get("collections") if isinstance(cfg_now, dict) else {}
        target_collections = {
            "canonical": payload.get("canonical_collection") if payload.get("store_canonical") else None,
            "compositions": ((collections_cfg or {}).get("compositions") or {}).get("name"),
            "search": (
                ((collections_cfg or {}).get("search") or {}).get("name")
                if ((collections_cfg or {}).get("search") or {}).get("enabled", True)
                else None
            ),
        }
        target_database = None
        if activation_now and getattr(activation_now, "bindings", None):
            bindings = getattr(activation_now, "bindings", None)
            # Handle bindings as dict or object
            if isinstance(bindings, dict):
                db_bindings = bindings.get("db")
            else:
                db_bindings = getattr(bindings, "db", None)

            if db_bindings:
                if isinstance(db_bindings, dict):
                    target_database = db_bindings.get("database") or db_bindings.get("name")
                elif not isinstance(db_bindings, str):
                    target_database = getattr(db_bindings, "database", None) or getattr(db_bindings, "name", None)
        if not target_database and activation_now and activation_now.bindings_ref:
            try:
                from kehrnel.engine.core.bindings_resolver import resolve_bindings as _resolve_bindings_ref
                resolved = await _resolve_bindings_ref(
                    rt.bindings_resolver,
                    bindings_ref=activation_now.bindings_ref,
                    env_id=env_id,
                    domain=activation_now.domain,
                    strategy_id=activation_now.strategy_id,
                    op=op,
                    context={"payload": payload or {}, "activation_config": activation_now.config or {}},
                ) or {}
                target_database = ((resolved.get("db") or {}).get("database") if isinstance(resolved, dict) else None)
            except Exception:
                target_database = None
        if job_store:
            target_database = job_store["database"]
        model_source = payload.get("model_source") if isinstance(payload.get("model_source"), dict) else {}
        # Default catalog_collection to "templates" for openEHR domain
        catalog_coll = model_source.get("catalog_collection")
        if not catalog_coll and domain and str(domain).lower() == "openehr":
            catalog_coll = "templates"
        job = await manager.create_job(
            env_id=env_id,
            domain=domain,
            op=op,
            payload=payload,
            metadata={
                "target_database": target_database,
                "data_store": job_store["id"] if job_store else None,
                "target_collections": target_collections,
                "model_source": {
                    "database_name": model_source.get("database_name") or target_database,
                    "catalog_collection": catalog_coll,
                    "links_collection": model_source.get("links_collection"),
                },
            },
            activation_precondition=job_precondition,
            requested_by=requested_by,
            requester_id=identity.get("user_id"),
            team_id=identity.get("team_id"),
        )
        return JSONResponse(status_code=202, content={"ok": True, "job": job})
    except Exception as exc:
        return _error_response(exc)


@router.get("/environments/{env_id}/synthetic/jobs")
async def list_synthetic_jobs(env_id: str, request: Request, domain: str | None = None, status: str | None = None):
    try:
        _require_admin_access(request)
        _require_env_access(request, env_id)
        manager = getattr(request.app.state, "synthetic_job_manager", None)
        if not manager:
            raise KehrnelError(code="JOBS_NOT_AVAILABLE", status=503, message="Synthetic job manager not initialized")
        identity = _request_identity(request)
        jobs = await manager.list_jobs(env_id=env_id, domain=domain)
        if _truthy_env("KEHRNEL_SYNTHETIC_ENFORCE_TEAM_SCOPE", "false"):
            filtered_jobs: list[dict[str, Any]] = []
            for job in jobs:
                try:
                    _enforce_synthetic_team_scope(identity, job)
                    filtered_jobs.append(job)
                except KehrnelError:
                    continue
            jobs = filtered_jobs
        if status:
            jobs = [j for j in jobs if str(j.get("status") or "").lower() == str(status).lower()]
        return {"ok": True, "jobs": jobs}
    except Exception as exc:
        return _error_response(exc)


@router.get("/environments/{env_id}/synthetic/jobs/{job_id}")
async def get_synthetic_job(env_id: str, job_id: str, request: Request):
    try:
        _require_admin_access(request)
        _require_env_access(request, env_id)
        manager = getattr(request.app.state, "synthetic_job_manager", None)
        if not manager:
            raise KehrnelError(code="JOBS_NOT_AVAILABLE", status=503, message="Synthetic job manager not initialized")
        identity = _request_identity(request)
        job = await manager.get_job(job_id)
        if not job or job.get("env_id") != env_id:
            raise KehrnelError(code="JOB_NOT_FOUND", status=404, message=f"Job {job_id} not found for env {env_id}")
        _enforce_synthetic_team_scope(identity, job)
        return {"ok": True, "job": job}
    except Exception as exc:
        return _error_response(exc)


@router.post("/environments/{env_id}/synthetic/jobs/{job_id}/cancel")
async def cancel_synthetic_job(env_id: str, job_id: str, request: Request):
    try:
        _require_admin_access(request)
        _require_env_access(request, env_id)
        manager = getattr(request.app.state, "synthetic_job_manager", None)
        if not manager:
            raise KehrnelError(code="JOBS_NOT_AVAILABLE", status=503, message="Synthetic job manager not initialized")
        identity = _request_identity(request)
        existing = await manager.get_job(job_id)
        if not existing or existing.get("env_id") != env_id:
            raise KehrnelError(code="JOB_NOT_FOUND", status=404, message=f"Job {job_id} not found for env {env_id}")
        _enforce_synthetic_team_scope(identity, existing)
        job = await manager.cancel_job(job_id)
        return {"ok": True, "job": job}
    except Exception as exc:
        return _error_response(exc)


def _require_bound_package(request: Request, env_id: str, domain: str | None):
    if not _truthy_env("KEHRNEL_AUTH_ENABLED", "true") or _local_developer_runtime_allowed(request, env_id):
        return None
    slot = str(domain or "").strip().lower()
    if slot and ":" not in slot:
        slot = request_context.current_scope().slot_for(slot)
    activation = request.app.state.strategy_runtime.registry.get_activation(env_id, slot or None)
    if not activation:
        raise KehrnelError("PREPARATION_REQUIRED", 409, "An explicit strategy activation is required")
    return require_package(request, activation.strategy_id)


def _require_inventory_access(request: Request):
    _require_admin_access(request)
    fingerprint = getattr(request.state, "authenticated_api_key", None)
    inventory_keys = {k.strip() for k in os.getenv("KEHRNEL_INVENTORY_API_KEY_FINGERPRINTS", "").split(",") if k.strip()}
    if _truthy_env("KEHRNEL_AUTH_ENABLED", "true") and fingerprint not in inventory_keys:
        raise KehrnelError("FORBIDDEN", 403, "Installed inventory privileges required")
@router.post("/environments/{env_id}/authoring/openehr.analytics/{op}", tags=["openEHR analytics authoring"])
async def analytics_authoring(env_id: str, op: str, request: Request):
    """Bounded, stateless authoring; never auto-activates or opens a MongoDB adapter."""
    try:
        _require_admin_access(request)
        _require_env_access(request, env_id)
        allowed = {"analytics_source_from_strategy", "analytics_validate_setup", "analytics_default_mapping", "analytics_validate_draft",
                   "analytics_preview_draft", "analytics_validate_configuration", "analytics_reprocessing_plan",
                   "analytics_business_catalog", "analytics_source_inspection_plan", "analytics_source_coverage",
                   "analytics_workbench_plan", "analytics_review_draft"}
        if op not in allowed:
            raise KehrnelError(code="INVALID_INPUT", status=400, message="Not a read-only analytics authoring operation")
        raw = bytearray()
        async for chunk in request.stream():
            raw.extend(chunk)
            if len(raw) > 25 * 1024 * 1024:
                raise KehrnelError(code="PAYLOAD_TOO_LARGE", status=413, message="Authoring request exceeds 25 MiB")
        try:
            body = json.loads(raw)
        except (ValueError, UnicodeDecodeError):
            raise KehrnelError(code="INVALID_INPUT", status=422, message="Invalid JSON authoring request")
        if not isinstance(body, dict) or set(body) - {"payload", "config"}:
            raise KehrnelError(code="INVALID_INPUT", status=422, message="Use payload and optional preview config")
        from kehrnel.engine.core.types import StrategyContext
        from kehrnel.engine.strategies.openehr.analytics.strategy import OpenEHRAnalyticsStrategy
        import jsonschema
        strategy = OpenEHRAnalyticsStrategy()
        config = body.get("config", {})
        if not isinstance(config, dict):
            raise KehrnelError(code="INVALID_INPUT", status=422, message="Configuration must be an object")
        try:
            result = await strategy.run_op(StrategyContext(env_id, config), op, body.get("payload", {}))
        except jsonschema.ValidationError as exc:
            raise KehrnelError(code="INVALID_INPUT", status=422, message=exc.message)
        except (ValueError, KeyError, TypeError) as exc:
            raise KehrnelError(code="INVALID_RULE", status=422, message=str(exc))
        return _json_safe(result)
    except Exception as exc:
        return _error_response(exc)
