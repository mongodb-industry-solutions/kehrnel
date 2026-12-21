# src/kehrnel/api/compatibility/v1/aql/service.py

from motor.motor_asyncio import AsyncIOMotorDatabase
from fastapi import HTTPException, Request, status
from fastapi.responses import JSONResponse
from pymongo.errors import PyMongoError
from typing import List, Dict, Any, Optional, Tuple
import logging
import math
import os
from time import perf_counter
from kehrnel.engine.domains.openehr.query_cache.cache import QueryArtifacts, artifacts_for, fingerprint
from kehrnel.engine.domains.openehr.query_cache.parameters import PreparedQueryError

_utility_artifacts = QueryArtifacts()

def _artifacts(request):
    return artifacts_for(request.app.state) if request is not None else _utility_artifacts

logger = logging.getLogger(__name__)

from kehrnel.api.domains.openehr.aql.repository import (
    save_stored_query,
    find_stored_query_by_name,
    delete_stored_query_by_name,
    find_all_stored_queries,
    execute_aql_query
)
from kehrnel.api.bridge.app.core.config import settings
from kehrnel.api.bridge.app.core.database import resolve_active_openehr_context

from kehrnel.api.domains.openehr.aql.models import StoredQuery, StoredQuerySummary, QueryResponse, MetaData
from kehrnel.engine.domains.openehr.aql.parser import AQLParser
from kehrnel.engine.domains.openehr.aql.aql_to_ast import ParseError
from kehrnel.engine.strategies.openehr.rps_dual.config import build_schema_config, normalize_config
from kehrnel.engine.strategies.openehr.rps_dual.query.compiler import build_runtime_strategy
from kehrnel.engine.strategies.openehr.rps_dual.strategy import _bind_query_params
from kehrnel.engine.strategies.openehr.rps_dual.query.transformers import AQLtoMQLTransformer

PARITY_AQL_FEATURE_MODE = "parity"
EXTENDED_AQL_FEATURE_MODE = "extended"
SUPPORTED_AQL_FEATURE_MODES = (PARITY_AQL_FEATURE_MODE, EXTENDED_AQL_FEATURE_MODE)
EXTENDED_ONLY_AQL_OPERATORS = frozenset({"EXISTS", "NOT EXISTS"})
EXTENDED_ONLY_CONTAINS_FEATURES = frozenset({"NOT CONTAINS"})
EXTENDED_ONLY_AQL_FEATURES = frozenset({"PATH-TO-PATH COMPARISON"})


def _safe_error_message(message: str) -> str:
    debug_enabled = os.getenv("KEHRNEL_DEBUG", "false").lower() in ("1", "true", "yes")
    return message if debug_enabled else "Query execution failed"


def _is_atlas_search_unavailable(exc: PyMongoError) -> bool:
    message = str(exc).lower()
    return "$search stage is only allowed on mongodb atlas" in message


def _dictionary_doc_id(raw_cfg: Dict[str, Any], key: str, fallback: str) -> str:
    collections = raw_cfg.get("collections") if isinstance(raw_cfg, dict) else {}
    collections = collections if isinstance(collections, dict) else {}
    dictionaries = raw_cfg.get("dictionaries") if isinstance(raw_cfg, dict) else {}
    dictionaries = dictionaries if isinstance(dictionaries, dict) else {}
    coding = raw_cfg.get("coding") if isinstance(raw_cfg, dict) else {}
    coding = coding if isinstance(coding, dict) else {}

    coll_cfg = collections.get(key) if isinstance(collections.get(key), dict) else {}
    for field_name in ("doc_id", "docId"):
        value = coll_cfg.get(field_name)
        if isinstance(value, str) and value.strip():
            return value.strip()

    if key == "codes":
        for value in (
            coll_cfg.get("arcodes_doc_id"),
            ((dictionaries.get("arcodes") or {}).get("doc_id") if isinstance(dictionaries.get("arcodes"), dict) else None),
            ((coding.get("archetype_ids") or {}).get("dictionary") if isinstance(coding.get("archetype_ids"), dict) else None),
        ):
            if isinstance(value, str) and value.strip():
                return value.strip()
    elif key == "shortcuts":
        for value in (
            coll_cfg.get("shortcuts_doc_id"),
            ((dictionaries.get("shortcuts") or {}).get("doc_id") if isinstance(dictionaries.get("shortcuts"), dict) else None),
        ):
            if isinstance(value, str) and value.strip():
                return value.strip()

    return fallback


async def _load_shortcut_map(
    db: AsyncIOMotorDatabase,
    *,
    collection: str,
    doc_id: str,
) -> Dict[str, str]:
    doc = await db[collection].find_one({"_id": doc_id}) or {}
    merged: Dict[str, str] = {}
    for key in ("items", "keys", "values"):
        value = doc.get(key)
        if isinstance(value, dict):
            merged.update({str(k): str(v) for k, v in value.items()})
    return merged


async def _detect_collection_format_for(
    db: AsyncIOMotorDatabase,
    collection_name: str,
) -> str:
    try:
        sample_collection = db[collection_name]
        sample = await sample_collection.find_one({})
        if sample and "cn" in sample:
            first_cn_element = sample["cn"][0] if sample["cn"] else {}
            p_value = first_cn_element.get("p", "")
            return "shortened" if len(p_value) < 20 and not str(p_value).startswith("at") else "full"
        if sample and "data" in sample and "cn" not in sample:
            return "shortened"
    except Exception as exc:
        logger.info("Collection format detection failed; defaulting to full: %s", type(exc).__name__)
    return "full"


async def _resolve_transformer_inputs_uncached(
    db: AsyncIOMotorDatabase,
    request: Optional[Request] = None,
    context=None,
) -> Tuple[str, Dict[str, Any], Dict[str, Any], Dict[str, str], Any]:
    raw_cfg: Dict[str, Any] = {}
    strategy_cfg = normalize_config({})
    request_scoped = request is not None
    synced: Dict[str, Any] = {}
    if request is not None:
        # Request execution must fail closed when its activation cannot be
        # resolved. Falling back to mutable process settings could select a
        # different tenant's collections.
        context = context or await resolve_active_openehr_context(request, ensure_ingestion=False)
        raw_cfg = context.get("config") or getattr(context.get("activation"), "config", {}) or {}
        synced = context.get("synced") or {}

    if raw_cfg or request_scoped:
        strategy_cfg = normalize_config(raw_cfg)
        schema_cfgs = build_schema_config(strategy_cfg)
        schema_config = dict(schema_cfgs["composition"])
        search_schema_config = dict(schema_cfgs["search"])
        search_schema_config["enabled"] = strategy_cfg.collections.search.enabled
        if request_scoped:
            request_collections = {
                "composition": synced.get("flat_collection"),
                "search": synced.get("search_collection"),
                "codes": synced.get("codes_collection"),
                "shortcuts": synced.get("shortcuts_collection"),
            }
            missing = [
                name
                for name, value in request_collections.items()
                if not isinstance(value, str) or not value.strip()
            ]
            if missing:
                raise HTTPException(
                    status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
                    detail=(
                        "Resolved openEHR request context is incomplete; refusing process-global "
                        f"AQL collection fallback for: {', '.join(sorted(missing))}."
                    ),
                )
            schema_config.update(
                {
                    "collection": request_collections["composition"],
                    "codes_collection": request_collections["codes"],
                    "shortcuts_collection": request_collections["shortcuts"],
                }
            )
            search_schema_config.update(
                {
                    "collection": request_collections["search"],
                    "lookup_from": request_collections["composition"],
                    "codes_collection": request_collections["codes"],
                    "shortcuts_collection": request_collections["shortcuts"],
                    "index_name": synced.get("search_index_name"),
                    "enabled": bool(synced.get("search_enabled", True)),
                }
            )
    else:
        schema_config = {
            "composition_array": "cn",
            "path_field": "p",
            "data_field": "data",
            "archetype_path": "ap",
            "ehr_id": "ehr_id",
            "comp_id": "comp_id",
            "template_id": "tid",
            "time_committed": "time_c",
            "collection": settings.search_config.flatten_collection,
            "codes_collection": settings.search_config.codes_collection,
            "shortcuts_collection": settings.search_config.shortcuts_collection,
            "codes_doc_id": "ar_code",
            "shortcuts_doc_id": "shortcuts",
            "separator": ".",
        }
        search_schema_config = {
            "composition_array": "sn",
            "path_field": "p",
            "data_field": "data",
            "archetype_path": "ap",
            "ehr_id": "ehr_id",
            "comp_id": "comp_id",
            "template_id": "tid",
            "time_committed": "sort_time",
            "sort_time": "sort_time",
            "collection": settings.search_config.search_collection,
            "lookup_from": settings.search_config.flatten_collection,
            "lookup_as": "full_composition",
            "codes_collection": settings.search_config.codes_collection,
            "shortcuts_collection": settings.search_config.shortcuts_collection,
            "codes_doc_id": "ar_code",
            "shortcuts_doc_id": "shortcuts",
            "separator": ".",
        }

    collection_name = schema_config.get("collection")
    if not collection_name:
        if request_scoped:
            raise HTTPException(
                status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
                detail="Resolved openEHR request context has no AQL composition collection.",
            )
        collection_name = settings.search_config.flatten_collection
    collection_format = await _detect_collection_format_for(db, collection_name)
    schema_config["format"] = collection_format
    search_schema_config["format"] = collection_format
    schema_config.setdefault("archetype_path", "ap")
    search_schema_config.setdefault("archetype_path", "ap")
    if request_scoped:
        for schema_name, candidate in (
            ("composition", schema_config),
            ("search", search_schema_config),
        ):
            for key in ("codes_collection", "shortcuts_collection"):
                value = candidate.get(key)
                if not isinstance(value, str) or not value.strip():
                    raise HTTPException(
                        status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
                        detail=(
                            "Resolved openEHR request context has no "
                            f"{schema_name} {key.replace('_', ' ')}."
                        ),
                    )
    else:
        schema_config.setdefault("codes_collection", settings.search_config.codes_collection)
        schema_config.setdefault("shortcuts_collection", settings.search_config.shortcuts_collection)
        search_schema_config.setdefault("codes_collection", settings.search_config.codes_collection)
        search_schema_config.setdefault("shortcuts_collection", settings.search_config.shortcuts_collection)

    codes_doc_id = _dictionary_doc_id(raw_cfg, "codes", schema_config.get("codes_doc_id", "ar_code"))
    shortcuts_doc_id = _dictionary_doc_id(raw_cfg, "shortcuts", schema_config.get("shortcuts_doc_id", "shortcuts"))
    schema_config["codes_doc_id"] = codes_doc_id
    schema_config["shortcuts_doc_id"] = shortcuts_doc_id
    search_schema_config["codes_doc_id"] = codes_doc_id
    search_schema_config["shortcuts_doc_id"] = shortcuts_doc_id

    shortcut_map = {}
    if not request_scoped or strategy_cfg.transform.apply_shortcuts:
        shortcut_map = await _load_shortcut_map(
            db,
            collection=schema_config["shortcuts_collection"],
            doc_id=shortcuts_doc_id,
        )
    runtime_strategy = build_runtime_strategy(strategy_cfg)
    search_schema_config["query_policy"] = strategy_cfg.collections.search.queryPolicy
    search_schema_config["coverage_config"] = strategy_cfg.model_dump()
    return collection_format, schema_config, search_schema_config, shortcut_map, runtime_strategy


async def _admit_search(db, search_schema, ast, *, requested, force=False):
    if not requested:
        return False
    if search_schema.get("query_policy", "exact") != "indexed":
        if force:
            raise HTTPException(409, detail={"code": "AQL_SEARCH_COVERAGE_UNVERIFIED", "message": "Use the exact query route until an immutable Search projection is certified"})
        return False
    from kehrnel.engine.strategies.openehr.rps_dual.query.search_coverage import require_search_coverage
    from kehrnel.engine.core.errors import KehrnelError
    try:
        await require_search_coverage(db, normalize_config(search_schema.get("coverage_config") or {}), ast)
    except KehrnelError as exc:
        raise HTTPException(exc.status, detail={"code": exc.code, "message": str(exc)}) from exc
    return True


async def _resolve_transformer_inputs(db, request=None):
    if request is not None and not isinstance(request, Request):
        return await _resolve_transformer_inputs_uncached(db, request)
    # Resolve authorization and target on every request, including cache hits.
    context = await resolve_active_openehr_context(request, ensure_ingestion=False) if request is not None else None
    if context:
        activation = context.get("activation")
        scope = fingerprint(["http-aql-v1", context.get("env_id"),
            getattr(activation, "activation_id", None), getattr(activation, "config", {}),
            context.get("data_target_digest"), context.get("synced"),
            getattr(context.get("runtime"), "_query_cache_epoch", 0),
            id(getattr(db, "client", db)), getattr(db, "name", None)])
    else:
        scope = fingerprint(["utility-aql-v1", id(db), settings.search_config.model_dump()])
    async def load():
        inputs = await _resolve_transformer_inputs_uncached(db, request, context=context)
        schema = inputs[1]
        codes = await db[schema["codes_collection"]].find_one({"_id": schema["codes_doc_id"]})
        revision = fingerprint([scope, inputs[:4], codes])
        from kehrnel.engine.strategies.openehr.rps_dual.services.codes_service import _extract_code_items
        return {"inputs": inputs, "revision": revision, "codes": _extract_code_items(codes)}
    try:
        metadata, cache_status = await _artifacts(request).metadata.get_or_build(scope, load)
    except PreparedQueryError as exc:
        raise HTTPException(exc.status, detail={"code": exc.code, "message": str(exc)}) from exc
    if request is not None:
        request.state._query_scope = scope
        request.state._query_revision = metadata["revision"]
        request.state._query_metadata_cache = cache_status
        request.state._query_code_items = metadata["codes"]
    return metadata["inputs"]


async def build_aql_pipeline(
    ast_query: Dict[str, Any],
    db: AsyncIOMotorDatabase,
    ehr_id: str = None,
    request: Optional[Request] = None,
    feature_mode: Optional[str] = None,
    force_search: bool = False,
) -> List[Dict[str, Any]]:
    """
    Builds the MongoDB aggregation pipeline from an AST query.
    Used for debugging purposes.
    """
    enforce_aql_feature_mode(ast_query, feature_mode)

    _, schema_config, search_schema_config, shortcut_map, runtime_strategy = await _resolve_transformer_inputs(
        db,
        request=request,
    )

    transformer = AQLtoMQLTransformer(
        ast_query,
        ehr_id=ehr_id,
        schema_config=schema_config,
        search_schema_config=search_schema_config,
        db=db,
        search_index_name=(
            search_schema_config.get("index_name")
            or ("search_compositions_index" if request is not None else settings.search_config.search_index_name)
        ),
        strategy=runtime_strategy,
        shortcut_map=shortcut_map,
    )

    # Determine which pipeline to build based on strategy
    dual_strategy = bool(
        search_schema_config.get(
            "enabled",
            True if request is not None else settings.search_config.enable_dual_strategy,
        )
    )
    effective_force_search = bool(
        force_search
        or (False if request is not None else settings.search_config.force_search_strategy)
    )
    if await _admit_search(db, search_schema_config, ast_query,
        requested=dual_strategy and transformer.should_use_search_strategy(transformer.ehr_id, effective_force_search),
        force=effective_force_search):
        pipeline = await transformer.build_search_pipeline()
    else:
        pipeline = await transformer.build_pipeline()

    return pipeline


def _extract_columns_from_ast(ast_query: Dict[str, Any]) -> List[Dict[str, Any]]:
    columns = ast_query.get("select", {}).get("columns", {})
    extracted: List[Dict[str, Any]] = []

    for col_data in columns.values():
        if not isinstance(col_data, dict):
            continue

        value_spec = col_data.get("value", {}) if isinstance(col_data.get("value"), dict) else {}
        alias = col_data.get("alias")
        value_type = value_spec.get("type")
        path: Optional[str] = None

        if value_type == "dataMatchPath":
            path = value_spec.get("path")
        elif value_type == "variable":
            variable_name = value_spec.get("name")
            path = variable_name if isinstance(variable_name, str) and variable_name.strip() else None
        elif value_type in {"aggregateFunctionCall", "functionCall"}:
            path = None

        if not alias:
            if value_type == "variable":
                alias = str(value_spec.get("name", "")).lstrip("$")
            elif path:
                alias = path.split("/")[-1] or path.replace("/", "_")
            elif value_type in {"aggregateFunctionCall", "functionCall"}:
                function = value_spec.get("function") if isinstance(value_spec.get("function"), dict) else {}
                function_name = str(function.get("name", "result")).strip().lower() or "result"
                alias = f"{function_name}Result"

        if not alias:
            continue

        extracted.append({"name": alias, "path": path})

    return extracted


def _convert_datetime_objects(obj: Any) -> Any:
    from kehrnel.engine.domains.openehr.temporal import from_bson

    return _aware_datetimes(from_bson(obj))


def _aware_datetimes(obj: Any) -> Any:
    from datetime import datetime, timezone
    if isinstance(obj, datetime) and obj.tzinfo is None:
        obj = obj.replace(tzinfo=timezone.utc)
    if isinstance(obj, dict):
        return {k: _aware_datetimes(v) for k, v in obj.items()}
    if isinstance(obj, list):
        return [_aware_datetimes(item) for item in obj]
    if isinstance(obj, float):
        if math.isfinite(obj):
            return float(format(obj, ".15g"))
        return obj
    if hasattr(obj, "isoformat"):
        return obj.isoformat()
    return obj


def normalize_aql_feature_mode(feature_mode: Optional[str]) -> str:
    normalized = (feature_mode or PARITY_AQL_FEATURE_MODE).strip().lower() or PARITY_AQL_FEATURE_MODE
    if normalized not in SUPPORTED_AQL_FEATURE_MODES:
        supported = ", ".join(SUPPORTED_AQL_FEATURE_MODES)
        raise ValueError(
            f"Unsupported AQL feature mode '{feature_mode}'. Supported modes: {supported}."
        )
    return normalized


def enforce_aql_feature_mode(ast_query: Dict[str, Any], feature_mode: Optional[str]) -> str:
    normalized_mode = normalize_aql_feature_mode(feature_mode)
    if normalized_mode == EXTENDED_AQL_FEATURE_MODE:
        return normalized_mode

    operators = _collect_extended_only_operators(ast_query)
    if operators:
        raise NotImplementedError(
            "AQL feature(s) require X-AQL-Feature-Mode: extended: "
            + ", ".join(sorted(operators))
        )

    return normalized_mode


def _collect_extended_only_operators(node: Any) -> set[str]:
    found: set[str] = set()
    _collect_extended_only_operators_recursive(node, found)
    return found


def _collect_extended_only_operators_recursive(node: Any, found: set[str]) -> None:
    if isinstance(node, dict):
        operator = node.get("operator")
        if isinstance(operator, str):
            normalized_operator = operator.strip().upper()
            if normalized_operator in EXTENDED_ONLY_AQL_OPERATORS:
                found.add(normalized_operator)
            if _is_path_to_path_comparison(node):
                found.update(EXTENDED_ONLY_AQL_FEATURES)
        if node.get("containsNegated"):
            found.update(EXTENDED_ONLY_CONTAINS_FEATURES)
        for value in node.values():
            _collect_extended_only_operators_recursive(value, found)
    elif isinstance(node, list):
        for item in node:
            _collect_extended_only_operators_recursive(item, found)


def _is_path_to_path_comparison(node: Dict[str, Any]) -> bool:
    operator = str(node.get("operator") or "").strip().upper()
    if operator not in {"=", "!=", "<>", ">", ">=", "<", "<="}:
        return False
    path = node.get("path")
    value = node.get("value")
    return (
        isinstance(path, str)
        and "/" in path
        and isinstance(value, dict)
        and value.get("type") == "dataMatchPath"
        and isinstance(value.get("path"), str)
        and "/" in value["path"]
    )


def _apply_query_runtime_options(
    ast_query: Dict[str, Any],
    *,
    parameters: Optional[Dict[str, Any]] = None,
    fetch: Optional[int] = None,
    offset: Optional[int] = None,
) -> Dict[str, Any]:
    if parameters is not None:
        missing_params: set[str] = set()
        effective_ast = _bind_query_params(ast_query, parameters, missing_params)
        if missing_params:
            raise ValueError(
                "Missing query parameter values for: "
                + ", ".join(sorted(missing_params))
            )
    else:
        effective_ast = dict(ast_query)

    if offset is not None and fetch is None and effective_ast.get("limit") is None:
        raise ValueError(
            "offset without fetch/LIMIT is not supported yet for the shared runtime contract."
        )

    if fetch is not None:
        effective_ast["limit"] = fetch
    if offset is not None:
        effective_ast["offset"] = offset

    return effective_ast


async def execute_aql_query_payload(
    *,
    ast_query: Dict[str, Any],
    request_url: str,
    db: AsyncIOMotorDatabase,
    ehr_id: str = None,
    request: Optional[Request] = None,
    executed_aql: Optional[str] = None,
    include_executed_aql: bool = True,
    include_explain: bool = False,
    query_parameters: Optional[Dict[str, Any]] = None,
    fetch: Optional[int] = None,
    offset: Optional[int] = None,
    timeout_ms: Optional[int] = None,
    feature_mode: Optional[str] = None,
    force_search: bool = False,
    _compile_only: bool = False,
    _prepared_plan: Optional[Dict[str, Any]] = None,
    _resolved_inputs=None,
) -> Dict[str, Any]:
    started = perf_counter()
    inputs = _resolved_inputs if _resolved_inputs is not None else await _resolve_transformer_inputs(db, request=request)
    collection_format, schema_config, search_schema_config, shortcut_map, runtime_strategy = inputs

    metadata_ms = (perf_counter() - started) * 1000
    effective_ast = _apply_query_runtime_options(
        ast_query,
        parameters=query_parameters,
        fetch=fetch,
        offset=offset,
    )
    normalized_feature_mode = enforce_aql_feature_mode(effective_ast, feature_mode)

    transformer = AQLtoMQLTransformer(
        effective_ast,
        ehr_id=ehr_id,
        schema_config=schema_config,
        search_schema_config=search_schema_config,
        db=db,
        search_index_name=(
            search_schema_config.get("index_name")
            or ("search_compositions_index" if request is not None else settings.search_config.search_index_name)
        ),
        strategy=runtime_strategy,
        shortcut_map=shortcut_map,
    )

    if request is not None and hasattr(request.state, "_query_code_items") and transformer.archetype_resolver is not None:
        transformer.archetype_resolver.seed_code_items(request.state._query_code_items)

    dual_strategy = bool(
        search_schema_config.get(
            "enabled",
            True if request is not None else settings.search_config.enable_dual_strategy,
        )
    )
    effective_force_search = bool(
        force_search
        or (False if request is not None else settings.search_config.force_search_strategy)
    )
    use_search_strategy = await _admit_search(db, search_schema_config, effective_ast,
        requested=dual_strategy and transformer.should_use_search_strategy(transformer.ehr_id, effective_force_search),
        force=effective_force_search)

    logger.info(
        "AQL strategy decision: %s (ehr_id=%s, dual_strategy=%s, force_search=%s)",
        "SEARCH" if use_search_strategy else "MATCH",
        "provided" if ehr_id else "none",
        dual_strategy,
        effective_force_search,
    )

    async def compile_plan():
        if use_search_strategy:
            pipeline = await transformer.build_search_pipeline()
            target = search_schema_config["collection"]
        else:
            pipeline = await transformer.build_pipeline()
            target = schema_config["collection"]
        return {"pipeline": pipeline, "collection": target, "use_search": use_search_strategy}

    compiling = perf_counter()
    if _compile_only:
        return await compile_plan()
    if _prepared_plan is not None:
        plan, cache_status = _prepared_plan, "prepared"
    elif request is not None and hasattr(request.state, "_query_revision"):
        key = fingerprint([request.state._query_revision, effective_ast, ehr_id,
                           normalized_feature_mode, effective_force_search])
        try:
            plan, cache_status = await _artifacts(request).plans.get_or_build(key, compile_plan)
        except PreparedQueryError as exc:
            raise HTTPException(exc.status, detail={"code": exc.code, "message": str(exc)}) from exc
    else:
        plan, cache_status = await compile_plan(), "disabled"
    compile_ms = (perf_counter() - compiling) * 1000
    pipeline, target_collection, use_search_strategy = plan["pipeline"], plan["collection"], plan["use_search"]

    logger.info(
        "Built %s pipeline with %s stages, targeting collection: %s",
        "search" if use_search_strategy else "standard",
        len(pipeline),
        target_collection,
    )

    db_started = perf_counter()
    try:
        results = await execute_aql_query(
            pipeline=pipeline,
            db=db,
            collection_format=collection_format,
            use_search_collection=use_search_strategy,
            collection_name=target_collection,
        )
    except PyMongoError as exc:
        if _prepared_plan is None and use_search_strategy and _is_atlas_search_unavailable(exc):
            logger.warning(
                "Atlas Search is unavailable for this MongoDB target; retrying AQL with the standard match pipeline."
            )
            pipeline = await transformer.build_pipeline()
            target_collection = schema_config["collection"]
            use_search_strategy = False
            results = await execute_aql_query(
                pipeline=pipeline,
                db=db,
                collection_format=collection_format,
                use_search_collection=False,
                collection_name=target_collection,
            )
        else:
            raise

    db_ms = (perf_counter() - db_started) * 1000
    rows = results if isinstance(results, list) else ([results] if results else [])
    serializable_rows = [_convert_datetime_objects(result) for result in rows]
    columns = _extract_columns_from_ast(effective_ast)

    meta = {
        "href": str(request_url),
        "type": "RESULTSET",
        "schemaVersion": "1.0.4",
        "generator": "PythonEHRBase/1.0.0",
        "rowCount": len(serializable_rows),
        "strategy": "search" if use_search_strategy else "match",
    }
    if include_executed_aql and executed_aql:
        meta["executedAql"] = executed_aql
    if timeout_ms is not None:
        meta["timeoutMsRequested"] = timeout_ms

    debug = None
    if include_explain:
        debug = {
            "ast": effective_ast,
            "pipeline": pipeline,
            "strategy": meta["strategy"],
            "collection": target_collection,
            "parameters": query_parameters or {},
            "ehrId": ehr_id,
            "fetch": fetch,
            "offset": offset,
            "featureMode": normalized_feature_mode,
        }

    if request is not None:
        request.state._query_timings = {"metadata": metadata_ms, "compile_bind": compile_ms,
            "db_fetch": db_ms, "service": (perf_counter() - started) * 1000}
        request.state._query_plan_cache = cache_status

    return {
        "columns": columns,
        "rows": serializable_rows,
        "meta": meta,
        "debug": debug,
    }


async def process_aql_ast_query(
    ast_query: Dict[str, Any],
    request_url: str,
    db: AsyncIOMotorDatabase,
    ehr_id: str = None,
    request: Optional[Request] = None,
    feature_mode: Optional[str] = None,
) -> QueryResponse:
    """
    Handles the lifecycle of executing an AST query.
    1. Transforms AST to MQL.
    2. Executes MQL against the database.
    3. Formats the results into the standard response model.
    """

    try:
        payload = await execute_aql_query_payload(
            ast_query=ast_query,
            request_url=request_url,
            db=db,
            ehr_id=ehr_id,
            request=request,
            include_executed_aql=False,
            feature_mode=feature_mode,
        )
        return JSONResponse(
            content={
                "query": ast_query,
                "columns": payload["columns"],
                "rows": payload["rows"],
            },
            status_code=200
        )
    except PyMongoError:
        logger.error("AST query execution failed", exc_info=False)
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail=_safe_error_message("Database error during query execution")
        )
    except (ValueError, NotImplementedError) as e:
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail=f"Error processing AST query: {e}"
        )


async def process_aql_query(
    aql_query: str,
    request_url: str,
    db: AsyncIOMotorDatabase,
    ehr_id: str = None,
    request: Optional[Request] = None,
    query_parameters: Optional[Dict[str, Any]] = None,
    fetch: Optional[int] = None,
    offset: Optional[int] = None,
    include_explain: bool = False,
    timeout_ms: Optional[int] = None,
    feature_mode: Optional[str] = None,
    force_search: bool = False,
) -> QueryResponse:
    """
    Handles the full lifecycle of executing an AQL query.
    1. Parses AQL to AST.
    2. Transforms AST to MQL.
    3. Executes MQL against the database.
    4. Formats the results into the standard response model.
    """

    try:
        started = perf_counter()
        # Step 1: Parse AQL into AST
        ast = _artifacts(request).parse(aql_query, lambda text: AQLParser(text).parse_with_method("handwritten"), "http-aql-v1")
        parse_ms = (perf_counter() - started) * 1000
        payload = await execute_aql_query_payload(
            ast_query=ast,
            request_url=request_url,
            db=db,
            ehr_id=ehr_id,
            request=request,
            executed_aql=aql_query,
            include_executed_aql=True,
            include_explain=include_explain,
            query_parameters=query_parameters,
            fetch=fetch,
            offset=offset,
            timeout_ms=timeout_ms,
            feature_mode=feature_mode,
            force_search=force_search,
        )

        if request is not None:
            request.state._query_timings["parse"] = parse_ms
            request.state._query_timings["service"] = (perf_counter() - started) * 1000
        meta = MetaData(
            href=str(request_url),
            executed_aql=aql_query
        )
        return QueryResponse(meta=meta, q=aql_query, columns=payload["columns"], rows=payload["rows"])

    except PyMongoError:
        logger.error("AQL query execution failed", exc_info=False)
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail=_safe_error_message("Database error during query execution")
        )
    except ParseError as e:
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail=f"AQL parsing failed: {e}",
        )
    except (ValueError, NotImplementedError) as e:
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail=f"Error processing AQL query: {e}"
        )



async def create_or_update_stored_query(name: str, aql_query: str, db: AsyncIOMotorDatabase) -> None:
    """
    Handles the logic for creating or updating a stored query.
    """
    try:
        await save_stored_query(name=name, aql_query=aql_query, db=db)
    except PyMongoError:
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail=_safe_error_message(f"Database error while saving stored query '{name}'")
        )

async def retrieve_stored_query(name: str, db: AsyncIOMotorDatabase) -> StoredQuery:
    """
    Handles the logic for retrieving a stored query by its name.
    """
    query_doc = await find_stored_query_by_name(name, db)
    if not query_doc:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=f"Stored query with name '{name}' not found."
        )
    return StoredQuery.model_validate(query_doc)

async def list_all_stored_queries(db: AsyncIOMotorDatabase) -> List[StoredQuerySummary]:
    """Handles the logic for listing all stored queries."""
    try:
        query_docs = await find_all_stored_queries(db)
        return [StoredQuerySummary.model_validate(doc) for doc in query_docs]
    except PyMongoError:
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail=_safe_error_message("Database error while listing stored queries")
        )

async def remove_stored_query(name: str, db: AsyncIOMotorDatabase) -> None:
    """
    Handles the logic for deleting a stored query.
    """
    try:
        deleted_count = await delete_stored_query_by_name(name, db)
        if deleted_count == 0:
            raise HTTPException(
                status_code=status.HTTP_404_NOT_FOUND,
                detail=f"Stored query with name '{name}' not found for deletion."
            )
    except PyMongoError:
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail=_safe_error_message(f"Database error while deleting stored query '{name}'")
        )

def query_timing_headers(request):
    timings = getattr(request.state, "_query_timings", {})
    return {
        "Server-Timing": ", ".join(f"{name};dur={value:.3f}" for name, value in timings.items()),
        "X-Kehrnel-Query-Cache": getattr(request.state, "_query_plan_cache", "none"),
    }


async def prepare_aql_query(request, db, payload, feature_mode=None):
    try:
        if set(payload) - {"aql", "parameterTypes", "ehrId", "fetch", "offset", "forceSearch"}:
            raise PreparedQueryError("Unknown prepare option")
        raw = payload.get("aql")
        artifacts = _artifacts(request)
        ast = artifacts.parse(raw, lambda text: AQLParser(text).parse_with_method("handwritten"), "http-aql-v1")
        mode = enforce_aql_feature_mode(ast, feature_mode)
        options = {"ehr_id": payload.get("ehrId"), "fetch": payload.get("fetch"),
                   "offset": payload.get("offset"), "force_search": payload.get("forceSearch", False),
                   "feature_mode": mode}
        if options["ehr_id"] is not None and not isinstance(options["ehr_id"], str):
            raise PreparedQueryError("ehrId must be a string")
        if type(options["force_search"]) is not bool:
            raise PreparedQueryError("forceSearch must be a boolean")
        for key in ("fetch", "offset"):
            if options[key] is not None and (type(options[key]) is not int or options[key] < 0):
                raise PreparedQueryError(f"{key} must be a nonnegative integer")
        inputs = await _resolve_transformer_inputs(db, request)
        scope, revision = request.state._query_scope, request.state._query_revision
        async def compile(parameters):
            return await execute_aql_query_payload(ast_query=ast, request_url=str(request.url),
                db=db, request=request, query_parameters=parameters, _compile_only=True, _resolved_inputs=inputs, **options)
        return await artifacts.prepare(scope=scope, revision=revision, ast=ast,
            types=payload.get("parameterTypes", {}), compile=compile, options=options)
    except PreparedQueryError as exc:
        raise HTTPException(exc.status, detail={"code": exc.code, "message": str(exc)}) from exc
    except (ParseError, ValueError, TypeError, NotImplementedError) as exc:
        raise HTTPException(400, detail="Cannot prepare this AQL query") from exc


async def execute_prepared_aql_query(request, db, token, payload):
    started = perf_counter()
    try:
        if set(payload) - {"parameters"}:
            raise PreparedQueryError("Execute accepts only parameters; query options are fixed at preparation")
        inputs = await _resolve_transformer_inputs(db, request)
        metadata_ms = (perf_counter() - started) * 1000
        binding = perf_counter()
        plan, record = _artifacts(request).bind(token, scope=request.state._query_scope,
            revision=request.state._query_revision, parameters=payload.get("parameters", {}))
        bind_ms = (perf_counter() - binding) * 1000
        result = await execute_aql_query_payload(ast_query=record["ast"], request_url=str(request.url),
            db=db, request=request, query_parameters=payload.get("parameters", {}),
            _prepared_plan=plan, _resolved_inputs=inputs, **record["options"])
        request.state._query_timings["metadata"] = metadata_ms
        request.state._query_timings["compile_bind"] += bind_ms
        request.state._query_timings["service"] = (perf_counter() - started) * 1000
        return {"columns": result["columns"], "rows": result["rows"], "meta": result["meta"]}
    except PreparedQueryError as exc:
        raise HTTPException(exc.status, detail={"code": exc.code, "message": str(exc)}) from exc
    except PyMongoError as exc:
        raise HTTPException(502, detail="Prepared query database execution failed") from exc
