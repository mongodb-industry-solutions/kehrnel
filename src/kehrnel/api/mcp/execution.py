"""MCP execution delegates to the authenticated HTTP API, never a second runtime.

Read tools have a reviewed operation allowlist. Native API execution is opt-in
and never available to HDL's read-only connections. Headers fix one environment,
activation slot and store; the API still enforces its own privileges/readiness.
"""
from __future__ import annotations
import asyncio
import base64
import os
from urllib.parse import quote

import httpx
from fastapi.routing import APIRoute
from jsonschema import Draft202012Validator

READ_OPS = {
    "fhir.resource_store": {
        "fhir_migration_list", "fhir_migration_get", "fhir_synthetic_source_list", "fhir_reference_integrity",
        "fhir_cohort_catalog", "fhir_cohort_plan", "fhir_index_manifest", "fhir_semantic_preview",
        "fhir_native_query", "fhir_search", "fhir_list_search_params", "fhir_resource_catalog",
        "fhir_capabilities", "fhir_support_matrix", "fhir_stats", "fhir_everything",
        "patient_record_get", "patient_record_stats", "view_list", "view_get", "view_query",
    },
    "snomedct.mongodb": {
        "snomed_readiness", "snomed_capabilities", "snomed_validate_code", "snomed_subsumes",
        "snomed_list_value_sets", "snomed_validate_value_set", "snomed_lookup", "snomed_search",
        "snomed_ecl", "snomed_hybrid_search", "snomed_concept_children", "snomed_concept_descendants",
        "snomed_concept_ancestors", "snomed_expand_value_set", "snomed_relationship_search",
        "snomed_semantic_facets", "snomed_parse_ecl", "snomed_compile_ecl", "snomed_ground_note",
        "snomed_suggest", "snomed_concept_history", "snomed_query_grounded_corpus",
    },
    "openehr.rps_dual": {"list_native_ehrs", "list_native_compositions", "fetch_native_composition"},
    "openehr.rps_dual_ibm": {"list_native_ehrs", "list_native_compositions", "fetch_native_composition"},
    "openehr.analytics": {
        "analytics_preview", "analytics_rules", "analytics_coverage", "analytics_default_mapping",
        "analytics_validate_draft", "analytics_preview_draft", "analytics_validate_configuration",
        "analytics_jobs", "analytics_reprocessing_plan", "analytics_business_catalog",
        "analytics_source_inspection_plan", "analytics_source_coverage", "analytics_workbench_plan",
        "analytics_workbench", "analytics_review_draft", "analytics_index_status",
        "analytics_query", "analytics_sequence", "analytics_timeline", "analytics_serving_catalog",
    },
}
CORE_READ = {"query", "compile_query"}
API_PREFIXES = ("/environments", "/strategies", "/ops", "/bundles", "/api/")
MAX_RESULT = 64 * 1024
STORE = {"type": "string", "pattern": "^[a-z0-9][a-z0-9-]{0,39}$"}
SLOT = {"type": "string", "pattern": "^[a-z][a-z0-9_]{0,39}(:[a-z0-9_-]{1,40})?$"}


def writes_enabled(request):
    return os.getenv("KEHRNEL_MCP_ALLOW_WRITES", "false").lower() in {"true", "1", "yes"} and request.headers.get("x-hdl-access", "").lower() != "read-only"


def _tool(name, description, properties, required=(), read=True):
    return {"name": name, "description": description,
            "inputSchema": {"type": "object", "properties": properties, "required": list(required), "additionalProperties": False},
            "annotations": {"readOnlyHint": read, "destructiveHint": not read, "idempotentHint": read, "openWorldHint": False},
            "_meta": {"contract": "agent-tool/v1", "scope": "environment", "maxOutputBytes": MAX_RESULT, "timeoutSeconds": 120}}


def execution_tools(request):
    scope = {"slot": SLOT, "dataStore": STORE}
    operation = {**scope, "operation": {"type": "string", "minLength": 1, "maxLength": 100}, "payload": {"type": "object"}}
    result = [
        _tool("kehrnel_api_catalog", "Discover registered API routes, including runtime routes omitted from OpenAPI. Returns one bounded page; this grants no execution permission.",
              {"offset": {"type": "integer", "minimum": 0}, "limit": {"type": "integer", "minimum": 1, "maximum": 20}, "path": {"type": "string", "maxLength": 500}}),
        _tool("kehrnel_read_operation", "Execute a reviewed read-only operation for the exact active slot and data store. Supports openEHR RPS Dual AQL/native reads, analytics rules/queries/timelines/sequences, FHIR search/catalogs and SNOMED terminology reads. Use describe_strategy to discover eligible operation names.", operation, ("slot", "dataStore", "operation")),
    ]
    if writes_enabled(request):
        result += [
            _tool("kehrnel_run_operation", "Run a standard runtime operation or any operation declared by the active strategy. Can change data/indexes. Same authorization, readiness and schema validation as POST /environments/{env}/run.", operation, ("slot", "dataStore", "operation"), read=False),
            _tool("kehrnel_api_request", "Call a registered Kehrnel API route using its exact path template from api_catalog. Can activate strategies, set up/drop stores, pin releases or use domain APIs. Environment is injected; no arbitrary URLs or credentials. HTTP permissions and typed destructive confirmations still apply.",
                  {**scope, "method": {"enum": ["GET", "POST", "PUT", "PATCH", "DELETE"]}, "path": {"type": "string", "maxLength": 500},
                   "pathParameters": {"type": "object", "additionalProperties": {"type": "string", "maxLength": 500}},
                   "query": {"type": "object"}, "body": {}, "bodyBase64": {"type": "string"},
                   "contentType": {"type": "string", "maxLength": 200},
                   "requestHeaders": {"type": "object", "properties": {"if-match": {"type": "string"}, "if-none-match": {"type": "string"}, "prefer": {"type": "string"}, "accept": {"type": "string"}}, "additionalProperties": False}},
                  ("method", "path"), read=False),
        ]
    return result


def api_routes(app):
    return [route for route in app.routes if isinstance(route, APIRoute) and any(route.path == p or route.path.startswith(p + "/") or (p.endswith("/") and route.path.startswith(p)) for p in API_PREFIXES)
            and route.path != "/api/mcp" and not route.path.startswith("/api/mcp/")]


def _scope_check(values, env, slot=None, store=None):
    # Prevent envelope fields (including source environments) silently overriding
    # the MCP connection. Opaque clinical bodies retain their own identifiers.
    for key in ("env_id", "environment", "environment_id", "env"):
        if key in values and str(values[key]) != env:
            raise ValueError("The environment is fixed by this MCP connection")
    for key in ("data_store", "dataStore", "store_id"):
        if store and key in values and str(values[key]) != store:
            raise ValueError("The data store must match the selected MCP store")
    if slot and values.get("domain") and str(values["domain"]).lower() not in {slot, slot.split(":")[0]}:
        raise ValueError("The strategy must match the selected MCP slot")
    if slot and values.get("variant") and str(values["variant"]) != slot.partition(":")[2]:
        raise ValueError("The variant must match the selected MCP slot")


async def _http(request, env, method, path, *, slot=None, store=None, query=None, body=None, raw=None, content_type=None, extra_headers=None, text_page=None):
    headers = {name: request.headers[name] for name in ("x-api-key", "x-hdl-access", "x-hdl-principal", "x-hdl-agent-connection", "x-request-id") if name in request.headers}
    headers.update(extra_headers or {})
    headers["x-kehrnel-env"] = env
    if slot: headers["x-kehrnel-strategy"] = slot
    if store: headers["x-kehrnel-data-store"] = store
    if content_type: headers["content-type"] = content_type
    transport = httpx.ASGITransport(app=request.app, raise_app_exceptions=False)
    async with httpx.AsyncClient(transport=transport, base_url="http://kehrnel.internal", follow_redirects=False) as client:
        kwargs = {"content": raw} if raw is not None else {"json": body} if body is not None else {}
        response = await asyncio.wait_for(client.request(method, path, params=query, headers=headers, **kwargs), timeout=120)
    if text_page is not None and response.is_success:
        if len(response.content) > 1024 * 1024:
            return {"error": "RESULT_TOO_LARGE", "message": "Template exceeds 1 MiB; retrieve it using the direct API."}
        start, limit = text_page
        text = response.text
        return {"status": response.status_code, "result": {"text": text[start:start+limit], "offset": start,
                "nextOffset": start+limit if start+limit < len(text) else None,
                "etag": response.headers.get("etag"), "contentType": response.headers.get("content-type")}}
    if len(response.content) > MAX_RESULT:
        return {"error": "RESULT_TOO_LARGE", "message": "Use a smaller limit or paginated API request; the result exceeds 64 KiB."}
    try: result = response.json()
    except ValueError: result = {"bodyBase64": base64.b64encode(response.content).decode(), "contentType": response.headers.get("content-type")}
    if response.status_code >= 400:
        return {"error": "API_REQUEST_FAILED", "status": response.status_code, "result": result}
    return {"status": response.status_code, "result": result}


async def execute(request, env, name, args, scope):
    runtime = request.app.state.strategy_runtime
    slot, store = args.get("slot"), args.get("dataStore")
    if scope.slot and slot and slot != scope.slot: raise ValueError("The slot conflicts with the request header")
    if scope.data_store and store and store != scope.data_store: raise ValueError("The store conflicts with the request header")
    slot, store = slot or scope.slot, store or scope.data_store
    if name == "kehrnel_api_catalog":
        routes = sorted(api_routes(request.app), key=lambda route: (route.path, sorted(route.methods)))
        if args.get("path"): routes = [route for route in routes if route.path == args["path"]]
        start, limit = args.get("offset", 0), args.get("limit", 20)
        rows = []
        for route in routes[start:start+limit]:
            entry = {"path": route.path, "methods": sorted(route.methods), "summary": route.summary or route.name,
                     "pathParameters": list(route.param_convertors), "queryParameters": [p.alias for p in route.dependant.query_params]}
            field = route.body_field
            if field:
                typ = getattr(field, "type_", None)
                entry["bodySchema"] = typ.model_json_schema() if hasattr(typ, "model_json_schema") else {"type": "object"}
            rows.append(entry)
        return {"routes": rows, "nextOffset": start+limit if start+limit < len(routes) else None}
    if name in {"kehrnel_run_operation", "kehrnel_api_request"} and not writes_enabled(request):
        raise ValueError("Native write-capable tools are disabled for this connection")
    if name in {"kehrnel_run_operation", "kehrnel_read_operation"}:
        activation = (runtime.registry.list_activations(env) or {}).get(slot)
        if activation is None: raise ValueError("The selected strategy slot is not active")
        if not any(item.get("id") == store for item in (activation.data_stores or [])):
            raise ValueError("The selected data store does not belong to this activation")
        operation = args["operation"]
        payload = args.get("payload", {})
        _scope_check(payload, env, slot, store)
        if name == "kehrnel_read_operation" and operation not in CORE_READ | READ_OPS.get(activation.strategy_id, set()):
            raise ValueError("This operation is not on the reviewed read-only allowlist")
        manifest = runtime.registry.get_manifest(activation.strategy_id)
        if manifest is None or (manifest.version != activation.version and str(activation.version).lower() not in {"latest", "current"}): raise ValueError("The active manifest version is unavailable")
        definition = next((op for op in manifest.ops if op.name == operation), None)
        if definition and not Draft202012Validator(definition.input_schema).is_valid(payload):
            raise ValueError("The payload does not match the strategy operation schema")
        if definition is None and operation not in {"plan", "apply", "transform", "ingest", "query", "compile_query", "prepare_query"}:
            raise ValueError("This operation is not declared by the active strategy")
        result = await _http(request, env, "POST", f"/environments/{quote(env, safe='')}/run", slot=slot, store=store,
                             body={"operation": operation, "domain": slot, "payload": payload})
        result["citation"] = {"strategyId": activation.strategy_id, "version": activation.version, "manifestDigest": activation.manifest_digest, "slot": slot, "dataStore": store}
        return result
    template, method = args["path"], args["method"]
    route = next((route for route in api_routes(request.app) if route.path == template and method in route.methods), None)
    if route is None: raise ValueError("Use a registered API method and exact path template from api_catalog")
    params = dict(args.get("pathParameters", {}))
    _scope_check(params, env, slot, store)
    if "env_id" in route.param_convertors: params["env_id"] = env
    if set(params) != set(route.param_convertors): raise ValueError("Path parameters do not match this API route")
    for key in ("slot", "domain"):
        if slot and key in params and params[key] != slot: raise ValueError("Path slot differs from selected slot")
    if store and params.get("store_id", store) != store: raise ValueError("Path store differs from selected store")
    path = route.url_path_for(route.name, **params)
    # Refuse separators/traversal even for path converters. API routes taking
    # relative asset paths should be called directly for such assets.
    if any('/' in value or '\\' in value or '%' in value or value in {'.', '..'} for value in params.values()):
        raise ValueError("Path parameters must be single unescaped path segments")
    query = args.get("query", {})
    _scope_check(query, env, slot, store)
    body = args.get("body")
    if isinstance(body, dict): _scope_check(body, env, slot, store)
    if "bodyBase64" in args and "body" in args: raise ValueError("Choose body or bodyBase64")
    raw = base64.b64decode(args["bodyBase64"], validate=True) if "bodyBase64" in args else None
    return await _http(request, env, method, str(path), slot=slot, store=store, query=query, body=body, raw=raw,
                       content_type=args.get("contentType"), extra_headers=args.get("requestHeaders"))
