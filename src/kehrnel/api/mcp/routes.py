"""Stateless MCP discovery and scoped execution through the existing HTTP API."""
from __future__ import annotations

import json
import asyncio
import os
from urllib.parse import urlsplit

from fastapi import APIRouter, HTTPException, Request
from fastapi.responses import JSONResponse, Response
from jsonschema import Draft202012Validator

from kehrnel.api.core.request_context import resolve_env_id, parse_scope
from .execution import execution_tools, execute, READ_OPS, CORE_READ
from .documentation import documentation_tools, documentation_call, resource_call
from .openehr import openehr_tools, execute_openehr
from .acceptance import acceptance_tools, execute_acceptance, NAMES as ACCEPTANCE_NAMES
from kehrnel.engine.core.errors import KehrnelError

router = APIRouter()
PROTOCOL = "2025-06-18"
MAX_INPUT = 1024 * 1024
MAX_OUTPUT = 64 * 1024
SLOT = {"type": "string", "pattern": "^[a-z][a-z0-9_]{0,39}(:[a-z0-9_-]{1,40})?$", "maxLength": 81}


def _tool(name, description, properties, required=()):
    return {
        "name": name, "description": description,
        "inputSchema": {"type": "object", "properties": properties, "required": list(required), "additionalProperties": False},
        "annotations": {"readOnlyHint": True, "destructiveHint": False, "idempotentHint": True, "openWorldHint": False},
        "_meta": {"contract": "agent-tool/v1", "scope": "environment", "purpose": "runtime-discovery", "sensitivity": "metadata", "maxOutputBytes": MAX_OUTPUT, "maxItems": 100, "evidence": "activation-and-manifest"},
    }


TOOLS = [
    _tool("kehrnel_list_activations", "List up to 20 activated strategy slots and their data-store identifiers in this environment. Does not read records or connection settings.", {"limit": {"type": "integer", "minimum": 1, "maximum": 20}}),
    _tool("kehrnel_describe_strategy", "Describe an activated strategy and up to 100 declared operation names. Includes the reviewed read-only operation names; native write tools require explicit enablement.", {"slot": SLOT}, ("slot",)),
]


def _error(identifier, code, message, status=200):
    return JSONResponse({"jsonrpc": "2.0", "id": identifier, "error": {"code": code, "message": message}}, status_code=status, headers={"Cache-Control": "no-store"})


def _origin(request):
    origin = request.headers.get("origin")
    if not origin:
        return
    parsed = urlsplit(origin)
    same = f"{request.url.scheme}://{request.url.netloc}"
    allowed = {value.strip().rstrip('/') for value in os.getenv("KEHRNEL_CORS_ORIGINS", "").split(',') if value.strip() and value.strip() != '*'}
    if parsed.scheme not in {"http", "https"} or origin.rstrip('/') not in allowed | {same}:
        raise HTTPException(403, "Origin is not permitted")


def _summary(slot, activation):
    return {
        "slot": slot, "strategyId": activation.strategy_id,
        "strategyVersion": activation.version, "activationId": activation.activation_id,
        "dataStores": [{"id": store.get("id"), "purpose": store.get("purpose")} for store in (activation.data_stores or [])[:20]],
        "citation": {"strategyId": activation.strategy_id, "version": activation.version, "manifestDigest": activation.manifest_digest},
    }


def _call(runtime, env_id, name, arguments, scope):
    activations = runtime.registry.list_activations(env_id) or {}
    if scope.slot:
        activations = {slot: activation for slot, activation in activations.items() if slot == scope.slot}
    if name == "kehrnel_list_activations":
        limit = arguments.get("limit", 20)
        return {"activations": [_summary(slot, activation) for slot, activation in sorted(activations.items())[:limit]], "truncated": len(activations) > limit}
    slot = arguments["slot"]
    activation = activations.get(slot)
    if activation is None:
        return {"error": "STRATEGY_NOT_ACTIVE", "message": "That strategy slot is not active in the selected environment."}
    manifest = runtime.registry.get_manifest(activation.strategy_id)
    result = _summary(slot, activation)
    if manifest and manifest.version == activation.version:
        result["name"] = manifest.name
        result["operations"] = [{"name": op.name, "summary": op.summary, "readOnly": op.name in READ_OPS.get(activation.strategy_id, set())} for op in (manifest.ops or [])[:100]]
        result["readOperations"] = sorted((CORE_READ if "query" in getattr(manifest, "capabilities", []) else set()) | (READ_OPS.get(activation.strategy_id, set()) & {op.name for op in manifest.ops}))
    else:
        result["manifestAvailable"] = False
    return result


@router.post("/mcp", tags=["MCP"])
async def mcp(request: Request):
    _origin(request)
    env_id = resolve_env_id(request)  # same key/environment authorization as REST
    scope = parse_scope(request)
    if request.headers.get("mcp-session-id"):
        return _error(None, -32001, "This stateless server has no sessions; initialize again.", 404)
    data = bytearray()
    async for chunk in request.stream():
        data.extend(chunk)
        if len(data) > MAX_INPUT:
            return _error(None, -32600, "Request is too large", 413)
    try:
        message = json.loads(data)
    except (ValueError, UnicodeDecodeError):
        return _error(None, -32700, "Invalid JSON", 400)
    if not isinstance(message, dict) or message.get("jsonrpc") != "2.0" or not isinstance(message.get("method"), str):
        return _error(None, -32600, "Expected one JSON-RPC 2.0 request", 400)
    identifier = message.get("id")
    if isinstance(identifier, (dict, list, bool)):
        return _error(None, -32600, "Invalid request id", 400)
    method = message["method"]
    params = message.get("params", {})
    if not isinstance(params, dict):
        return _error(identifier, -32602, "Parameters must be an object")
    if method != "initialize" and request.headers.get("mcp-protocol-version", PROTOCOL) != PROTOCOL:
        return _error(identifier, -32600, "Unsupported MCP protocol version", 400)
    if "id" not in message:
        if method in {"notifications/initialized", "notifications/cancelled"}:
            return Response(status_code=202)
        return _error(None, -32600, "This method requires a request id", 400)
    if method == "initialize":
        result = {"protocolVersion": PROTOCOL, "capabilities": {"tools": {"listChanged": False}, "resources": {"subscribe": False, "listChanged": False}}, "serverInfo": {"name": "kehrnel", "version": "0.1.0"}, "instructions": "Start with kehrnel_search_documentation and kehrnel_strategy_contract to learn installation, configuration and the four strategy contracts before activation. Documentation resources are also available. For RPS Dual applications use the specialized openehr_* read tools and openehr_explain_workflow; write guidance never executes writes. Strategy acceptance evidence (conformance suites, operation packs) is read with acceptance_suites, acceptance_runs and acceptance_report; runs are never started from MCP. Select one environment, activation slot and data store. Discover operations before calling them. Read-only tools use a reviewed allowlist. Native write tools require KEHRNEL_MCP_ALLOW_WRITES and are unavailable through HDL read-only connections."}
    elif method == "ping":
        result = {}
    elif method in {"resources/list", "resources/read", "resources/templates/list"}:
        try:
            result = resource_call(method, params)
        except ValueError as exc:
            return _error(identifier, -32602, str(exc))
    elif method in {"tools/list", "tools/call"}:
        runtime = getattr(request.app.state, "strategy_runtime", None)
        if method == "tools/list":
            if params:
                return _error(identifier, -32602, "Tool listing does not accept parameters")
            result = {"tools": TOOLS + execution_tools(request) + documentation_tools() + openehr_tools() + acceptance_tools()}
        else:
            if set(params) - {"name", "arguments"}:
                return _error(identifier, -32602, "Unknown tool parameters")
            tool = next((item for item in TOOLS + execution_tools(request) + documentation_tools() + openehr_tools() + acceptance_tools() if item["name"] == params.get("name")), None)
            if tool is None:
                return _error(identifier, -32602, "Unknown or unavailable tool")
            arguments = params.get("arguments", {})
            if not Draft202012Validator(tool["inputSchema"]).is_valid(arguments):
                return _error(identifier, -32602, "Arguments do not match the tool schema")
            try:
                if tool["name"] in {item["name"] for item in documentation_tools()}:
                    output = documentation_call(tool["name"], arguments)
                elif tool["name"] in {item["name"] for item in openehr_tools()}:
                    output = await execute_openehr(request, env_id, tool["name"], arguments, scope)
                elif tool["name"] in ACCEPTANCE_NAMES:
                    output = await execute_acceptance(request, env_id, tool["name"], arguments, scope)
                elif runtime is None:
                    output = {"error": "RUNTIME_UNAVAILABLE", "message": "Strategy runtime is unavailable; documentation remains accessible."}
                else:
                    output = (_call(runtime, env_id, tool["name"], arguments, scope) if tool["name"] in {item["name"] for item in TOOLS}
                              else await execute(request, env_id, tool["name"], arguments, scope))
                content = json.dumps(output, ensure_ascii=False, allow_nan=False)
                if len(content.encode()) > MAX_OUTPUT:
                    output = {"error": "RESULT_TOO_LARGE", "message": "Result exceeds the response budget. Use documentation paging or a narrower contract pointer."}
            except KehrnelError as exc:
                output = {"error": exc.code, "status": exc.status, "message": str(exc)}
            except ValueError as exc:
                output = {"error": "INVALID_TOOL_ARGUMENTS", "message": str(exc)}
            except asyncio.TimeoutError:
                output = {"error": "OPERATION_TIMEOUT", "message": "The API operation exceeded its MCP time budget."}
            except Exception:
                output = {"error": "OPERATION_UNAVAILABLE", "message": "The selected runtime operation could not be completed."}
            result = {"content": [{"type": "text", "text": json.dumps(output, ensure_ascii=False)}], "structuredContent": output, "isError": "error" in output}
    else:
        return _error(identifier, -32601, "Method is not supported")
    return JSONResponse({"jsonrpc": "2.0", "id": identifier, "result": result}, headers={"Cache-Control": "no-store"})


@router.delete("/mcp", tags=["MCP"])
async def end_session(request: Request):
    _origin(request)
    resolve_env_id(request)
    # No session state is ever created. A stale client must reinitialize.
    return Response(status_code=404 if request.headers.get("mcp-session-id") else 204)
