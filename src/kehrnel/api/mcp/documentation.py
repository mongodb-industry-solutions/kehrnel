"""Bounded, packaged documentation; no URL fetching, local-path reads or secrets."""
from functools import lru_cache
from importlib.resources import files
import json
import re
from .execution import _tool

STRATEGIES = ("openehr.rps_dual", "openehr.analytics", "snomedct.mongodb", "fhir.resource_store")
PART_SIZE = 8000
PAGE_SIZE = 20

@lru_cache(maxsize=1)
def bundle():
    return json.loads(files(__package__).joinpath("documentation_bundle.json").read_text())


def documentation_tools():
    strategy = {"enum": list(STRATEGIES)}
    return [
        _tool("kehrnel_search_documentation", "Search or list packaged installation, configuration, API, CLI, MCP and four-strategy guides. No activation needed. Returns exact resource URIs and source digests; read them before configuring a deployment.",
              {"query": {"type": "string", "maxLength": 300}, "strategyId": strategy,
               "offset": {"type": "integer", "minimum": 0}, "limit": {"type": "integer", "minimum": 1, "maximum": 20}}),
        _tool("kehrnel_read_documentation", "Read an exact documentation URI returned by search, in bounded text pages. Follow nextOffset to read the entire guide. These are shipped instructions, never live credentials or clinical records.",
              {"uri": {"type": "string", "maxLength": 500}, "offset": {"type": "integer", "minimum": 0}, "limit": {"type": "integer", "minimum": 1, "maximum": PART_SIZE}}, ("uri",)),
        _tool("kehrnel_strategy_contract", "Read a shipped strategy's complete configuration schema, defaults, storage/index specification or operation input/output schema, even before activation. List operations with pagination. Runtime manifest overrides and effective activation configuration can differ; no tenant bindings or secrets are returned.",
              {"strategyId": strategy, "section": {"enum": ["overview", "schema", "defaults", "spec", "operations", "operation"]},
               "operation": {"type": "string", "maxLength": 100}, "pointer": {"type": "string", "maxLength": 1000},
               "offset": {"type": "integer", "minimum": 0}, "limit": {"type": "integer", "minimum": 1, "maximum": 20}}, ("strategyId",)),
    ]


def _pointer(value, pointer):
    if not pointer: return value
    if not pointer.startswith("/") or re.search(r"~(?![01])", pointer): raise ValueError("Use an RFC 6901 JSON pointer")
    try:
        for token in pointer[1:].split("/"):
            token = token.replace("~1", "/").replace("~0", "~")
            if isinstance(value, list):
                if not re.fullmatch(r"0|[1-9][0-9]*", token): raise ValueError("Invalid array index")
                value = value[int(token)]
            else: value = value[token]
    except (KeyError, IndexError, TypeError): raise ValueError("The contract pointer does not exist") from None
    return value


def documentation_call(name, args):
    data = bundle()
    if name == "kehrnel_search_documentation":
        words = args.get("query", "").casefold().split()
        matches = []
        for doc in data["documents"]:
            if args.get("strategyId") and doc["strategyId"] != args["strategyId"]: continue
            content = (doc["title"] + " " + doc["text"]).casefold()
            if not all(word in content for word in words): continue
            first = content.find(words[0]) if words else 0
            matches.append({k: doc[k] for k in ("uri", "title", "source", "strategyId", "digest")} | {"excerpt": doc["text"][max(0, first-80):first+240], "characters": len(doc["text"])})
        start, limit = args.get("offset", 0), args.get("limit", 20)
        return {"documents": matches[start:start+limit], "total": len(matches), "nextOffset": start+limit if start+limit < len(matches) else None, "bundleDigest": data["digest"]}
    if name == "kehrnel_read_documentation":
        doc = next((d for d in data["documents"] if d["uri"] == args["uri"]), None)
        if doc is None: raise ValueError("Use an exact documentation URI from search")
        start, limit = args.get("offset", 0), args.get("limit", PART_SIZE)
        return {k: doc[k] for k in ("uri", "title", "source", "strategyId", "digest")} | {"text": doc["text"][start:start+limit], "offset": start, "nextOffset": start+limit if start+limit < len(doc["text"]) else None}
    strategy = args["strategyId"]
    contract = data["contracts"][strategy]
    manifest = contract["manifest"]
    section = args.get("section", "overview")
    if section == "overview":
        value = {k: manifest.get(k) for k in ("id", "name", "version", "domain", "summary", "maturity", "capabilities", "interaction_contracts")}
        value["operationCount"] = len(manifest.get("ops", []))
    elif section == "operations":
        start, limit = args.get("offset", 0), args.get("limit", 20)
        operations = manifest.get("ops", [])
        value = {"operations": [{k: op.get(k) for k in ("name", "summary", "kind")} for op in operations[start:start+limit]], "total": len(operations), "nextOffset": start+limit if start+limit < len(operations) else None}
    elif section == "operation":
        value = next((op for op in manifest.get("ops", []) if op["name"] == args.get("operation")), None)
        if value is None: raise ValueError("Choose an operation returned by the operations section")
    else: value = contract[section]
    return {"strategyId": strategy, "version": manifest["version"], "source": "shipped-pack", "section": section,
            "bundleDigest": data["digest"], "value": _pointer(value, args.get("pointer"))}


@lru_cache(maxsize=1)
def resources():
    result = []
    for doc in bundle()["documents"]:
        count = max(1, (len(doc["text"]) + PART_SIZE - 1) // PART_SIZE)
        for part in range(count):
            uri = doc["uri"] if count == 1 else f"{doc['uri']}/part/{part+1}"
            result.append({"uri": uri, "name": f"{doc['title']} ({part+1}/{count})" if count > 1 else doc["title"], "mimeType": "text/markdown", "description": f"{doc['source']} · sha256:{doc['digest']}",
                           "text": doc["text"][part*PART_SIZE:(part+1)*PART_SIZE]})
    return result


def resource_call(method, params):
    if method == "resources/templates/list":
        if params: raise ValueError("No dynamic resource templates are exposed")
        return {"resourceTemplates": []}
    if method == "resources/list":
        if set(params) - {"cursor"}: raise ValueError("Unknown resource-list parameters")
        cursor = params.get("cursor", "0")
        if not isinstance(cursor, str) or not re.fullmatch(r"0|[1-9][0-9]{0,8}", cursor): raise ValueError("Invalid resource cursor")
        start = int(cursor); rows = resources()
        result = {"resources": [{k: v for k, v in row.items() if k != "text"} for row in rows[start:start+PAGE_SIZE]]}
        if start+PAGE_SIZE < len(rows): result["nextCursor"] = str(start+PAGE_SIZE)
        return result
    if set(params) != {"uri"} or not isinstance(params["uri"], str): raise ValueError("resources/read requires one URI")
    row = next((r for r in resources() if r["uri"] == params["uri"]), None)
    if row is None: raise ValueError("Unknown documentation resource")
    return {"contents": [{k: row[k] for k in ("uri", "mimeType", "text")} ]}
