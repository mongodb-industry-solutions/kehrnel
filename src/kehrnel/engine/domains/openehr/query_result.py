"""The public openEHR RESULTSET representation, without execution diagnostics."""
from copy import deepcopy
from datetime import datetime, timezone
import re
from kehrnel.engine.domains.openehr.temporal import milliseconds


def with_projection_aliases(ast):
    """Assign stable, unique output names without mutating the submitted AST."""
    normalized = deepcopy(ast)
    columns = normalized.get("select", {}).get("columns", {}).values()
    explicit = [column.get("alias") for column in columns if column.get("alias")]
    if any(not isinstance(alias, str) for alias in explicit):
        raise ValueError("Projection aliases must be strings")
    if len(explicit) != len(set(explicit)):
        raise ValueError("Projection aliases must be unique")
    used = set(explicit)
    for column in columns:
        if column.get("alias"):
            continue
        value = column.get("value") or {}
        kind = value.get("type")
        if kind == "variable":
            stem = str(value.get("name", "")).lstrip("$")
        elif kind == "dataMatchPath" and value.get("path"):
            stem = "_".join(value["path"].split("/")[:2])
        elif kind in {"aggregateFunctionCall", "functionCall"}:
            stem = str(value.get("function", {}).get("name", "result")).lower() + "Result"
        elif kind == "literal":
            stem = "literal"
        else:
            continue
        stem = re.sub(r"[^A-Za-z0-9_]", "_", stem) or "result"
        alias, suffix = stem, 2
        while alias in used:
            alias = f"{stem}_{suffix}"
            suffix += 1
        used.add(alias)
        column["alias"] = alias
    return normalized


def result_columns(ast):
    return [
        {"name": column["alias"],
         "path": column.get("value", {}).get("path")
                 if column.get("value", {}).get("type") == "dataMatchPath" else None}
        for column in with_projection_aliases(ast).get("select", {}).get("columns", {}).values()
        if column.get("alias")
    ]


def result_set(*, q, executed_aql, columns, rows, href=None):
    meta = {"_type": "RESULTSET", "_schema_version": "1.0.3",
            "_created": milliseconds(datetime.now(timezone.utc)).isoformat(), "_generator": "Kehrnel",
            "_executed_aql": executed_aql}
    if href:
        meta["_href"] = href
    return {"meta": meta, "q": q, "columns": columns,
            "rows": [[row.get(column["name"]) for column in columns] for row in rows]}
