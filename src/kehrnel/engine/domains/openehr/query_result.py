"""The public openEHR RESULTSET representation, without execution diagnostics."""
from datetime import datetime, timezone
from kehrnel.engine.domains.openehr.temporal import milliseconds
from kehrnel.engine.domains.openehr.temporal import milliseconds


def result_columns(ast):
    result = []
    for column in ast.get("select", {}).get("columns", {}).values():
        value = column.get("value") or {}
        kind = value.get("type")
        path = value.get("path") if kind == "dataMatchPath" else None
        alias = column.get("alias")
        if not alias:
            if kind == "variable":
                alias = str(value.get("name", "")).lstrip("$")
            elif path:
                parts = path.split("/")
                alias = "_".join(parts[:2])
            elif kind in {"aggregateFunctionCall", "functionCall"}:
                alias = str(value.get("function", {}).get("name", "result")).lower() + "Result"
            elif kind == "literal":
                alias = "literal"
        if alias:
            result.append({"name": alias, "path": path})
    return result


def result_set(*, q, executed_aql, columns, rows, href=None):
    meta = {"_type": "RESULTSET", "_schema_version": "1.0.3",
            "_created": milliseconds(datetime.now(timezone.utc)).isoformat(), "_generator": "Kehrnel",
            "_executed_aql": executed_aql}
    if href:
        meta["_href"] = href
    return {"meta": meta, "q": q, "columns": columns,
            "rows": [[row.get(column["name"]) for column in columns] for row in rows]}
