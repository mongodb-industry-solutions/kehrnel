"""SQL-on-FHIR style view engine for ``fhir.analytics_views``.

A ViewDefinition (SQL-on-FHIR v2 subset) flattens one resource type into rows::

    {"name": "observation_values", "resource": "Observation",
     "where": [{"path": "status = 'final'"}],
     "select": [{"column": [{"name": "id", "path": "id"},
                            {"name": "patient", "path": "subject.getReferenceKey(Patient)"},
                            {"name": "code", "path": "code.coding.code.first()"},
                            {"name": "value", "path": "valueQuantity.value", "type": "decimal"}]},
                {"forEach": "component", "column": [...]}]}

Supported FHIRPath subset: dotted navigation over arrays, ``a | b`` (first non-empty),
``first()``, ``last()``, ``count()``, ``exists()``, ``join('sep')``,
``getReferenceKey([Type])``, ``ofType(T)`` for choice elements, ``where(field = 'v')``
and a top-level ``path = 'literal'`` / ``path != 'literal'`` comparison in ``where``.
Rows are materialized into ``<prefix><view name>`` collections and queried with
filters, group-by and aggregates through ``view_query``.
"""
from __future__ import annotations

import re
from datetime import UTC, datetime
from typing import Any, Dict, Iterable, List, Optional

from kehrnel.engine.core.errors import KehrnelError

_FUNC = re.compile(r"^(\w+)\((.*)\)$")
_NAME = re.compile(r"^[a-z][a-z0-9_]{0,62}$")


def _split(expr: str, sep: str) -> List[str]:
    """Split on ``sep`` outside parentheses and quotes."""
    parts, depth, quote, cur, i = [], 0, None, "", 0
    while i < len(expr):
        ch = expr[i]
        if quote:
            cur += ch
            if ch == quote:
                quote = None
        elif ch in "'\"":
            quote = ch
            cur += ch
        elif ch == "(":
            depth += 1
            cur += ch
        elif ch == ")":
            depth -= 1
            cur += ch
        elif depth == 0 and expr.startswith(sep, i):
            parts.append(cur)
            cur = ""
            i += len(sep)
            continue
        else:
            cur += ch
        i += 1
    parts.append(cur)
    return [p.strip() for p in parts]


def _children(items: List[Any], name: str) -> List[Any]:
    out: List[Any] = []
    for item in items:
        if isinstance(item, dict) and name in item:
            value = item[name]
            out.extend(value if isinstance(value, list) else [value])
    return out


def _literal(text: str) -> Any:
    text = text.strip()
    if len(text) >= 2 and text[0] == text[-1] and text[0] in "'\"":
        return text[1:-1]
    if text in ("true", "false"):
        return text == "true"
    try:
        return float(text) if "." in text else int(text)
    except ValueError:
        return text


def evaluate(expr: str, node: Any) -> List[Any]:
    """Evaluate a FHIRPath subset expression against a resource (or element)."""
    expr = (expr or "").strip()
    if not expr:
        return [node]
    alternatives = _split(expr, "|")
    if len(alternatives) > 1:
        for alt in alternatives:
            found = evaluate(alt, node)
            if found:
                return found
        return []
    items: List[Any] = [node]
    for step in _split(expr, "."):
        if not step:
            continue
        match = _FUNC.match(step)
        if match:
            fn, arg = match.group(1), match.group(2).strip()
            if fn == "first":
                items = items[:1]
            elif fn == "last":
                items = items[-1:]
            elif fn == "count":
                items = [len(items)]
            elif fn == "exists":
                items = [bool(items)]
            elif fn == "join":
                items = [_literal(arg or "''").join(str(i) for i in items)] if items else []
            elif fn == "getReferenceKey":
                wanted = arg.strip("'\" ")
                keys = []
                for item in items:
                    ref = item.get("reference") if isinstance(item, dict) else item
                    if isinstance(ref, str) and "/" in ref:
                        rtype, rid = ref.split("/")[-2:]
                        if not wanted or rtype == wanted:
                            keys.append(rid)
                items = keys
            elif fn == "ofType":
                # choice elements: value.ofType(Quantity) -> valueQuantity
                items = items  # handled by the caller writing valueQuantity directly
            elif fn == "where":
                left, _, right = arg.partition("=")
                field, value = left.strip(), _literal(right)
                items = [i for i in items if value in evaluate(field, i)]
            else:
                raise KehrnelError(code="VIEW_INVALID", status=400, message=f"Unsupported FHIRPath function {fn}()")
        else:
            items = _children(items, step)
    return items


def _condition(expr: str, resource: Dict[str, Any]) -> bool:
    for op in ("!=", "="):
        if op in expr and not expr.strip().startswith("where("):
            left, _, right = expr.partition(op)
            values = evaluate(left.strip(), resource)
            literal = _literal(right)
            return (literal in values) if op == "=" else (literal not in values)
    found = evaluate(expr, resource)
    return bool(found) and found != [False]


def _cast(value: Any, kind: Optional[str]) -> Any:
    if value is None or kind is None:
        return value
    try:
        if kind in ("decimal", "number"):
            return float(value)
        if kind in ("integer", "int"):
            return int(value)
        if kind == "boolean":
            return bool(value)
    except (TypeError, ValueError):
        return None
    return str(value) if kind in ("string", "code", "date", "dateTime") else value


def _columns(select: Dict[str, Any], node: Any) -> Dict[str, Any]:
    row: Dict[str, Any] = {}
    for column in select.get("column") or []:
        values = evaluate(column.get("path", ""), node)
        if column.get("collection"):
            row[column["name"]] = [_cast(v, column.get("type")) for v in values]
        else:
            row[column["name"]] = _cast(values[0], column.get("type")) if values else None
    return row


def rows_for(view: Dict[str, Any], resource: Dict[str, Any]) -> List[Dict[str, Any]]:
    """Rows produced by one resource (empty when filtered out)."""
    if resource.get("resourceType") != view.get("resource"):
        return []
    if not all(_condition(w.get("path", ""), resource) for w in view.get("where") or []):
        return []
    base: Dict[str, Any] = {}
    nested: List[Dict[str, Any]] = []
    for select in view.get("select") or []:
        if select.get("forEach") or select.get("forEachOrNull"):
            nested.append(select)
        else:
            base.update(_columns(select, resource))
    if not nested:
        return [base]
    rows: List[Dict[str, Any]] = []
    for select in nested:
        path = select.get("forEach") or select.get("forEachOrNull")
        elements = evaluate(path, resource)
        if not elements and select.get("forEachOrNull"):
            rows.append({**base, **{c["name"]: None for c in select.get("column") or []}})
        for element in elements:
            rows.append({**base, **_columns(select, element)})
    return rows


def validate_view(view: Dict[str, Any]) -> Dict[str, Any]:
    if not isinstance(view, dict):
        raise KehrnelError(code="VIEW_INVALID", status=400, message="A view definition must be an object")
    name = str(view.get("name") or "")
    if not _NAME.match(name):
        raise KehrnelError(code="VIEW_INVALID", status=400, message="View name must be lowercase letters, digits and _ (start with a letter)")
    if not str(view.get("resource") or "")[:1].isupper():
        raise KehrnelError(code="VIEW_INVALID", status=400, message="View resource must be a FHIR resource type")
    columns = [c for s in view.get("select") or [] for c in s.get("column") or []]
    if not columns:
        raise KehrnelError(code="VIEW_INVALID", status=400, message="A view needs at least one column")
    names = [c.get("name") for c in columns]
    if len(set(names)) != len(names) or not all(isinstance(n, str) and _NAME.match(n) for n in names):
        raise KehrnelError(code="VIEW_INVALID", status=400, message="Column names must be unique lowercase identifiers")
    for column in columns:
        evaluate(column.get("path", ""), {})  # syntax check (unsupported functions raise)
    return view


_OPS = {"eq": "$eq", "ne": "$ne", "gt": "$gt", "ge": "$gte", "lt": "$lt", "le": "$lte", "in": "$in"}
_AGG = {"count", "sum", "avg", "min", "max"}


def build_pipeline(view: Dict[str, Any], query: Dict[str, Any]) -> List[Dict[str, Any]]:
    """Aggregation pipeline for a view query: filters → group/aggregates → sort → limit."""
    columns = {c["name"] for s in view.get("select") or [] for c in s.get("column") or []}
    match: Dict[str, Any] = {}
    for column, condition in (query.get("filters") or {}).items():
        if column not in columns:
            raise KehrnelError(code="VIEW_QUERY_INVALID", status=400, message=f"Unknown column {column!r}")
        if isinstance(condition, dict):
            match[column] = {}
            for op, value in condition.items():
                if op not in _OPS:
                    raise KehrnelError(code="VIEW_QUERY_INVALID", status=400, message=f"Unknown filter operator {op!r}")
                match[column][_OPS[op]] = value
        else:
            match[column] = condition
    pipeline: List[Dict[str, Any]] = [{"$match": match}] if match else []
    group_by = [g for g in query.get("group_by") or []]
    aggregates = query.get("aggregates") or ([{"op": "count", "as": "count"}] if group_by else [])
    for column in group_by:
        if column not in columns:
            raise KehrnelError(code="VIEW_QUERY_INVALID", status=400, message=f"Unknown group-by column {column!r}")
    if group_by or aggregates:
        group: Dict[str, Any] = {"_id": {c: f"${c}" for c in group_by} if group_by else None}
        for agg in aggregates:
            op, alias = agg.get("op"), agg.get("as") or f"{agg.get('op')}_{agg.get('column', 'rows')}"
            if op not in _AGG:
                raise KehrnelError(code="VIEW_QUERY_INVALID", status=400, message=f"Unknown aggregate {op!r}")
            if op != "count" and agg.get("column") not in columns:
                raise KehrnelError(code="VIEW_QUERY_INVALID", status=400, message=f"Aggregate {op} needs a view column")
            group[alias] = {"$sum": 1} if op == "count" else {f"${op}": f"${agg['column']}"}
        pipeline.append({"$group": group})
        project: Dict[str, Any] = {"_id": 0, **{c: f"$_id.{c}" for c in group_by}, **{a.get("as") or f"{a.get('op')}_{a.get('column', 'rows')}": 1 for a in aggregates}}
        pipeline.append({"$project": project})
    else:
        pipeline.append({"$project": {"_id": 0, "_view": 0}})
    sort = query.get("sort") or {}
    if sort:
        pipeline.append({"$sort": {k: (-1 if str(v).lower() in ("-1", "desc") else 1) for k, v in sort.items()}})
    limit = max(1, min(int(query.get("limit") or 100), 10000))
    pipeline.append({"$limit": limit})
    return pipeline


def now_iso() -> str:
    return datetime.now(UTC).isoformat()


def as_list(value: Any) -> Iterable[Any]:
    return value if isinstance(value, list) else [value]
