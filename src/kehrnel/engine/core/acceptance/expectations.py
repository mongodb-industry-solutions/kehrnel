"""Judging one scenario: the expectation against the strategy's answer.

This module receives the expectation (fixture rows, a reference evaluator's
rows, a lifecycle fragment or an expected rejection) and the answer. It never
asks the strategy what the right answer is.
"""
from __future__ import annotations

import json
from typing import Any, Dict, List, Optional, Tuple

from .corpus import CorpusInventory, evaluate_reference
from .drivers.base import DriverAnswer
from .models import Expectation, Outcome, Scenario

UNSUPPORTED_CODES = {"AQL_FEATURE_UNSUPPORTED", "NOT_IMPLEMENTED", "UNSUPPORTED", "OP_NOT_SUPPORTED", "FEATURE_UNSUPPORTED"}
UNSUPPORTED_STATUSES = {501}

Judgement = Tuple[Outcome, Optional[str], Optional[Dict[str, Any]]]


def _norm(value: Any) -> Any:
    if value is None or isinstance(value, bool):
        return value
    if isinstance(value, (int, float)):
        return float(value)
    if isinstance(value, str):
        return value
    return json.dumps(value, sort_keys=True, default=str)


def _row_key(row: List[Any]) -> str:
    return json.dumps([_norm(cell) for cell in row], default=str)


def _preview(rows: List[Any], limit: int = 3) -> str:
    text = json.dumps(rows[:limit], default=str, ensure_ascii=False)
    return text if len(text) <= 240 else text[:237] + "…"


def compare_rows(expected: List[List[Any]], actual: Any, *, ordered: bool = False, order_column: Optional[int] = None, descending: bool = True) -> Optional[str]:
    """``None`` when the rows match, else a message saying how they differ."""
    if not isinstance(actual, list):
        return "The answer has no rows."
    if len(expected) != len(actual):
        return f"Expected {len(expected)} rows, got {len(actual)}."
    if sorted(_row_key(r) for r in expected) != sorted(_row_key(list(r) if isinstance(r, list) else [r]) for r in actual):
        return f"Rows differ. Expected {_preview(expected)}, got {_preview(actual)}."
    if ordered and order_column is not None and len(actual) > 1:
        values = [str(row[order_column]) if isinstance(row, list) and len(row) > order_column and row[order_column] is not None else None for row in actual]
        present = [v for v in values if v is not None]
        expected_order = sorted(present, reverse=descending)
        if present != expected_order:
            return f"Rows are right but not in {'descending' if descending else 'ascending'} order."
    return None


def column_names(body: Any) -> Optional[List[str]]:
    if not isinstance(body, dict) or not isinstance(body.get("columns"), list):
        return None
    names = []
    for column in body["columns"]:
        if isinstance(column, dict):
            names.append(str(column.get("name") or column.get("path") or ""))
        else:
            names.append(str(column))
    return names


def fragment_mismatch(actual: Any, fragment: Any, path: str = "$") -> Optional[str]:
    """First path where ``fragment`` is not contained in ``actual``."""
    if isinstance(fragment, dict):
        if not isinstance(actual, dict):
            return f"{path} is not an object"
        for key, wanted in fragment.items():
            if key not in actual:
                return f"{path}.{key} is missing"
            problem = fragment_mismatch(actual[key], wanted, f"{path}.{key}")
            if problem:
                return problem
        return None
    if isinstance(fragment, list):
        if not isinstance(actual, list):
            return f"{path} is not a list"
        for index, wanted in enumerate(fragment):
            if not any(fragment_mismatch(item, wanted, f"{path}[{index}]") is None for item in actual):
                return f"{path}[{index}] has no matching item"
        return None
    if _norm(actual) != _norm(fragment):
        return f"{path} is {json.dumps(actual, default=str)[:80]}, expected {json.dumps(fragment, default=str)[:80]}"
    return None


def default_status(scenario: Scenario) -> int:
    expected = scenario.expected
    if expected.status is not None:
        return int(expected.status)
    method = str(scenario.request.get("method") or "GET").upper()
    if method == "POST" and scenario.driver == "openehr_rest" and not str(scenario.request.get("path", "")).startswith("/query"):
        return 201
    if method == "DELETE":
        return 204
    return 200


def judge(scenario: Scenario, answer: DriverAnswer, inventory: Optional[CorpusInventory], expected: Optional[Expectation] = None) -> Judgement:
    """Outcome, message and an artifact worth keeping when the outcome is not ``passed``."""
    expected = expected or scenario.expected
    if answer.error:
        return Outcome.blocked, f"The call did not reach the strategy: {answer.error}", None
    code = answer.error_code()
    if answer.status in UNSUPPORTED_STATUSES or (code in UNSUPPORTED_CODES and expected.source != "rejection"):
        return Outcome.unsupported, answer.error_message() or "The strategy reports this feature as unsupported.", {"status": answer.status, "actual": answer.body}

    wanted_status = default_status(scenario)
    artifact = {"status": answer.status, "actual": answer.body}
    if answer.status != wanted_status:
        detail = answer.error_message()
        message = f"Expected HTTP {wanted_status}, got {answer.status}." + (f" {detail}" if detail else "")
        return Outcome.failed, message, artifact

    source = expected.source
    if source == "rejection":
        if expected.error_code and code != expected.error_code:
            return Outcome.partial, f"Rejected as expected, but with code {code or 'none'} instead of {expected.error_code}.", artifact
        return Outcome.passed, None, None

    if source == "lifecycle":
        if expected.value:
            problem = fragment_mismatch(answer.body, expected.value)
            if problem:
                return Outcome.partial, f"Accepted, but the representation differs: {problem}.", {**artifact, "expected": expected.value}
        return Outcome.passed, None, None

    if source == "rule":
        rule = str(expected.ref or "accepted")
        if rule == "accepted":
            return Outcome.passed, None, None
        if rule == "columns":
            names = column_names(answer.body)
            if names != list(expected.columns or []):
                return Outcome.failed, f"Columns {names} differ from the declared {list(expected.columns or [])}.", {**artifact, "expected": {"columns": expected.columns}}
            return Outcome.passed, None, None
        if rule == "rows_present":
            if not answer.row_count():
                return Outcome.failed, "Expected at least one row, got none.", artifact
            return Outcome.passed, None, None
        if rule == "row_count":
            count = answer.row_count()
            if count != expected.row_count:
                return Outcome.failed, f"Expected {expected.row_count} rows, got {count}.", artifact
            return Outcome.passed, None, None
        return Outcome.blocked, f"Unknown rule {rule!r} in the suite.", None

    # fixture or evaluator: rows
    if source == "evaluator":
        if inventory is None:
            return Outcome.blocked, "No corpus inventory to evaluate against.", None
        try:
            reference = evaluate_reference(inventory, str(expected.ref), expected.value)
        except KeyError as exc:
            return Outcome.blocked, str(exc), None
        rows = reference["rows"]
        ordered = bool(reference.get("ordered"))
        order_column = reference.get("order_column")
        descending = bool(reference.get("descending", True))
    else:
        rows = list(expected.rows or [])
        ordered = bool(expected.ordered)
        order_column = None
        descending = True
        if expected.row_count is not None and not rows:
            count = answer.row_count()
            if count != expected.row_count:
                return Outcome.failed, f"Expected {expected.row_count} rows, got {count}.", artifact
            return Outcome.passed, None, None

    body_rows = answer.body.get("rows") if isinstance(answer.body, dict) else None
    problem = compare_rows(rows, body_rows, ordered=ordered, order_column=order_column, descending=descending)
    if problem:
        return Outcome.failed, problem, {**artifact, "expected": {"rows": rows}}
    if expected.columns:
        names = column_names(answer.body)
        if names != list(expected.columns):
            return Outcome.partial, f"Rows match, but columns {names} differ from the declared {list(expected.columns)}.", {**artifact, "expected": {"columns": expected.columns}}
    return Outcome.passed, None, None
