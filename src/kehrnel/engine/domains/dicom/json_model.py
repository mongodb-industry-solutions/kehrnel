"""Readers for the DICOM JSON Model (PS3.18 Annex F), independent of storage.

Attributes are keyed by 8-hex-digit tags and carry ``vr`` plus ``Value``,
``InlineBinary`` or ``BulkDataURI``. Sequences (VR ``SQ``) hold a list of item
objects with the same shape. Nothing here knows about MongoDB or strategies.
"""
from __future__ import annotations

import itertools
import math
import re
from typing import Any, Iterator

NUMERIC_VRS = frozenset({"DS", "IS", "US", "SS", "UL", "SL", "UV", "SV", "FL", "FD"})
INTEGER_VRS = frozenset({"IS", "US", "SS", "UL", "SL", "SV", "UV"})
TAG_RE = re.compile(r"[0-9A-F]{8}")
UID_RE = re.compile(r"[0-9]+(?:\.[0-9]+)+")
UID_MAX_LENGTH = 64


class DicomJsonError(ValueError):
    """A value does not follow the DICOM JSON Model."""


def is_uid(value: Any) -> bool:
    """PS3.5 §9.1: dot-separated numeric components, at most 64 characters."""
    return isinstance(value, str) and len(value) <= UID_MAX_LENGTH and bool(UID_RE.fullmatch(value))


def element(dataset: dict, tag: str) -> dict:
    node = dataset.get(tag, {})
    if not isinstance(node, dict):
        raise DicomJsonError(f"Attribute {tag} must be an object with a VR and values.")
    return node


def values(dataset: dict, tag: str) -> list:
    """The attribute's values. A bare scalar ``Value`` is accepted as one value."""
    result = element(dataset, tag).get("Value", [])
    return result if isinstance(result, list) else [result]


def first(dataset: dict, tag: str, default: Any = None) -> Any:
    found = values(dataset, tag)
    return found[0] if found else default


def items(dataset: dict, tag: str) -> list[dict]:
    """Sequence items of an SQ attribute."""
    return [item for item in values(dataset, tag) if isinstance(item, dict)]


def walk(dataset: dict, path: str = "") -> Iterator[tuple[str, str, dict]]:
    """Yield ``(path, tag, element)`` for every attribute, descending into sequences.

    Paths look like ``/00540016[0]/00181074``.
    """
    for tag, node in dataset.items():
        if not isinstance(node, dict):
            continue
        current = f"{path}/{tag}"
        yield current, tag, node
        if node.get("vr") == "SQ":
            for index, item in enumerate(items(dataset, tag)):
                yield from walk(item, f"{current}[{index}]")


def read_path(node: Any, path: list[str]) -> list[tuple[Any, str | None]]:
    """Values found by following ``path`` through sequences.

    Each step is a tag, or ``*`` for every item of the current sequence. The
    result is ``(value, vr)`` pairs. Sequences and bulk data are not values.
    """
    if not path:
        if not isinstance(node, dict) or "vr" not in node:
            return []
        if node["vr"] == "SQ" or "InlineBinary" in node or "BulkDataURI" in node:
            return []
        found = node.get("Value", [])
        found = found if isinstance(found, list) else [found]
        return [(value, node.get("vr")) for value in found]
    if isinstance(node, dict) and node.get("vr") == "SQ":
        node = node.get("Value", [])
    step, *rest = path
    if step == "*":
        if not isinstance(node, list):
            return []
        return list(itertools.chain.from_iterable(read_path(child, rest) for child in node))
    return read_path(node.get(step), rest) if isinstance(node, dict) else []


def number(value: Any, vr: str) -> float | int:
    """Convert one value of a numeric VR. Raises for non-finite or wrong integer values."""
    if vr not in NUMERIC_VRS:
        raise DicomJsonError(f"VR {vr} is not numeric.")
    if isinstance(value, bool) or not isinstance(value, (str, int, float)):
        raise DicomJsonError("A numeric VR requires a number or numeric string.")
    result = float(value)
    if not math.isfinite(result):
        raise DicomJsonError("Non-finite number.")
    if vr in INTEGER_VRS:
        if not result.is_integer():
            raise DicomJsonError("Integer VR with fractional value.")
        return int(result)
    return result


def typed(node: dict | None, vr: str, value_type: str) -> Any:
    """Typed value(s) of one attribute, checked against the expected VR.

    Returns one value, a list for multi-valued attributes, or ``None`` when empty.
    """
    if not node or not node.get("Value"):
        return None
    if node.get("vr") != vr:
        raise DicomJsonError("VR mismatch")
    result = []
    for value in node["Value"]:
        if value is None or value == "":
            continue
        if isinstance(value, (dict, list, bool)):
            raise DicomJsonError("Scalar or vector value required")
        result.append(number(value, vr) if value_type == "number" else str(value))
    return result[0] if len(result) == 1 else result or None


def code(dataset: dict, tag: str) -> dict:
    """First item of a Code Sequence (PS3.3 Table 8.8-1) as system/code/meaning/version."""
    item = next(iter(items(dataset, tag)), {})
    fields = {
        "system": first(item, "00080102"),
        "code": first(item, "00080100", first(item, "00080119", first(item, "00080120"))),
        "meaning": first(item, "00080104"),
        "version": first(item, "00080103"),
    }
    return {key: value for key, value in fields.items() if value not in (None, "")}
