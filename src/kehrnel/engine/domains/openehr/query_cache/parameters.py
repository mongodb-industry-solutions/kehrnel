"""Typed, compiler-tracked parameter slots. Never interpolate query text."""

from __future__ import annotations

import math
import re
from dataclasses import dataclass
from datetime import date, datetime, timezone

from bson import Binary, ObjectId
from dateutil.parser import isoparse

UTC = timezone.utc


class PreparedQueryError(ValueError):
    def __init__(self, message: str, code="PREPARED_QUERY_INVALID", status=400):
        super().__init__(message)
        self.code, self.status = code, status


TYPES = {"string", "identifier", "integer", "number", "date", "datetime"}


@dataclass(frozen=True)
class ParameterSlot:
    name: str
    kind: str
    conversion: str = "input"


class _Marker:
    """Native scalar subclass carrying provenance through the compiler."""

    slot: ParameterSlot

    def __deepcopy__(self, memo):
        return self

    def __eq__(self, other):
        # Placeholder values must never be constant-folded with an AQL literal
        # or another parameter that happens to share a sample representation.
        return isinstance(other, _Marker) and self.slot == other.slot

    def __ne__(self, other):
        return not self.__eq__(other)

    def __hash__(self):
        return hash(self.slot)


class _String(_Marker, str):
    def __str__(self):
        raise PreparedQueryError(
            "This query transforms a parameter into text; use ordinary execution",
            "PREPARED_QUERY_UNSUPPORTED",
        )

    def __format__(self, spec):
        return self.__str__()


class _Integer(_Marker, int):
    pass


class _Number(_Marker, float):
    pass


class _DateTime(_Marker, datetime):
    pass


class _ObjectId(_Marker, ObjectId):
    pass


class _Binary(_Marker, Binary):
    pass


def marked(value, slot):
    if isinstance(value, str):
        result = _String(value)
    elif isinstance(value, bool):
        raise PreparedQueryError("Boolean parameters use ordinary cached queries")
    elif isinstance(value, int):
        result = _Integer(value)
    elif isinstance(value, float):
        result = _Number(value)
    elif isinstance(value, datetime):
        result = _DateTime.fromtimestamp(value.timestamp(), value.tzinfo or UTC)
    elif isinstance(value, ObjectId):
        result = _ObjectId(value.binary)
    elif isinstance(value, Binary):
        result = _Binary(bytes(value), subtype=value.subtype)
    else:
        raise PreparedQueryError("Unsupported prepared parameter representation")
    result.slot = slot
    return result


def sample_input(name, kind):
    samples = {
        "string": "__kehrnel_prepared_scalar__",
        "identifier": "7edcba9876543210fedcba98",
        "integer": 83456789,
        "number": 834567.125,
        "date": "2041-03-17",
        "datetime": "2041-03-17T13:14:15Z",
    }
    return marked(samples[kind], ParameterSlot(name, kind))


def format_marker(value, encoding=None):
    from kehrnel.engine.strategies.openehr.rps_dual.query.transformers.value_formatter import (
        ValueFormatter,
    )

    slot = value.slot
    if encoding is not None:
        policy = str(encoding or "string").lower()
        sample = (
            "8d521378-2616-4f3a-999e-f5f785693bae"
            if policy in {"uuid", "uuidbin", "uuid_bin"}
            else "7edcba9876543210fedcba98"
        )
        return marked(
            ValueFormatter.format_id_value(sample, policy),
            ParameterSlot(
                slot.name,
                slot.kind,
                (slot.conversion + "|" if slot.conversion != "input" else "")
                + "id:"
                + policy,
            ),
        )
    if isinstance(value, str):
        native = str.__str__(value)
    elif isinstance(value, int):
        native = int(value)
    elif isinstance(value, float):
        native = float(value)
    elif isinstance(value, datetime):
        native = datetime.fromtimestamp(value.timestamp(), value.tzinfo)
    elif isinstance(value, ObjectId):
        native = ObjectId(value.binary)
    elif isinstance(value, Binary):
        native = Binary(bytes(value), subtype=value.subtype)
    else:
        raise PreparedQueryError("Unsupported prepared parameter conversion")
    conversion = (slot.conversion + "|" if slot.conversion != "input" else "") + "value"
    return marked(
        ValueFormatter.format_value(native),
        ParameterSlot(slot.name, slot.kind, conversion),
    )


def validate_parameters(types, parameters):
    if not isinstance(parameters, dict) or set(parameters) != set(types):
        raise PreparedQueryError("Parameters must exactly match the declared names")
    result = {}
    for name, kind in types.items():
        value = parameters[name]
        if kind in {"string", "identifier"}:
            if (
                not isinstance(value, str)
                or len(value) > 65536
                or (kind == "identifier" and not value)
            ):
                raise PreparedQueryError(f"Parameter {name} must be a bounded {kind}")
            if kind == "string":
                from kehrnel.engine.strategies.openehr.rps_dual.query.transformers.value_formatter import (
                    ValueFormatter,
                )

                if not isinstance(ValueFormatter.format_value(value), str):
                    raise PreparedQueryError(
                        f"Parameter {name} requires a numeric/date type rather than string"
                    )
        elif kind == "integer":
            if type(value) is not int or not -(2**63) <= value < 2**63:
                raise PreparedQueryError(f"Parameter {name} must be a BSON int64")
        elif kind == "number":
            try:
                finite = (
                    type(value) in (int, float)
                    and math.isfinite(value)
                    and (type(value) is not int or -(2**63) <= value < 2**63)
                )
            except OverflowError:
                finite = False
            if not finite:
                raise PreparedQueryError(f"Parameter {name} must be a finite number")
        elif kind in {"date", "datetime"}:
            try:
                if not isinstance(value, str):
                    raise TypeError()
                if kind == "date":
                    if not re.fullmatch(r"\d{4}-\d{2}-\d{2}", value):
                        raise ValueError()
                    date.fromisoformat(value)
                else:
                    if not re.fullmatch(
                        r"\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(?:\.\d+)?(?:Z|[+-]\d{2}:\d{2})",
                        value,
                    ):
                        raise ValueError()
                    parsed = isoparse(value)
                    if "T" not in value or parsed.tzinfo is None:
                        raise ValueError()
            except (ValueError, TypeError, OverflowError):
                raise PreparedQueryError(
                    f"Parameter {name} must be an ISO {kind} (datetime includes timezone)"
                ) from None
        result[name] = value
    return result


def parameter_names(ast):
    names = set()

    def visit(node):
        if isinstance(node, dict):
            if node.get("type") == "parameter":
                names.add(node["name"])
                return
            for key, value in node.items():
                if key == "value" and isinstance(value, str) and value.startswith("$") and not node.get("valueIsLiteral") and node.get("type") != "literal":
                    names.add(value[1:])
                else:
                    visit(value)
        elif isinstance(node, list):
            for value in node:
                visit(value)

    visit(ast)
    return names


def validate_preparable(ast, types):
    if not isinstance(types, dict) or len(types) > 32:
        raise PreparedQueryError("parameterTypes must declare at most 32 parameters")
    if any(
        not isinstance(k, str)
        or not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", k)
        or not isinstance(v, str)
        or v not in TYPES
        for k, v in types.items()
    ):
        raise PreparedQueryError("Unsupported parameter name or type")
    if parameter_names(ast) != set(types):
        raise PreparedQueryError("parameterTypes must exactly match the AQL parameters")

    def walk(node, path=()):
        if isinstance(node, dict):
            if node.get("type") == "parameter":
                if not path or path[0] not in {"select", "where"} or types[node["name"]] == "identifier":
                    raise PreparedQueryError(
                        "Prepared expression parameters support scalar SELECT/WHERE operands; pagination and dynamic selectors must remain fixed",
                        "PREPARED_QUERY_UNSUPPORTED",
                    )
                return
            for key, value in node.items():
                if key == "value" and isinstance(value, str) and value.startswith("$") and not node.get("valueIsLiteral") and node.get("type") != "literal":
                    field = node.get("path", "")
                    contains_scalar = bool(path and path[0] == "contains" and field in {
                        "name/value", "name/defining_code/code_string", "name/defining_code/terminology_id/value",
                        "language/code_string", "encoding/code_string",
                    } and types[value[1:]] == "string")
                    if (
                        not path
                        or (path[0] != "where" and not contains_scalar)
                        or node.get("operator")
                        not in {"=", "!=", "<>", ">", ">=", "<", "<="}
                        or not isinstance(field, str)
                        or (not contains_scalar and any(
                            x in field
                            for x in ("archetype_node_id", "template_id", "/name/")
                        ))
                    ):
                        raise PreparedQueryError(
                            "Prepared parameters support scalar WHERE and supported CONTAINS metadata comparisons; keep paths, templates, LIKE/MATCHES, limits and selectors fixed",
                            "PREPARED_QUERY_UNSUPPORTED",
                        )
                    if (
                        field.endswith(("/ehr_id/value", "/uid/value"))
                        or field == "ehr_id"
                    ) and types[value[1:]] != "identifier":
                        raise PreparedQueryError(
                            "Identifier comparisons require the identifier parameter type"
                        )
                    if types[value[1:]] == "identifier" and not (
                        field.endswith(("/ehr_id/value", "/uid/value"))
                        or field == "ehr_id"
                    ):
                        raise PreparedQueryError(
                            "identifier parameters must compare EHR or composition identifiers"
                        )
                else:
                    walk(value, path + (key,))
        elif isinstance(node, list):
            for i, value in enumerate(node):
                walk(value, path + (i,))

    walk(ast)


def to_slots(value, found=None):
    found = found if found is not None else set()
    if isinstance(value, _Marker):
        found.add(value.slot.name)
        return value.slot
    if isinstance(value, dict):
        return {key: to_slots(item, found) for key, item in value.items()}
    if isinstance(value, list):
        return [to_slots(item, found) for item in value]
    return value


def bind_slots(value, parameters, *, expression=False):
    if isinstance(value, ParameterSlot):
        from kehrnel.engine.strategies.openehr.rps_dual.query.transformers.value_formatter import (
            ValueFormatter,
        )

        result = parameters[value.name]
        try:
            for conversion in value.conversion.split("|"):
                if conversion.startswith("id:"):
                    result = ValueFormatter.format_id_value(result, conversion[3:])
                elif conversion == "value":
                    result = ValueFormatter.format_value(result)
        except (ValueError, TypeError, OverflowError) as exc:
            raise PreparedQueryError(
                f"Invalid identifier for parameter {value.name}"
            ) from exc
        # An aggregation expression must never interpret '$field' supplied as data.
        return {"$literal": result} if expression else result
    if isinstance(value, dict):
        return {
            key: bind_slots(
                item,
                parameters,
                expression=False
                if key == "$literal"
                else expression or key in {"$expr", "$project", "$addFields", "$set"},
            )
            for key, item in value.items()
        }
    if isinstance(value, list):
        return [bind_slots(item, parameters, expression=expression) for item in value]
    return value
