"""Shared composition value invariants from openEHR RM 1.0.4.

JSON schemas check shape; these rules check relationships between attributes.
No caller input is changed and diagnostics never include submitted values.
"""

from datetime import date, time
from decimal import Decimal
import math
import re
from urllib.parse import urlsplit

from dateutil.parser import isoparse

ORDERED = {
    "DV_COUNT",
    "DV_QUANTITY",
    "DV_PROPORTION",
    "DV_ORDINAL",
    "DV_SCALE",
    "DV_DATE",
    "DV_DATE_TIME",
    "DV_TIME",
    "DV_DURATION",
}
AMOUNT = {"DV_COUNT", "DV_QUANTITY", "DV_PROPORTION", "DV_DURATION"}
QUANTIFIED = AMOUNT | {"DV_DATE", "DV_DATE_TIME", "DV_TIME"}


def _number(value):
    return (
        isinstance(value, int)
        and not isinstance(value, bool)
        or isinstance(value, float)
        and math.isfinite(value)
    )


def _comparison(value):
    kind = value.get("_type")
    if kind in {"DV_COUNT", "DV_QUANTITY"}:
        return Decimal(str(value["magnitude"]))
    if kind in {"DV_ORDINAL", "DV_SCALE"}:
        return Decimal(str(value["value"]))
    if kind == "DV_PROPORTION":
        return Decimal(str(value["numerator"])) / Decimal(str(value["denominator"]))
    if kind in {"DV_DATE", "DV_DATE_TIME"}:
        return isoparse(value["value"])
    if kind == "DV_TIME":
        return time.fromisoformat(value["value"])
    if kind == "DV_DURATION":
        # RM magnitude uses nominal days for calendar components.
        match = re.fullmatch(
            r"(-)?P(?:(\d+(?:[.,]\d+)?)Y)?(?:(\d+(?:[.,]\d+)?)M)?(?:(\d+(?:[.,]\d+)?)W)?(?:(\d+(?:[.,]\d+)?)D)?(?:T(?:(\d+(?:[.,]\d+)?)H)?(?:(\d+(?:[.,]\d+)?)M)?(?:(\d+(?:[.,]\d+)?)S)?)?",
            value["value"],
        )
        if match:
            values = [
                Decimal(v.replace(",", ".")) if v else Decimal(0)
                for v in match.groups()[1:]
            ]
            factors = [
                Decimal("365.24") * 86400,
                Decimal("30.42") * 86400,
                604800,
                86400,
                3600,
                60,
                1,
            ]
            return sum(v * f for v, f in zip(values, factors)) * (-1 if match[1] else 1)
    raise ValueError("No ordered magnitude")


def _comparable(lower, upper):
    if not isinstance(lower, dict) or not isinstance(upper, dict):
        return False
    kind = lower.get("_type")
    if kind not in ORDERED or upper.get("_type") != kind:
        return False
    if kind == "DV_QUANTITY":
        return lower.get("units") == upper.get("units")
    if kind in {"DV_ORDINAL", "DV_SCALE"}:
        return lower.get("symbol", {}).get("defining_code", {}).get(
            "terminology_id"
        ) == upper.get("symbol", {}).get("defining_code", {}).get("terminology_id")
    return True


def invariant_issues(value, path="", *, inferred_type=None):
    """Yield stable paths and RM invariant names after structural validation."""

    def issue(field, rule):
        return {
            "path": (path + "/" + field).rstrip("/") or "/",
            "constraint": "invariant",
            "expected": None,
            "message": "openEHR RM invariant: " + rule,
        }

    if isinstance(value, list):
        for i, item in enumerate(value):
            yield from invariant_issues(
                item, f"{path}/{i}", inferred_type=inferred_type
            )
        return
    if not isinstance(value, dict):
        return
    kind = value.get("_type", inferred_type)
    if not isinstance(kind, (str, type(None))):
        yield issue("_type", "Type_name_valid")
        return
    if kind is None and "code_string" in value and "terminology_id" in value:
        kind = "CODE_PHRASE"
    if kind in {
        "DV_IDENTIFIER",
        "CODE_PHRASE",
        "DV_URI",
        "DV_EHR_URI",
        "DV_PARSABLE",
        "FEEDER_AUDIT_DETAILS",
    }:
        key = {
            "DV_IDENTIFIER": "id",
            "CODE_PHRASE": "code_string",
            "DV_PARSABLE": "formalism",
            "FEEDER_AUDIT_DETAILS": "system_id",
        }.get(kind, "value")
        if value.get(key) == "":
            yield issue(key, key + "_not_empty")
    from .simplified.terminology import OPENEHR_GROUPS

    groups = {
        "COMPOSITION": {"category": "composition category"},
        "EVENT_CONTEXT": {"setting": "setting"},
        "ISM_TRANSITION": {
            "current_state": "instruction states",
            "transition": "instruction transitions",
        },
        "PARTY_RELATED": {"relationship": "subject relationship"},
        "PARTICIPATION": {"mode": "participation mode"},
        "INTERVAL_EVENT": {"math_function": "event math function"},
        "ELEMENT": {"null_flavour": "null flavours"},
    }
    for field, group in groups.get(kind, {}).items():
        if field in value:
            item = value[field]
            code = item.get("defining_code", {}) if isinstance(item, dict) else {}
            term = code.get("terminology_id", {}) if isinstance(code, dict) else {}
            raw = code.get("code_string") if isinstance(code, dict) else None
            if (
                not isinstance(term, dict)
                or term.get("value") != "openehr"
                or not isinstance(raw, str)
                or raw not in OPENEHR_GROUPS[group]
            ):
                yield issue(field + "/defining_code", "Terminology_group_validity")
    if kind == "ARCHETYPED" and value.get("rm_version") == "":
        yield issue("rm_version", "Rm_version_valid")
    if kind == "DV_PERIODIC_TIME_SPECIFICATION":
        inner = value.get("value", {})
        if not isinstance(inner, dict) or inner.get("formalism") not in (
            "HL7:PIVL",
            "HL7:EIVL",
        ):
            yield issue("value/formalism", "Value_valid")
    if (
        kind == "DV_COUNT"
        and isinstance(value.get("magnitude"), int)
        and not -(2**63) <= value["magnitude"] < 2**63
    ):
        yield issue("magnitude", "Integer64_range")
    if kind == "TERM_MAPPING" and value.get("match") not in ("<", ">", "=", "?"):
        yield issue("match", "Match_valid")
    if kind == "DV_EHR_URI" and isinstance(value.get("value"), str):
        try:
            valid_scheme = urlsplit(value["value"]).scheme == "ehr"
        except ValueError:
            valid_scheme = False
        if not valid_scheme:
            yield issue("value", "Scheme_valid")
    if kind in {"DV_TEXT", "DV_CODED_TEXT"}:
        if value.get("formatting") == "":
            yield issue("formatting", "Formatting_valid")
        if value.get("mappings") == []:
            yield issue("mappings", "Mappings_valid")
    if kind in ORDERED:
        if value.get("other_reference_ranges") == []:
            yield issue("other_reference_ranges", "Other_reference_ranges_validity")
        status = value.get("normal_status")
        if isinstance(status, dict) and (
            status.get("code_string") not in ("HHH", "HH", "H", "N", "L", "LL", "LLL")
            or status.get("terminology_id", {}).get("value") != "openehr"
        ):
            yield issue("normal_status", "Normal_status_validity")
        interval = value.get("normal_range")
        if isinstance(interval, dict) and isinstance(status, dict):
            try:
                inside = True
                for bound in ("lower", "upper"):
                    if interval.get(bound + "_unbounded"):
                        continue
                    limit = interval[bound]
                    if not _comparable(value, limit):
                        raise ValueError("Incomparable")
                    actual, edge = _comparison(value), _comparison(limit)
                    if (actual < edge if bound == "lower" else actual > edge) or (
                        actual == edge and not interval.get(bound + "_included")
                    ):
                        inside = False
                if (status.get("code_string") == "N") != inside:
                    yield issue("normal_status", "Normal_range_and_status_consistency")
            except (KeyError, TypeError, ValueError, ArithmeticError):
                yield issue("normal_range", "Normal_range_strictly_comparable")
    if (
        kind in QUANTIFIED
        and "magnitude_status" in value
        and value["magnitude_status"] not in ("=", ">", ">=", "<", "<=", "~")
    ):
        yield issue("magnitude_status", "Magnitude_status_valid")
    if kind in AMOUNT and value.get("accuracy_is_percent") is True:
        accuracy = value.get("accuracy")
        if not _number(accuracy) or not 0 < accuracy <= 100:
            yield issue("accuracy", "Accuracy_validity")
    if kind == "DV_PROPORTION":
        numerator, denominator, subtype = (
            value.get("numerator"),
            value.get("denominator"),
            value.get("type"),
        )
        if subtype not in (0, 1, 2, 3, 4) or isinstance(subtype, bool):
            yield issue("type", "Type_validity")
        if denominator == 0:
            yield issue("denominator", "Valid_denominator")
        if (subtype == 1 and denominator != 1) or (subtype == 2 and denominator != 100):
            yield issue("denominator", "Unitary_or_percent_validity")
        if subtype in (3, 4) or value.get("precision") == 0:
            if any(not _number(n) or int(n) != n for n in (numerator, denominator)):
                yield issue("precision", "Is_integral_validity")
    if (
        kind in {"DV_PROPORTION", "DV_QUANTITY"}
        and "precision" in value
        and (not _number(value["precision"]) or value["precision"] < -1)
    ):
        yield issue("precision", "Precision_validity")
    if kind == "DV_INTERVAL":
        for bound in ("lower", "upper"):
            unbounded = value.get(bound + "_unbounded")
            if unbounded is True and (
                bound in value or value.get(bound + "_included") is True
            ):
                yield issue(bound, "Unbounded_limit_validity")
            elif unbounded is False and bound not in value:
                yield issue(bound, "Bounded_limit_exists")
        if "lower" in value and "upper" in value:
            try:
                if not _comparable(value["lower"], value["upper"]) or _comparison(
                    value["lower"]
                ) > _comparison(value["upper"]):
                    yield issue("upper", "Limits_consistent")
            except (KeyError, TypeError, ValueError, ArithmeticError):
                yield issue("upper", "Limits_consistent")
    if kind == "REFERENCE_RANGE":
        interval = value.get("range", {})
        if not isinstance(interval, dict):
            yield issue("range", "Range_valid")
            interval = {}
        for bound in ("lower", "upper"):
            item = interval.get(bound, {})
            if isinstance(item, dict) and (
                "normal_range" in item or "other_reference_ranges" in item
            ):
                yield issue("range/" + bound, "Range_is_simple")
    if kind == "DV_MULTIMEDIA":
        if not value.get("data") and not value.get("uri"):
            yield issue("data", "Not_empty")
        if _number(value.get("size")) and value["size"] < 0:
            yield issue("size", "Size_valid")
        if "integrity_check" in value and "integrity_check_algorithm" not in value:
            yield issue("integrity_check_algorithm", "Integrity_check_validity")
    if kind in {"PARTY_IDENTIFIED", "PARTY_RELATED"}:
        if not any(value.get(k) for k in ("name", "identifiers", "external_ref")):
            yield issue("name", "Basic_validity")
        if value.get("name") == "":
            yield issue("name", "Name_valid")
        if value.get("identifiers") == []:
            yield issue("identifiers", "Identifiers_valid")
    if "archetype_node_id" in value:
        if not value["archetype_node_id"]:
            yield issue("archetype_node_id", "Archetype_node_id_valid")
        if value.get("links") == []:
            yield issue("links", "Links_valid")
    if kind == "ELEMENT":
        if value.get("value") is not None and value.get("null_flavour") is not None:
            yield issue("null_flavour", "Null_flavour_indicates_absence")
        if value.get("value") is None and value.get("null_flavour") is None:
            yield issue("value", "Value_or_null_flavour_required")
    hints = {
        "normal_range": "DV_INTERVAL",
        "range": "DV_INTERVAL",
        "other_reference_ranges": "REFERENCE_RANGE",
        "originating_system_audit": "FEEDER_AUDIT_DETAILS",
        "feeder_system_audit": "FEEDER_AUDIT_DETAILS",
        "feeder_audit": "FEEDER_AUDIT",
        "mappings": "TERM_MAPPING",
        "archetype_details": "ARCHETYPED",
        "context": "EVENT_CONTEXT",
        "ism_transition": "ISM_TRANSITION",
        "instruction_details": "INSTRUCTION_DETAILS",
    }
    for key, item in value.items():
        escaped = key.replace("~", "~0").replace("/", "~1")
        yield from invariant_issues(
            item, path + "/" + escaped, inferred_type=hints.get(key)
        )
