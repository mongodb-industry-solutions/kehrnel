"""Lossless, checked conversion of simplified leaf values to RM JSON."""

from __future__ import annotations

from copy import deepcopy
from datetime import date, time
from decimal import Decimal
import math
import re
from dateutil.parser import isoparse

from .errors import SimplifiedFormatError
from .template import NS, PRIMITIVES, Node, text

from .terminology import OPENEHR_GROUPS, OPENEHR_TERMS


def _uuid_party_id(value, scheme):
    """Use UUID references to satisfy the published REST JSON format contract."""
    return scheme.upper() in {"", "UUID"} and bool(
        re.fullmatch(r"[0-9a-fA-F]{8}(?:-[0-9a-fA-F]{4}){3}-[0-9a-fA-F]{12}", value)
    )


def code_phrase(code, terminology):
    return {
        "_type": "CODE_PHRASE",
        "code_string": str(code),
        "terminology_id": {"_type": "TERMINOLOGY_ID", "value": terminology},
    }


def coded(code, label, terminology="openehr"):
    return {
        "_type": "DV_CODED_TEXT",
        "value": label,
        "defining_code": code_phrase(code, terminology),
    }


def dv(rm_type, value):
    return {"_type": rm_type, "value": value}


def properties(value, path):
    if not isinstance(value, dict):
        return {"": value}
    result = {}
    for key, item in value.items():
        normalized = key[1:] if key.startswith("|") else key
        if normalized in result:
            raise SimplifiedFormatError(
                path, "Value attribute is supplied in two forms: " + normalized
            )
        result[normalized] = item
    return result


def _check_keys(p, allowed, path):
    unknown = set(p) - set(allowed)
    if unknown:
        raise SimplifiedFormatError(
            path, f"Unknown value attributes: {', '.join(sorted(unknown))}"
        )


def _number(value, path, integral=False):
    try:
        finite = math.isfinite(value) if isinstance(value, (int, float)) else False
    except OverflowError:
        finite = False
    if isinstance(value, bool) or not isinstance(value, (int, float)) or not finite:
        raise SimplifiedFormatError(path, "Expected a finite number")
    if integral and int(value) != value:
        raise SimplifiedFormatError(path, "Expected an integer")
    return int(value) if integral else value


def _string(value, path):
    if not isinstance(value, str):
        raise SimplifiedFormatError(path, "Expected a string")
    return value


def code_constraints(spec):
    codes, terminology = [], ""
    if spec is not None:
        for child in spec.iter():
            if child.tag.endswith("}code_list") and child.text:
                codes.append(child.text.strip())
        terminology = text(spec, ".//o:terminology_id/o:value")
        if not terminology:
            terminology = text(spec, ".//o:terminology_id")
    return codes, terminology


def locatable_name(node):
    """Resolve a coded name from this OPT occurrence, without guessing a code."""
    choices = []
    for spec in node.constraints:
        for attr in spec.findall("o:attributes", NS):
            if text(attr, "o:rm_attribute_name") == "name":
                choices.extend(attr.findall("o:children", NS))
    coded_choices = [s for s in choices if text(s, "o:rm_type_name") == "DV_CODED_TEXT"]
    if not coded_choices:
        return dv("DV_TEXT", node.name)
    candidates = []
    for spec in coded_choices:
        codes, terminology = code_constraints(spec)
        labels = (
            node.terms
            if terminology == "local"
            else {code: {"text": label} for code, label in OPENEHR_TERMS.items()}
            if terminology == "openehr"
            else {}
        )
        matching = [c for c in codes if labels.get(c, {}).get("text") == node.name]
        selected = matching if matching else codes if len(set(codes)) == 1 else []
        for code in selected:
            if terminology:
                value = coded(code, node.name, terminology)
                if value not in candidates:
                    candidates.append(value)
    if len(candidates) == 1:
        return candidates[0]
    if any(text(s, "o:rm_type_name") == "DV_TEXT" for s in choices):
        return dv("DV_TEXT", node.name)
    raise SimplifiedFormatError(
        node.alias or node.attribute or "/",
        "The OPT does not determine an unambiguous coded name; use canonical representation",
        "OPENEHR_SIMPLIFIED_UNSUPPORTED",
    )


def _proportion_types(spec):
    """Allowed RM proportion kinds, or None when the OPT leaves type open."""
    if spec is None:
        return None
    for attr in spec.findall("o:attributes", NS):
        if text(attr, "o:rm_attribute_name") != "type":
            continue
        items = attr.findall("o:children/o:item", NS)
        if not items:
            return None
        allowed = set()
        for item in items:
            values = item.findall("o:list", NS)
            interval = item.find("o:range", NS)
            if values:
                allowed.update(int(v.text) for v in values)
            elif interval is not None:
                for kind in range(5):
                    try:
                        _interval_check(kind, interval, "type")
                    except SimplifiedFormatError:
                        continue
                    allowed.add(kind)
            else:
                return None
        return allowed & set(range(5))
    return None


def _ordinal_options(spec):
    result = {}
    if spec is not None:
        for option in spec.findall("o:list", NS):
            ordinal = text(option, "o:value")
            code = text(option, "o:symbol/o:defining_code/o:code_string")
            label = text(option, "o:symbol/o:value")
            terminology = text(
                option, "o:symbol/o:defining_code/o:terminology_id/o:value", "local"
            )
            if code and ordinal:
                result[code] = (int(ordinal), label, terminology)
    return result


def choice_alias(rm):
    base = rm.replace("DV_", "").lower()
    if "<" in base:
        a, b = base.rstrip(">").split("<", 1)
        base = a + "_of_" + b
    return base + "_value"


def _choice_value(node, value, path):
    specs = node.values or [None]
    types = [
        text(s, "o:rm_type_name") if s is not None else node.rm_type for s in specs
    ]
    if node.rm_type == "ELEMENT" and not node.values:
        raise SimplifiedFormatError(
            path, "The OPT does not declare a supported value constraint"
        )
    # Better adds an explicit type branch for polymorphic ELEMENT values.
    if isinstance(value, dict):
        branches = {choice_alias(t): t for t in types}
        selected = set(value) & branches.keys()
        if selected:
            if len(selected) != 1 or len(value) != 1:
                raise SimplifiedFormatError(
                    path, "Exactly one value type branch is allowed"
                )
            key = selected.pop()
            raw = value[key]
            if isinstance(raw, list):
                if len(raw) != 1:
                    raise SimplifiedFormatError(
                        path + "/" + key, "A value type branch must contain one value"
                    )
                raw = raw[0]
            specs = [s for s, t in zip(specs, types) if t == branches[key]]
            types = [branches[key]] * len(specs)
            value = raw
    return specs, types, value


def decode_leaf(node, value, path):
    specs, types, value = _choice_value(node, value, path)
    p = properties(value, path)
    if "raw" in p:
        if len(p) != 1 or not isinstance(p["raw"], dict):
            raise SimplifiedFormatError(
                path, "|raw must be the sole attribute and contain canonical JSON"
            )
        raw = deepcopy(p["raw"])
        allowed = {t.split("<")[0] for t in types}
        if "PARTY_PROXY" in allowed:
            allowed.update({"PARTY_SELF", "PARTY_IDENTIFIED", "PARTY_RELATED"})
        if "UID" in allowed:
            allowed.update({"HIER_OBJECT_ID", "OBJECT_VERSION_ID"})
        if "DV_TEXT" in allowed:
            allowed.add("DV_CODED_TEXT")
        actual_type = raw.get("_type")
        if (
            actual_type is None
            and len(allowed) == 1
            and allowed
            <= {
                "FEEDER_AUDIT",
                "FEEDER_AUDIT_DETAILS",
                "TERM_MAPPING",
                "REFERENCE_RANGE",
            }
        ):
            actual_type = next(iter(allowed))
        if not isinstance(actual_type, str) or actual_type not in allowed:
            raise SimplifiedFormatError(
                path, "Raw value type is not permitted by the OPT"
            )
        validate_raw_value(node, raw, path)
        return raw
    # Prefer coding when a code is present, and ordinary text when it is not.
    candidates = list(zip(types, specs))
    if "code" in p and "DV_TEXT" in types and "DV_CODED_TEXT" not in types:
        candidates.insert(
            0,
            ("DV_CODED_TEXT", next(s for t, s in zip(types, specs) if t == "DV_TEXT")),
        )
    candidates.sort(
        key=lambda ts: (
            0
            if ("code" in p)
            == (ts[0] in {"DV_CODED_TEXT", "CODE_PHRASE", "DV_ORDINAL"})
            else 1
        )
    )
    failures = []
    for rm, spec in candidates:
        try:
            return _decode(rm, p, spec, node, path)
        except SimplifiedFormatError as exc:
            failures.append(exc)
    raise (
        failures[0]
        if failures
        else SimplifiedFormatError(path, "Unsupported value type")
    )


# Blank form input is normalized before RM construction. This is a declared
# compatibility policy, not permission to store an empty numeric RM value.
EMPTY_FORM_TYPES = {
    "DV_TEXT",
    "DV_CODED_TEXT",
    "DV_BOOLEAN",
    "DV_COUNT",
    "DV_QUANTITY",
    "DV_PROPORTION",
    "DV_ORDINAL",
    "DV_IDENTIFIER",
    "DV_DATE",
    "DV_DATE_TIME",
    "DV_TIME",
    "DV_DURATION",
    "DV_URI",
    "DV_EHR_URI",
    "DV_PARSABLE",
    "DV_MULTIMEDIA",
    "DV_INTERVAL",
}


def _blank(value):
    return value is None or (isinstance(value, str) and value == "")


def empty_leaf(node, value, path=""):
    """Omit empty optional form values; retain zero, false and authored content.

    Only recognized value attributes may describe a placeholder. Unknown keys,
    conflicting aliases, partial values and canonical |raw still need validation.
    Whitespace and the strings "0"/"false" are not blank.
    """
    if value is None:
        return True
    _, choices, value = _choice_value(node, value, path)
    types = {t.split("<", 1)[0] for t in choices}
    if value is None:
        return True
    if not isinstance(value, dict):
        return bool(types & EMPTY_FORM_TYPES) and _blank(value)
    p = properties(value, path)
    if not p:
        return True
    if "raw" in p:
        return False
    # Some forms use a generic |value placeholder regardless of the selected RM
    # datatype. Only its empty form is accepted for types without a value alias.
    if types & EMPTY_FORM_TYPES and set(p) <= {"", "value"}:
        return all(_blank(v) for v in p.values())
    if types & {"DV_DURATION", "DURATION"} and set(p) <= DURATION_COMPONENTS:
        return all(_blank(v) for v in p.values())
    if "DV_COUNT" in types and set(p) <= {"", "magnitude"}:
        return all(_blank(v) for v in p.values())
    if (
        "DV_QUANTITY" in types
        and _blank(p.get("magnitude"))
        and set(p) <= {"magnitude", "unit", "precision"}
    ):
        return True
    if (
        types & {"DV_CODED_TEXT", "CODE_PHRASE", "DV_ORDINAL"}
        and all(_blank(p.get(k)) for k in ("code", "value", "ordinal"))
        and set(p) <= {"code", "value", "ordinal", "terminology"}
    ):
        return True
    if (
        "DV_PROPORTION" in types
        and all(_blank(p.get(k)) for k in ("numerator", "denominator"))
        and set(p) <= {"numerator", "denominator", "type", "precision"}
    ):
        return True
    if (
        "DV_IDENTIFIER" in types
        and _blank(p.get("id", p.get("")))
        and set(p) <= {"", "id", "issuer", "assigner", "type"}
    ):
        return True
    if (
        "DV_PARSABLE" in types
        and _blank(p.get("value", p.get("")))
        and set(p) <= {"", "value", "formalism"}
    ):
        return True
    if (
        "DV_MULTIMEDIA" in types
        and all(_blank(p.get(k)) for k in ("", "data"))
        and set(p) <= {"", "data", "mediatype", "size", "alternatetext"}
    ):
        return True
    if "DV_INTERVAL" in types and set(p) <= {
        "lower",
        "upper",
        "lower_included",
        "upper_included",
        "lower_unbounded",
        "upper_unbounded",
    }:
        if p.get("lower_unbounded") is True or p.get("upper_unbounded") is True:
            return False

        def blank_bound(v):
            return _blank(v) or v == [] or v == [None] or v == [""]

        return all(blank_bound(p.get(k)) for k in ("lower", "upper"))
    if "DV_TEXT" in types and set(p) == {"other"}:
        return _blank(p["other"])
    return False


DURATION_COMPONENTS = {"year", "month", "week", "day", "hour", "minute", "second"}


def _duration_components(p, path):
    """Normalize form components without approximating calendar months or years."""
    _check_keys(p, DURATION_COMPONENTS, path)
    parts = {}
    for component, value in p.items():
        if isinstance(value, list) and len(value) == 1:
            value = value[0]
        if _blank(value):
            continue
        value = _number(value, path + "/" + component, integral=component != "second")
        if value < 0:
            raise SimplifiedFormatError(
                path + "/" + component, "Duration components must be nonnegative"
            )
        parts[component] = format(Decimal(str(value)), "f")
    if not parts:
        raise SimplifiedFormatError(path, "Supply a duration value")
    date_part = "".join(
        parts[k] + suffix
        for k, suffix in (("year", "Y"), ("month", "M"), ("week", "W"), ("day", "D"))
        if k in parts and Decimal(parts[k]) != 0
    )
    time_part = "".join(
        parts[k] + suffix
        for k, suffix in (("hour", "H"), ("minute", "M"), ("second", "S"))
        if k in parts and Decimal(parts[k]) != 0
    )
    return (
        "P" + date_part + ("T" + time_part if time_part else "")
        if date_part or time_part
        else "PT0S"
    )


def validate_raw_value(node, value, path):
    """Check core RM value invariants even when the wire input uses |raw."""
    rm = value.get("_type")
    props = None
    if rm in {
        "DV_TEXT",
        "DV_DATE",
        "DV_DATE_TIME",
        "DV_TIME",
        "DV_DURATION",
        "DV_BOOLEAN",
        "DV_URI",
        "DV_EHR_URI",
    }:
        props = {"": value.get("value")}
    elif rm == "DV_QUANTITY":
        props = {"magnitude": value.get("magnitude"), "unit": value.get("units")}
    elif rm == "DV_COUNT":
        props = {"magnitude": value.get("magnitude")}
    elif rm == "DV_IDENTIFIER":
        props = {
            k: value[k] for k in ("id", "issuer", "assigner", "type") if k in value
        }
    elif rm in {"DV_CODED_TEXT", "CODE_PHRASE"}:
        dc = value.get("defining_code", {}) if rm == "DV_CODED_TEXT" else value
        if not isinstance(dc, dict) or not isinstance(
            dc.get("terminology_id", {}), dict
        ):
            raise SimplifiedFormatError(
                path, "Canonical code and terminology must be objects"
            )
        props = {
            "code": dc.get("code_string"),
            "terminology": dc.get("terminology_id", {}).get("value"),
        }
        if rm == "DV_CODED_TEXT":
            props["value"] = value.get("value")
    elif rm == "DV_ORDINAL":
        symbol = value.get("symbol", {})
        if not isinstance(symbol, dict):
            raise SimplifiedFormatError(
                path + "/symbol", "Canonical symbol must be an object"
            )
        dc = symbol.get("defining_code", {})
        if not isinstance(dc, dict) or not isinstance(
            dc.get("terminology_id", {}), dict
        ):
            raise SimplifiedFormatError(
                path + "/symbol", "Canonical code and terminology must be objects"
            )
        props = {
            "code": dc.get("code_string"),
            "terminology": dc.get("terminology_id", {}).get("value"),
            "value": symbol.get("value"),
            "ordinal": value.get("value"),
        }
    elif rm == "DV_PROPORTION":
        props = {
            k: value[k]
            for k in ("numerator", "denominator", "type", "precision")
            if k in value
        }
    elif rm == "PARTY_SELF":
        return
    elif rm in {"PARTY_IDENTIFIED", "PARTY_RELATED"}:
        if (
            not value.get("name")
            and not value.get("external_ref")
            and not value.get("identifiers")
        ):
            raise SimplifiedFormatError(path, "Identified party has no identity")
        return
    if props is not None:
        specs = [
            s for s in node.values if text(s, "o:rm_type_name").split("<")[0] == rm
        ] or [None]
        failures = []
        for spec in specs:
            try:
                _decode(rm, props, spec, node, path)
                return
            except SimplifiedFormatError as exc:
                failures.append(exc)
        raise failures[0]


def _decode(rm, p, spec, node, path):
    from .expanded_values import decode_extended

    if rm in {"FEEDER_AUDIT", "FEEDER_AUDIT_DETAILS", "INSTRUCTION_DETAILS"}:
        from .structures import decode_structure

        return decode_structure(rm, p, path)
    if rm.startswith(("DV_", "REFERENCE_RANGE")) or rm in {
        "CODE_PHRASE",
        "TERM_MAPPING",
    }:
        return decode_extended(rm, p, spec, node, path, _decode_base)
    return _decode_base(rm, p, spec, node, path)


def _decode_base(rm, p, spec, node, path):
    if rm in {"DV_DURATION", "DURATION"} and set(p) & DURATION_COMPONENTS:
        p = {"value": _duration_components(p, path)}
    if (
        rm
        in {
            "DV_TEXT",
            "DV_DATE_TIME",
            "DV_DATE",
            "DV_TIME",
            "DV_DURATION",
            "DV_URI",
            "DV_EHR_URI",
            "DV_BOOLEAN",
        }
        | PRIMITIVES
    ):
        _check_keys(
            p, {"", "value", "other"} if rm == "DV_TEXT" else {"", "value"}, path
        )
        if sum(k in p for k in ("", "value", "other")) != 1:
            raise SimplifiedFormatError(path, "Supply one scalar value")
        value = p.get("", p.get("value", p.get("other")))
        if rm in {"DV_BOOLEAN", "BOOLEAN"}:
            if not isinstance(value, bool):
                raise SimplifiedFormatError(path, "Expected a boolean")
        elif rm in {"INTEGER", "REAL"}:
            value = _number(value, path, rm == "INTEGER")
        else:
            _string(value, path)
            temporal_kind = rm if rm.startswith("DV_") else "DV_" + rm
            if temporal_kind in {"DV_DATE", "DV_DATE_TIME", "DV_TIME", "DV_DURATION"}:
                from kehrnel.engine.domains.openehr.temporal import valid_temporal_value

                if not valid_temporal_value(temporal_kind, value):
                    raise SimplifiedFormatError(path, "Invalid ISO temporal value")
        return value if rm in PRIMITIVES else dv(rm, value)
    if rm in {"DV_CODED_TEXT", "CODE_PHRASE", "DV_ORDINAL"}:
        _check_keys(p, {"code", "value", "terminology", "ordinal", ""}, path)
        codes, term = code_constraints(spec)
        opts = _ordinal_options(spec) if rm == "DV_ORDINAL" else {}
        code = p.get("code", p.get("") if rm == "CODE_PHRASE" else None)
        if code is None and rm == "DV_ORDINAL":
            supplied = p.get("ordinal", p.get(""))
            matches = [c for c, o in opts.items() if o[0] == supplied]
            if len(matches) == 1:
                code = matches[0]
        if code is None:
            raise SimplifiedFormatError(path, "A terminology code is required")
        code = str(code)
        if codes and code not in codes:
            raise SimplifiedFormatError(
                path, f"Code {code!r} is not allowed by the OPT"
            )
        rm_terminology = {
            "language": "ISO_639-1",
            "territory": "ISO_3166-1",
            "encoding": "IANA_character-sets",
        }.get(node.attribute, "")
        term = (
            p.get("terminology")
            or term
            or rm_terminology
            or (
                "local"
                if code in node.terms or code.startswith("at")
                else "openehr"
                if code in OPENEHR_TERMS
                else ""
            )
        )
        if not term:
            raise SimplifiedFormatError(
                path, "A terminology is required for an external code"
            )
        if (
            "terminology" in p
            and code_constraints(spec)[1]
            and p["terminology"] != code_constraints(spec)[1]
        ):
            raise SimplifiedFormatError(path, "Terminology does not match the OPT")
        if rm == "CODE_PHRASE":
            return code_phrase(code, term)
        label = p.get("value") or (
            node.terms.get(code, {}).get("text")
            if term == "local"
            else OPENEHR_TERMS.get(code)
            if term == "openehr"
            else None
        )
        if rm == "DV_ORDINAL":
            if code not in opts:
                raise SimplifiedFormatError(
                    path, f"Ordinal code {code!r} is not allowed by the OPT"
                )
            ordinal, term_label, term = opts[code]
            if "ordinal" in p and p["ordinal"] != ordinal:
                raise SimplifiedFormatError(
                    path, "Ordinal number conflicts with its code"
                )
            return {
                "_type": rm,
                "value": ordinal,
                "symbol": coded(code, label or term_label, term),
            }
        if not label:
            raise SimplifiedFormatError(
                path, "A display value is required for this code"
            )
        return coded(code, _string(label, path), term)
    if rm == "DV_COUNT":
        _check_keys(p, {"", "magnitude"}, path)
        return {
            "_type": rm,
            "magnitude": _number(p.get("magnitude", p.get("")), path, True),
        }
    if rm == "DV_QUANTITY":
        _check_keys(p, {"magnitude", "unit", "precision"}, path)
        magnitude = _number(p.get("magnitude"), path)
        unit = _string(p.get("unit"), path)
        if spec is not None:
            options = spec.findall("o:list", NS)
            matching = [o for o in options if text(o, "o:units") == unit]
            if options and not matching:
                raise SimplifiedFormatError(
                    path, f"Unit {unit!r} is not allowed by the OPT"
                )
            for option in matching:
                interval = option.find("o:magnitude", NS)
                if interval is not None:
                    _interval_check(magnitude, interval, path)
        result = {"_type": rm, "magnitude": magnitude, "units": unit}
        if "precision" in p:
            result["precision"] = _number(p["precision"], path, True)
        return result
    if rm == "DV_IDENTIFIER":
        _check_keys(p, {"", "id", "issuer", "assigner", "type"}, path)
        result = {"_type": rm, "id": _string(p.get("id", p.get("")), path)}
        for k in ("issuer", "assigner", "type"):
            if k in p:
                result[k] = _string(p[k], path)
        return result
    if rm == "DV_PROPORTION":
        _check_keys(p, {"numerator", "denominator", "type", "precision"}, path)
        numerator = _number(p.get("numerator"), path)
        denominator = _number(p.get("denominator"), path)
        if denominator == 0:
            raise SimplifiedFormatError(path, "A proportion denominator cannot be zero")
        allowed = _proportion_types(spec)
        if "type" in p:
            kind = _number(p["type"], path, True)
        elif allowed is None:
            kind = 0
        elif len(allowed) == 1:
            kind = next(iter(allowed))
        else:
            raise SimplifiedFormatError(
                path, "Supply a proportion type; the OPT does not fix one type"
            )
        if kind not in {0, 1, 2, 3, 4}:
            raise SimplifiedFormatError(path, "Invalid proportion type")
        if allowed is not None and kind not in allowed:
            raise SimplifiedFormatError(
                path, "Proportion type is not allowed by the OPT"
            )
        if (kind == 1 and denominator != 1) or (kind == 2 and denominator != 100):
            raise SimplifiedFormatError(
                path, "Denominator conflicts with proportion type"
            )
        result = {
            "_type": rm,
            "numerator": numerator,
            "denominator": denominator,
            "type": kind,
        }
        if "precision" in p:
            result["precision"] = _number(p["precision"], path, True)
        return result
    if rm == "DV_PARSABLE":
        _check_keys(p, {"", "value", "formalism"}, path)
        return {
            "_type": rm,
            "value": _string(p.get("", p.get("value")), path),
            "formalism": _string(
                p.get("formalism", "timing" if node.attribute == "timing" else None),
                path,
            ),
        }
    if rm == "UID":
        _check_keys(p, {"", "value"}, path)
        value = _string(p.get("", p.get("value")), path)
        return {
            "_type": "OBJECT_VERSION_ID" if "::" in value else "HIER_OBJECT_ID",
            "value": value,
        }
    if rm in {"PARTY_PROXY", "PARTY_IDENTIFIED", "PARTY_RELATED", "PARTY_SELF"}:
        from .parties import decode_party
        from .context import reference_defaults

        defaults = reference_defaults.get() or {}
        if (
            node.attribute == "composer"
            and defaults.get("composer_self") is True
            and not set(p)
            & {"_type", "self", "name", "_identifier", "relationship", "_relationship"}
        ):
            p = {**p, "self": True}
        return decode_party(rm, p, path)
    if rm == "OBJECT_REF":
        from .context import reference_properties

        p = reference_properties(p, object_ref=True)
        if "scheme" in p:
            if "id_scheme" in p:
                raise SimplifiedFormatError(
                    path, "Identifier scheme supplied using two aliases"
                )
            p["id_scheme"] = p.pop("scheme")
        _check_keys(p, {"id", "id_scheme", "namespace", "type"}, path)
        return {
            "_type": rm,
            "id": {
                "_type": "GENERIC_ID",
                "value": _string(p.get("id"), path),
                "scheme": _string(p.get("id_scheme"), path + "/|scheme"),
            },
            "namespace": _string(p.get("namespace"), path),
            "type": _string(p.get("type"), path),
        }
    if rm == "LINK":
        _check_keys(p, {"meaning", "type", "target"}, path)
        return {
            "_type": rm,
            "meaning": decode_leaf(
                Node("DV_TEXT", "", ""), p.get("meaning"), path + "/|meaning"
            ),
            "type": decode_leaf(
                Node("DV_TEXT", "", ""), p.get("type"), path + "/|type"
            ),
            "target": decode_leaf(
                Node("DV_EHR_URI", "", ""), p.get("target"), path + "/|target"
            ),
        }
    if rm == "PARTICIPATION":
        from .parties import decode_participation

        return decode_participation(p, path)
    raise SimplifiedFormatError(
        path,
        f"Simplified value type {rm!r} is not supported; use a validated canonical value via |raw",
        "OPENEHR_SIMPLIFIED_UNSUPPORTED",
    )


def _interval_check(value, interval, path):
    for bound, sign in (("lower", -1), ("upper", 1)):
        raw = text(interval, "o:" + bound)
        if not raw or text(interval, "o:" + bound + "_unbounded") == "true":
            continue
        limit = float(raw)
        outside = value < limit if sign == -1 else value > limit
        if outside or (
            value == limit
            and text(interval, "o:" + bound + "_included", "true") == "false"
        ):
            raise SimplifiedFormatError(path, "Value is outside the OPT range")


def encode_leaf(node, value, path):
    from .expanded_values import encode_extended

    output = encode_extended(node, value, path, _encode_base)
    types = {text(s, "o:rm_type_name") for s in node.values}
    if (
        node.rm_type == "ELEMENT"
        and len(types) > 1
        and types != {"DV_TEXT", "DV_CODED_TEXT"}
    ):
        actual = value.get("_type") if isinstance(value, dict) else None
        candidates = [kind for kind in types if kind.split("<", 1)[0] == actual]
        if actual == "DV_INTERVAL" and len(candidates) > 1:
            bounds = {
                v.get("_type")
                for k, v in value.items()
                if k in {"lower", "upper"} and isinstance(v, dict)
            }
            candidates = [
                kind
                for kind in candidates
                if len(bounds) == 1
                and kind == "DV_INTERVAL<" + next(iter(bounds)) + ">"
            ]
        if len(candidates) != 1:
            raise SimplifiedFormatError(
                path, "Canonical value does not identify one declared type alternative"
            )
        return {choice_alias(candidates[0]): [output]}
    return output


def _encode_base(node, value, path):
    """Use |raw when a canonical value carries additional RM attributes.

    This preserves precision, normal ranges, mappings and other information
    that a compact value cannot express without losing canonical content.
    """
    if not isinstance(value, dict):
        return value
    if node.rm_type in {"FEEDER_AUDIT", "FEEDER_AUDIT_DETAILS", "INSTRUCTION_DETAILS"}:
        from .structures import encode_structure

        return encode_structure(node, value, path)
    rm = value.get("_type")
    if rm in {"PARTY_SELF", "PARTY_IDENTIFIED", "PARTY_RELATED"}:
        from .parties import encode_party

        return encode_party(value, path)
    if rm == "PARTICIPATION":
        from .parties import encode_participation

        return encode_participation(value, path)
    if rm == "LINK" and set(value) <= {"_type", "meaning", "type", "target"}:
        if all(
            set(value.get(k, {})) <= {"_type", "value"} and value[k].get("_type") == t
            for k, t in (
                ("meaning", "DV_TEXT"),
                ("type", "DV_TEXT"),
                ("target", "DV_EHR_URI"),
            )
        ):
            return {"|" + k: value[k]["value"] for k in ("meaning", "type", "target")}
    if rm == "OBJECT_REF" and set(value) <= {"_type", "id", "type", "namespace"}:
        identifier = value.get("id", {})
        if identifier.get("_type") == "GENERIC_ID" and set(identifier) <= {
            "_type",
            "value",
            "scheme",
        }:
            return {
                "|id": identifier["value"],
                "|scheme": identifier["scheme"],
                "|type": value["type"],
                "|namespace": value["namespace"],
            }
    p = None
    if rm in {
        "DV_TEXT",
        "DV_BOOLEAN",
        "DV_DATE",
        "DV_DATE_TIME",
        "DV_TIME",
        "DV_DURATION",
        "DV_URI",
        "DV_EHR_URI",
    }:
        if set(value) <= {"_type", "value"}:
            p = value.get("value")
    elif rm in {"HIER_OBJECT_ID", "OBJECT_VERSION_ID"}:
        if set(value) <= {"_type", "value"}:
            p = value.get("value")
    elif rm == "DV_COUNT":
        if set(value) <= {"_type", "magnitude"}:
            p = value.get("magnitude")
    elif rm == "DV_QUANTITY":
        if set(value) <= {"_type", "magnitude", "units", "precision"}:
            p = {"|magnitude": value["magnitude"], "|unit": value["units"]}
            if "precision" in value:
                p["|precision"] = value["precision"]
    elif rm in {"DV_CODED_TEXT", "CODE_PHRASE"}:
        dc = value.get("defining_code", {}) if rm == "DV_CODED_TEXT" else value
        if set(value) <= (
            {"_type", "value", "defining_code"}
            if rm == "DV_CODED_TEXT"
            else {"_type", "code_string", "terminology_id"}
        ):
            p = {
                "|code": dc.get("code_string"),
                "|terminology": dc.get("terminology_id", {}).get("value"),
            }
            if rm == "DV_CODED_TEXT":
                p["|value"] = value.get("value")
    elif rm == "DV_ORDINAL":
        if set(value) <= {"_type", "value", "symbol"}:
            p = encode_leaf(
                Node("DV_CODED_TEXT", "symbol", "symbol"), value["symbol"], path
            )
            if isinstance(p, dict) and "|raw" not in p:
                p["|ordinal"] = value["value"]
            else:
                p = None
    elif rm == "DV_IDENTIFIER":
        if set(value) <= {"_type", "id", "issuer", "assigner", "type"}:
            p = {
                "" if k == "id" else "|" + k: v
                for k, v in value.items()
                if k != "_type"
            }
    elif rm == "DV_PROPORTION":
        if set(value) <= {"_type", "numerator", "denominator", "type", "precision"}:
            p = {"|" + k: v for k, v in value.items() if k != "_type"}
            p[""] = value["numerator"] / value["denominator"]
    if p is None:
        return {"|raw": deepcopy(value)}
    types = {text(s, "o:rm_type_name") for s in node.values}
    if (
        rm == "DV_TEXT"
        and {"DV_TEXT", "DV_CODED_TEXT"} <= types
        and not isinstance(p, dict)
    ):
        p = {"|other": p}
    return p
