"""Published simplified RM attribute mappings shared by FLAT and STRUCTURED.

Sources: ITS-REST Simplified Formats 1.1.0 sections 5.24--5.43.
Conversion preserves metadata; canonical RM/OPT validation remains mandatory.
"""

from copy import deepcopy

from .errors import SimplifiedFormatError
from .template import Node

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
TEMPORAL = {"DV_DATE", "DV_DATE_TIME", "DV_TIME"}
AMOUNT = {"DV_COUNT", "DV_QUANTITY", "DV_PROPORTION", "DV_DURATION"}


def one(value, path):
    if isinstance(value, list):
        if len(value) != 1:
            raise SimplifiedFormatError(path, "Expected exactly one nested value")
        return value[0]
    return value


def nested(kind, value, path):
    from .datatypes import decode_leaf

    return decode_leaf(Node(kind, "", "", synthetic=True), one(value, path), path)


def many(kind, value, path):
    if not isinstance(value, list) or not value:
        raise SimplifiedFormatError(path, "Expected a nonempty array")
    return [nested(kind, v, f"{path}:{i}") for i, v in enumerate(value)]


def _interval(p, kind, path):
    from .datatypes import _check_keys

    _check_keys(
        p,
        {
            "lower",
            "upper",
            "lower_unbounded",
            "upper_unbounded",
            "lower_included",
            "upper_included",
        },
        path,
    )
    result = {"_type": "DV_INTERVAL"}
    for bound in ("lower", "upper"):
        unbounded = p.get(bound + "_unbounded", False)
        included = p.get(bound + "_included", True)
        if not isinstance(unbounded, bool) or not isinstance(included, bool):
            raise SimplifiedFormatError(path, "Interval flags must be booleans")
        result[bound + "_unbounded"] = unbounded
        result[bound + "_included"] = included
        if unbounded:
            if bound in p or included:
                raise SimplifiedFormatError(
                    path, "Unbounded interval end cannot have a value or be included"
                )
        elif bound not in p:
            raise SimplifiedFormatError(
                path + "/" + bound, "Bounded interval end requires a value"
            )
        else:
            result[bound] = nested(kind, p[bound], path + "/" + bound)
    return result


def decode_extended(rm, props, spec, node, path, base_decode):
    from .datatypes import _check_keys, _number, _string, code_phrase

    p = dict(props)
    kind = rm.split("<", 1)[0]
    parameter = rm.split("<", 1)[1].rstrip(">") if "<" in rm else None
    if kind == "DV_INTERVAL":
        if parameter not in ORDERED:
            raise SimplifiedFormatError(
                path, "The OPT must declare the ordered interval bound type"
            )
        return _interval(p, parameter, path)
    if kind == "REFERENCE_RANGE":
        meaning = p.pop("meaning", None)
        if meaning is None or parameter not in ORDERED:
            raise SimplifiedFormatError(
                path, "Reference range requires a meaning and bound type"
            )
        return {
            "_type": kind,
            "meaning": nested("DV_TEXT", meaning, path + "/meaning"),
            "range": _interval(p, parameter, path),
        }
    if kind == "TERM_MAPPING":
        _check_keys(p, {"match", "purpose", "target"}, path)
        if p.get("match") not in ("<", ">", "=", "?"):
            raise SimplifiedFormatError(path + "/|match", "Invalid term mapping match")
        result = {
            "match": p["match"],
            "target": nested("CODE_PHRASE", p.get("target"), path + "/target"),
        }
        if "purpose" in p:
            result["purpose"] = nested("DV_CODED_TEXT", p["purpose"], path + "/purpose")
        return result

    if kind == "DV_PROPORTION" and "" in p:
        from math import isclose

        magnitude = _number(p.pop(""), path)
        numerator, denominator = p.get("numerator"), p.get("denominator")
        if (
            not isinstance(numerator, (int, float))
            or isinstance(numerator, bool)
            or not isinstance(denominator, (int, float))
            or isinstance(denominator, bool)
            or denominator == 0
            or not isclose(magnitude, numerator / denominator, rel_tol=1e-15, abs_tol=0)
        ):
            raise SimplifiedFormatError(
                path,
                "Derived proportion magnitude conflicts with numerator and denominator",
            )
    extra = {}
    if kind in ORDERED:
        if "normal_status" in p:
            status = p.pop("normal_status")
            if status not in ("HHH", "HH", "H", "N", "L", "LL", "LLL"):
                raise SimplifiedFormatError(
                    path + "/|normal_status", "Invalid normal status code"
                )
            extra["normal_status"] = code_phrase(status, "openehr")
        for wire, target, repeated in (
            ("_normal_range", "normal_range", False),
            ("_other_reference_ranges", "other_reference_ranges", True),
        ):
            if wire in p:
                subtype = (
                    ("REFERENCE_RANGE" if repeated else "DV_INTERVAL")
                    + "<"
                    + kind
                    + ">"
                )
                extra[target] = (many if repeated else nested)(
                    subtype, p.pop(wire), path + "/" + wire
                )
    if kind in AMOUNT | TEMPORAL:
        if "magnitude_status" in p:
            status = p.pop("magnitude_status")
            if status not in ("=", ">", ">=", "<", "<=", "~"):
                raise SimplifiedFormatError(
                    path + "/|magnitude_status", "Invalid magnitude status"
                )
            extra["magnitude_status"] = status
        if kind in AMOUNT:
            if "accuracy" in p:
                extra["accuracy"] = _number(p.pop("accuracy"), path + "/|accuracy")
            if "accuracy_is_percent" in p:
                flag = p.pop("accuracy_is_percent")
                if not isinstance(flag, bool):
                    raise SimplifiedFormatError(
                        path + "/|accuracy_is_percent", "Expected a boolean"
                    )
                extra["accuracy_is_percent"] = flag
        elif "_accuracy" in p:
            extra["accuracy"] = nested(
                "DV_DURATION", p.pop("_accuracy"), path + "/_accuracy"
            )
    if kind == "DV_QUANTITY":
        for key in ("units_system", "units_display_name"):
            if key in p:
                extra[key] = _string(p.pop(key), path + "/|" + key)
    if kind in {"DV_TEXT", "DV_CODED_TEXT"}:
        if "formatting" in p:
            extra["formatting"] = _string(p.pop("formatting"), path + "/|formatting")
        for wire, target, subtype in (
            ("_language", "language", "CODE_PHRASE"),
            ("_encoding", "encoding", "CODE_PHRASE"),
            ("_hyperlink", "hyperlink", "DV_URI"),
        ):
            if wire in p:
                extra[target] = nested(subtype, p.pop(wire), path + "/" + wire)
        if "_mapping" in p:
            extra["mappings"] = many(
                "TERM_MAPPING", p.pop("_mapping"), path + "/_mapping"
            )
    has_preferred = "preferred_term" in p and kind in {
        "CODE_PHRASE",
        "DV_CODED_TEXT",
        "DV_ORDINAL",
    }
    preferred = p.pop("preferred_term") if has_preferred else None
    if kind in {"DV_PARSABLE", "DV_MULTIMEDIA"}:
        for wire in ("_language", "_charset"):
            if wire in p:
                extra[wire[1:]] = nested("CODE_PHRASE", p.pop(wire), path + "/" + wire)
    if kind == "DV_MULTIMEDIA":
        _check_keys(
            p,
            {
                "",
                "mediatype",
                "size",
                "alternatetext",
                "compression_algorithm",
                "integrity_check_algorithm",
                "integrity_check",
                "data",
                "_thumbnail",
            },
            path,
        )
        result = {
            "_type": kind,
            "media_type": code_phrase(
                _string(p.get("mediatype"), path), "IANA_media-types"
            ),
            "size": _number(p.get("size"), path + "/|size", True),
        }
        if "" in p:
            result["uri"] = nested("DV_URI", p[""], path)
        for wire, target in (
            ("alternatetext", "alternate_text"),
            ("data", "data"),
            ("integrity_check", "integrity_check"),
        ):
            if wire in p:
                result[target] = _string(p[wire], path + "/|" + wire)
        for key in ("compression_algorithm", "integrity_check_algorithm"):
            if key in p:
                result[key] = code_phrase(_string(p[key], path + "/|" + key), "openehr")
        if "_thumbnail" in p:
            result["thumbnail"] = nested(
                "DV_MULTIMEDIA", p["_thumbnail"], path + "/_thumbnail"
            )
    else:
        result = base_decode(rm, p, spec, node, path)
    if has_preferred:
        cp = (
            result
            if kind == "CODE_PHRASE"
            else result["symbol"]["defining_code"]
            if kind == "DV_ORDINAL"
            else result["defining_code"]
        )
        cp["preferred_term"] = _string(preferred, path + "/|preferred_term")
    result.update(extra)
    return result


def encode_extended(node, value, path, base_encode):
    """Encode published extensions without falling back to a whole raw value."""
    from .datatypes import encode_leaf

    if not isinstance(value, dict):
        return base_encode(node, value, path)
    kind = value.get("_type")
    core = deepcopy(value)
    extra = {}

    def scalar(key, wire=None):
        if key in core:
            extra["|" + (wire or key)] = core.pop(key)

    def child(key, wire, subtype, repeated=False):
        if key not in core:
            return
        raw = core.pop(key)
        items = raw if repeated else [raw]
        extra[wire] = [
            encode_leaf(Node(subtype, "", "", synthetic=True), item, path + "/" + wire)
            for item in items
        ]

    if kind in ORDERED:
        if "normal_status" in core:
            cp = core["normal_status"]
            # Never discard a different terminology or extra canonical metadata.
            if cp.get("terminology_id", {}).get("value") == "openehr" and set(cp) <= {
                "_type",
                "code_string",
                "terminology_id",
            }:
                extra["|normal_status"] = core.pop("normal_status")["code_string"]
        child("normal_range", "_normal_range", "DV_INTERVAL<" + kind + ">")
        child(
            "other_reference_ranges",
            "_other_reference_ranges",
            "REFERENCE_RANGE<" + kind + ">",
            True,
        )
    if kind in AMOUNT | TEMPORAL:
        scalar("magnitude_status")
        if kind in AMOUNT:
            scalar("accuracy")
            scalar("accuracy_is_percent")
        else:
            child("accuracy", "_accuracy", "DV_DURATION")
    if kind in {"DV_TEXT", "DV_CODED_TEXT"}:
        scalar("formatting")
        child("language", "_language", "CODE_PHRASE")
        child("encoding", "_encoding", "CODE_PHRASE")
        child("hyperlink", "_hyperlink", "DV_URI")
        child("mappings", "_mapping", "TERM_MAPPING", True)
    if kind == "DV_QUANTITY":
        scalar("units_system")
        scalar("units_display_name")
    if kind in {"DV_PARSABLE", "DV_MULTIMEDIA"}:
        child("charset", "_charset", "CODE_PHRASE")
        child("language", "_language", "CODE_PHRASE")
    if kind in {"CODE_PHRASE", "DV_CODED_TEXT", "DV_ORDINAL"}:
        cp = (
            core
            if kind == "CODE_PHRASE"
            else core.get("defining_code", {})
            if kind == "DV_CODED_TEXT"
            else core.get("symbol", {}).get("defining_code", {})
        )
        if "preferred_term" in cp:
            extra["|preferred_term"] = cp.pop("preferred_term")
    if kind == "DV_MULTIMEDIA":
        if "uri" in core:
            uri = core.pop("uri")
            if set(uri) - {"_type", "value"}:
                return {"|raw": deepcopy(value)}
            extra[""] = uri["value"]
        scalar("size")
        scalar("alternate_text", "alternatetext")
        scalar("data")
        scalar("integrity_check")
        child("thumbnail", "_thumbnail", "DV_MULTIMEDIA")
        for key, wire in (
            ("media_type", "mediatype"),
            ("compression_algorithm", "compression_algorithm"),
            ("integrity_check_algorithm", "integrity_check_algorithm"),
        ):
            if key in core:
                cp = core.pop(key)
                terminology = "IANA_media-types" if key == "media_type" else "openehr"
                if (
                    set(cp) - {"_type", "code_string", "terminology_id"}
                    or cp.get("terminology_id", {}).get("value") != terminology
                    or set(cp.get("terminology_id", {})) - {"_type", "value"}
                ):
                    return {"|raw": deepcopy(value)}
                extra["|" + wire] = cp["code_string"]
        p = {} if set(core) == {"_type"} else {"|raw": deepcopy(value)}
    elif kind == "DV_INTERVAL":
        p = {}
        parameter = (
            node.rm_type.split("<", 1)[1].rstrip(">") if "<" in node.rm_type else None
        )
        for bound in ("lower", "upper"):
            if bound in core:
                raw = core.pop(bound)
                p[bound] = [
                    encode_leaf(
                        Node(parameter or raw.get("_type"), "", "", synthetic=True),
                        raw,
                        path + "/" + bound,
                    )
                ]
            for suffix in ("_unbounded", "_included"):
                if bound + suffix in core:
                    p["|" + bound + suffix] = core.pop(bound + suffix)
        if set(core) != {"_type"}:
            return {"|raw": deepcopy(value)}
    elif node.rm_type.startswith("REFERENCE_RANGE"):
        if set(core) - {"_type", "meaning", "range"}:
            return {"|raw": deepcopy(value)}
        interval_kind = node.rm_type.replace("REFERENCE_RANGE", "DV_INTERVAL")
        p = encode_leaf(
            Node(interval_kind, "", "", synthetic=True), core["range"], path
        )
        p["meaning"] = [
            encode_leaf(
                Node("DV_TEXT", "", "", synthetic=True),
                core["meaning"],
                path + "/meaning",
            )
        ]
    elif node.rm_type == "TERM_MAPPING":
        if set(core) - {"_type", "match", "target", "purpose"}:
            return {"|raw": deepcopy(value)}
        p = {
            "|match": core["match"],
            "target": [
                encode_leaf(
                    Node("CODE_PHRASE", "", "", synthetic=True),
                    core["target"],
                    path + "/target",
                )
            ],
        }
        if "purpose" in core:
            p["purpose"] = [
                encode_leaf(
                    Node("DV_CODED_TEXT", "", "", synthetic=True),
                    core["purpose"],
                    path + "/purpose",
                )
            ]
    elif kind == "DV_PARSABLE" and set(core) <= {"_type", "value", "formalism"}:
        p = {"": core["value"], "|formalism": core["formalism"]}
    else:
        p = base_encode(node, core, path)
    if extra:
        if isinstance(p, dict) and "|raw" in p:
            return {"|raw": deepcopy(value)}
        if not isinstance(p, dict):
            p = {"": p}
        p.update(extra)
    return p
