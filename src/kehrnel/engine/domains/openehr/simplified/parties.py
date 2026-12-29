"""Party and participation mappings; identifiers retain their RM semantics."""

from copy import deepcopy
import re

from .errors import SimplifiedFormatError
from .expanded_values import nested, many
from .template import Node
from .terminology import OPENEHR_GROUPS

PARTY_TYPES = {"PERSON", "ORGANISATION", "GROUP", "AGENT", "ROLE", "PARTY", "ACTOR"}


def decode_party(rm, p, path):
    from .datatypes import _check_keys, _string, _uuid_party_id

    from .context import reference_properties

    p = reference_properties(p)
    if "_relationship" in p:
        if "relationship" in p:
            raise SimplifiedFormatError(
                path, "Relationship is supplied using two aliases"
            )
        p["relationship"] = p.pop("_relationship")
    _check_keys(
        p,
        {
            "_type",
            "name",
            "id",
            "id_namespace",
            "id_scheme",
            "type",
            "_identifier",
            "relationship",
            "self",
        },
        path,
    )
    concrete = p.get(
        "_type",
        "PARTY_SELF"
        if p.get("self") is True or rm == "PARTY_SELF"
        else "PARTY_RELATED"
        if "relationship" in p or rm == "PARTY_RELATED"
        else "PARTY_IDENTIFIED",
    )
    if concrete not in ("PARTY_SELF", "PARTY_IDENTIFIED", "PARTY_RELATED"):
        raise SimplifiedFormatError(path, "Invalid concrete party type")
    if "self" in p and not isinstance(p["self"], bool):
        raise SimplifiedFormatError(path, "Self marker must be a boolean")
    if concrete == "PARTY_SELF" and any(
        k in p for k in ("name", "_identifier", "relationship")
    ):
        raise SimplifiedFormatError(
            path, "A self party cannot contain name, identifiers or relationship"
        )
    result = {"_type": concrete}
    if "name" in p:
        name = _string(p["name"], path + "/|name")
        if not name:
            raise SimplifiedFormatError(path + "/|name", "Party name cannot be empty")
        result["name"] = name
    if "id" in p:
        identifier = _string(p["id"], path + "/|id")
        if not identifier:
            raise SimplifiedFormatError(
                path + "/|id", "Party identifier must not be empty"
            )
        scheme = _string(p.get("id_scheme", ""), path + "/|id_scheme")
        namespace = _string(p.get("id_namespace", "local"), path + "/|id_namespace")
        target = _string(p.get("type", "PARTY"), path + "/|type")
        if not namespace or target not in PARTY_TYPES:
            raise SimplifiedFormatError(
                path, "Invalid party reference namespace or type"
            )
        identity = (
            {"_type": "HIER_OBJECT_ID", "value": identifier}
            if _uuid_party_id(identifier, scheme)
            else {"_type": "GENERIC_ID", "value": identifier, "scheme": scheme}
        )
        if identity["_type"] == "GENERIC_ID" and not scheme:
            raise SimplifiedFormatError(
                path + "/|id_scheme", "A generic party identifier requires its scheme"
            )
        result["external_ref"] = {
            "_type": "PARTY_REF",
            "id": identity,
            "namespace": namespace,
            "type": target,
        }
    elif any(k in p for k in ("id_namespace", "id_scheme", "type")):
        raise SimplifiedFormatError(path, "Party reference attributes require |id")
    if "_identifier" in p:
        entries = []
        from .datatypes import properties

        for i, item in enumerate(
            p["_identifier"] if isinstance(p["_identifier"], list) else []
        ):
            attrs = properties(item, f"{path}/_identifier:{i}")
            for wire, target in (("id_namespace", "issuer"), ("id_scheme", "type")):
                if wire in attrs:
                    value = attrs.pop(wire)
                    if target in attrs and attrs[target] != value:
                        raise SimplifiedFormatError(
                            f"{path}/_identifier:{i}",
                            "Conflicting identifier attributes",
                        )
                    attrs[target] = value
            entries.append(nested("DV_IDENTIFIER", attrs, f"{path}/_identifier:{i}"))
        if not entries:
            raise SimplifiedFormatError(
                path + "/_identifier", "Identifiers must be a nonempty array"
            )
        result["identifiers"] = entries
    if concrete == "PARTY_RELATED":
        result["relationship"] = nested(
            "DV_CODED_TEXT", p.get("relationship"), path + "/_relationship"
        )
    if concrete != "PARTY_SELF" and not any(
        k in result for k in ("name", "external_ref", "identifiers")
    ):
        raise SimplifiedFormatError(path, "Identified party requires identity")
    return result


def decode_participation(p, path):
    from .datatypes import _check_keys, coded

    p = dict(p)
    identifiers = {}
    for key in list(p):
        m = re.fullmatch(r"identifiers_(id|issuer|assigner|type):(\d+)", key)
        if m:
            index = int(m[2])
            if index > 10000:
                raise SimplifiedFormatError(path, "Identifier index exceeds limit")
            identifiers.setdefault(index, {})["|" + m[1]] = p.pop(key)
    _check_keys(
        p,
        {
            "function",
            "mode",
            "name",
            "id",
            "id_scheme",
            "id_namespace",
            "_identifier",
            "relationship",
            "_relationship",
        },
        path,
    )
    if identifiers:
        if "_identifier" in p:
            raise SimplifiedFormatError(path, "Identifiers supplied using two forms")
        p["_identifier"] = [entry for _, entry in sorted(identifiers.items())]
    function = nested("DV_TEXT", p.pop("function", None), path + "/|function")
    mode = p.pop("mode", "not specified")
    if isinstance(mode, (dict, list)):
        coded_mode = nested("DV_CODED_TEXT", mode, path + "/|mode")
    else:
        group = OPENEHR_GROUPS["participation mode"]
        code = str(mode)
        if code not in group:
            candidates = [c for c, label in group.items() if label == mode]
            if len(candidates) != 1:
                raise SimplifiedFormatError(
                    path + "/|mode", "Unknown participation mode"
                )
            code = candidates[0]
        coded_mode = coded(code, group[code])
    return {
        "_type": "PARTICIPATION",
        "function": function,
        "mode": coded_mode,
        "performer": decode_party("PARTY_PROXY", p, path + "/performer"),
    }


def encode_party(value, path):
    from .datatypes import encode_leaf

    if set(value) - {"_type", "name", "external_ref", "identifiers", "relationship"}:
        return {"|raw": deepcopy(value)}
    result = {}
    if value.get("_type") == "PARTY_SELF":
        result["|_type"] = "PARTY_SELF"
    if "name" in value:
        result["|name"] = value["name"]
    if "external_ref" in value:
        ref = value["external_ref"]
        identity = ref.get("id", {})
        if set(ref) - {"_type", "namespace", "type", "id"} or set(identity) - {
            "_type",
            "value",
            "scheme",
        }:
            return {"|raw": deepcopy(value)}
        if identity.get("_type") not in {"GENERIC_ID", "HIER_OBJECT_ID"}:
            return {"|raw": deepcopy(value)}
        result.update({"|id": identity["value"], "|id_namespace": ref["namespace"]})
        if "scheme" in identity:
            result["|id_scheme"] = identity["scheme"]
        if ref["type"] != "PARTY":
            result["|type"] = ref["type"]
    if "identifiers" in value:
        result["_identifier"] = [
            encode_leaf(Node("DV_IDENTIFIER", "", ""), v, path + "/_identifier")
            for v in value["identifiers"]
        ]
    if "relationship" in value:
        result["_relationship"] = [
            encode_leaf(
                Node("DV_CODED_TEXT", "", ""),
                value["relationship"],
                path + "/_relationship",
            )
        ]
    return result


def encode_participation(value, path):
    from .datatypes import encode_leaf

    if set(value) - {"_type", "function", "performer", "mode"}:
        return {"|raw": deepcopy(value)}
    result = encode_party(value["performer"], path + "/performer")
    if "|raw" in result:
        return {"|raw": deepcopy(value)}
    fn = value["function"]
    result["|function"] = (
        fn["value"]
        if set(fn) <= {"_type", "value"}
        else encode_leaf(Node("DV_TEXT", "", ""), fn, path + "/|function")
    )
    mode = value["mode"]
    dc = mode.get("defining_code", {})
    if (
        dc.get("terminology_id", {}).get("value") == "openehr"
        and OPENEHR_GROUPS["participation mode"].get(dc.get("code_string"))
        == mode.get("value")
        and set(mode) <= {"_type", "value", "defining_code"}
        and set(dc) <= {"_type", "code_string", "terminology_id"}
        and set(dc.get("terminology_id", {})) <= {"_type", "value"}
    ):
        result["|mode"] = mode["value"]
    else:
        result["|mode"] = encode_leaf(
            Node("DV_CODED_TEXT", "", ""), mode, path + "/|mode"
        )
    return result
