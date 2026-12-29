"""Simplified mappings for audit and locatable metadata (ITS-REST 1.1.0)."""

from copy import deepcopy

from .errors import SimplifiedFormatError
from .expanded_values import nested, many
from .template import Node

ELEMENT_METADATA = {
    "_null_flavour": ("null_flavour", "DV_CODED_TEXT", False),
    "_null_reason": ("null_reason", "DV_TEXT", False),
    "_uid": ("uid", "UID", False),
    "_link": ("links", "LINK", True),
    "_feeder_audit": ("feeder_audit", "FEEDER_AUDIT", False),
}


def decode_element_metadata(value, path):
    result = {}
    values = dict(value) if isinstance(value, dict) else value
    if isinstance(values, dict):
        for wire, (attr, kind, repeated) in ELEMENT_METADATA.items():
            if wire in values:
                result[attr] = (many if repeated else nested)(
                    kind, values.pop(wire), path + "/" + wire
                )
    return values, result


def encode_element_metadata(value, path):
    from .datatypes import encode_leaf

    result = {}
    for wire, (attr, kind, repeated) in ELEMENT_METADATA.items():
        if attr in value:
            entries = value[attr] if repeated else [value[attr]]
            result[wire] = [
                encode_leaf(Node(kind, "", "", synthetic=True), item, path + "/" + wire)
                for item in entries
            ]
    return result


def decode_structure(kind, p, path):
    from .datatypes import _check_keys, _string

    if kind == "FEEDER_AUDIT":
        mapping = {
            "originating_system_item_id": (
                "originating_system_item_ids",
                "DV_IDENTIFIER",
                True,
            ),
            "feeder_system_item_id": ("feeder_system_item_ids", "DV_IDENTIFIER", True),
            "original_content": ("original_content", "DV_PARSABLE", False),
            "original_content_multimedia": ("original_content", "DV_MULTIMEDIA", False),
            "originating_system_audit": (
                "originating_system_audit",
                "FEEDER_AUDIT_DETAILS",
                False,
            ),
            "feeder_system_audit": (
                "feeder_system_audit",
                "FEEDER_AUDIT_DETAILS",
                False,
            ),
        }
        _check_keys(p, mapping, path)
        if "original_content" in p and "original_content_multimedia" in p:
            raise SimplifiedFormatError(
                path, "Supply exactly one original content representation"
            )
        if "originating_system_audit" not in p:
            raise SimplifiedFormatError(
                path + "/originating_system_audit",
                "Originating system audit is required",
            )
        return {
            target: (many if repeat else nested)(subtype, p[wire], path + "/" + wire)
            for wire, (target, subtype, repeat) in mapping.items()
            if wire in p
        }
    if kind == "FEEDER_AUDIT_DETAILS":
        _check_keys(
            p,
            {"system_id", "version_id", "time", "subject", "provider", "location"},
            path,
        )
        result = {"system_id": _string(p.get("system_id"), path + "/|system_id")}
        if "version_id" in p:
            result["version_id"] = _string(p["version_id"], path + "/|version_id")
        for key, subtype in [
            ("time", "DV_DATE_TIME"),
            ("subject", "PARTY_PROXY"),
            ("provider", "PARTY_IDENTIFIED"),
            ("location", "PARTY_IDENTIFIED"),
        ]:
            if key in p:
                result[key] = nested(subtype, p[key], path + "/" + key)
        return result
    if kind == "INSTRUCTION_DETAILS":
        _check_keys(p, {"path", "composition_uid", "activity_id"}, path)
        return {
            "_type": kind,
            "instruction_id": {
                "_type": "LOCATABLE_REF",
                "id": {
                    "_type": "OBJECT_VERSION_ID",
                    "value": _string(
                        p.get("composition_uid"), path + "/|composition_uid"
                    ),
                },
                "namespace": "local",
                "type": "COMPOSITION",
                "path": _string(p.get("path"), path + "/|path"),
            },
            "activity_id": _string(p.get("activity_id"), path + "/|activity_id"),
        }
    raise SimplifiedFormatError(path, "Unsupported structure")


def encode_structure(node, value, path):
    from .datatypes import encode_leaf

    kind = node.rm_type

    def child(subtype, item, wire):
        return encode_leaf(
            Node(subtype, "", "", synthetic=True), item, path + "/" + wire
        )

    if kind == "FEEDER_AUDIT":
        mapping = {
            "originating_system_item_ids": (
                "originating_system_item_id",
                "DV_IDENTIFIER",
                True,
            ),
            "feeder_system_item_ids": ("feeder_system_item_id", "DV_IDENTIFIER", True),
            "originating_system_audit": (
                "originating_system_audit",
                "FEEDER_AUDIT_DETAILS",
                False,
            ),
            "feeder_system_audit": (
                "feeder_system_audit",
                "FEEDER_AUDIT_DETAILS",
                False,
            ),
        }
        if set(value) - set(mapping) - {"_type", "original_content"}:
            return {"|raw": deepcopy(value)}
        result = {}
        for key, (wire, subtype, repeated) in mapping.items():
            if key in value:
                entries = value[key] if repeated else [value[key]]
                result[wire] = [child(subtype, item, wire) for item in entries]
        if "original_content" in value:
            item = value["original_content"]
            subtype = item.get("_type")
            wire = (
                "original_content_multimedia"
                if subtype == "DV_MULTIMEDIA"
                else "original_content"
            )
            result[wire] = [child(subtype, item, wire)]
        return result
    if kind == "FEEDER_AUDIT_DETAILS":
        if set(value) - {
            "_type",
            "system_id",
            "version_id",
            "time",
            "subject",
            "provider",
            "location",
        }:
            return {"|raw": deepcopy(value)}
        result = {"|system_id": value["system_id"]}
        if "version_id" in value:
            result["|version_id"] = value["version_id"]
        if "time" in value:
            if set(value["time"]) - {"_type", "value"}:
                return {"|raw": deepcopy(value)}
            result["|time"] = value["time"]["value"]
        for key, subtype in [
            ("subject", "PARTY_PROXY"),
            ("provider", "PARTY_IDENTIFIED"),
            ("location", "PARTY_IDENTIFIED"),
        ]:
            if key in value:
                result[key] = [child(subtype, value[key], key)]
        return result
    if kind == "INSTRUCTION_DETAILS":
        ref = value.get("instruction_id", {})
        if (
            set(value) - {"_type", "instruction_id", "activity_id"}
            or set(ref) - {"_type", "id", "namespace", "type", "path"}
            or ref.get("namespace") != "local"
            or ref.get("type") != "COMPOSITION"
            or set(ref.get("id", {})) - {"_type", "value"}
        ):
            return {"|raw": deepcopy(value)}
        return {
            "|composition_uid": ref["id"]["value"],
            "|path": ref["path"],
            "|activity_id": value["activity_id"],
        }
    return {"|raw": deepcopy(value)}
