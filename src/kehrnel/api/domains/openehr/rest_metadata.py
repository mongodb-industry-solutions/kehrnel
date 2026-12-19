"""Wire representations for the legacy storage metadata models.

Canonical clinical payloads are deliberately left untouched.
"""

from copy import deepcopy
from datetime import timezone
from dateutil.parser import isoparse

CHANGE_CODES = {
    "creation": "249",
    "amendment": "250",
    "modification": "251",
    "synthesis": "252",
    "deleted": "523",
}


def identifier(value, kind="HIER_OBJECT_ID"):
    if not isinstance(value, dict):
        return {"_type": kind, "value": value}
    return {
        "_type": value.get("_type") or value.get("type") or kind,
        "value": value["value"],
    }


def audit(value):
    result = deepcopy(value)
    result.pop("committer_name", None)
    result["committer"] = value.get("committer") or {
        "_type": "PARTY_IDENTIFIED",
        "name": value.get("committer_name", "System"),
    }
    if not isinstance(result.get("time_committed"), dict):
        result["time_committed"] = {
            "_type": "DV_DATE_TIME",
            "value": result["time_committed"],
        }
    timestamp = result["time_committed"].get("value")
    if isinstance(timestamp, str):
        parsed = isoparse(timestamp)
        if parsed.tzinfo is None:
            parsed = parsed.replace(tzinfo=timezone.utc)
        result["time_committed"]["value"] = parsed.astimezone(timezone.utc).isoformat(
            timespec="milliseconds"
        )
    change = result.get("change_type")
    if isinstance(change, str):
        result["change_type"] = {
            "_type": "DV_CODED_TEXT",
            "value": change,
            "defining_code": {
                "terminology_id": {"value": "openehr"},
                "code_string": CHANGE_CODES[change],
            },
        }
    if isinstance(result.get("description"), str):
        result["description"] = {"_type": "DV_TEXT", "value": result["description"]}
    return {key: item for key, item in result.items() if item is not None}


def canonical_metadata(value):
    if not isinstance(value, dict):
        return value
    result = deepcopy(value)
    kind = result.get("_type", result.get("type"))
    if kind in {
        "ORIGINAL_VERSION",
        "VERSIONED_COMPOSITION",
        "VERSIONED_EHR_STATUS",
        "EHR_STATUS",
    }:
        result.pop("type", None)
        result["_type"] = kind
    for old, new in (
        ("ownerId", "owner_id"),
        ("timeCreated", "time_created"),
        ("precedingVersionUid", "preceding_version_uid"),
        ("commitAudit", "commit_audit"),
    ):
        if old in result:
            result[new] = result.pop(old)
    if "uid" in result:
        result["uid"] = identifier(
            result["uid"],
            (
                "OBJECT_VERSION_ID"
                if kind in {"ORIGINAL_VERSION", "EHR_STATUS"}
                else "HIER_OBJECT_ID"
            ),
        )
    if "ehr_id" in result and "system_id" in result:
        result["ehr_id"] = identifier(result["ehr_id"])
        result["system_id"] = identifier(result["system_id"])
        for field in ("ehr_status", "ehr_access", "directory"):
            ref = result.get(field)
            if ref:
                ref["id"] = identifier(ref["id"], "OBJECT_VERSION_ID")
            else:
                result.pop(field, None)
        for field in ("contributions", "compositions"):
            for ref in result.get(field, []):
                ref["id"] = identifier(ref["id"])
    if result.get("owner_id"):
        result["owner_id"]["id"] = identifier(result["owner_id"]["id"])
    if kind == "ORIGINAL_VERSION":
        result["commit_audit"] = audit(result["commit_audit"])
        if result.get("contribution"):
            result["contribution"]["id"] = identifier(result["contribution"]["id"])
        if result.get("attestations") is not None:
            result["attestations"] = [audit(item) for item in result["attestations"]]
        else:
            result.pop("attestations", None)
        if result.get("signature") is None:
            result.pop("signature", None)
        if result.get("preceding_version_uid"):
            result["preceding_version_uid"] = identifier(
                result["preceding_version_uid"], "OBJECT_VERSION_ID"
            )
        else:
            result.pop("preceding_version_uid", None)
    if kind == "EHR_STATUS" and isinstance(result.get("subject"), dict):
        subject = result["subject"]
        if "type" in subject:
            subject["_type"] = subject.pop("type")
        result["subject"] = {k: v for k, v in subject.items() if v is not None}
        if subject.get("external_ref"):
            ref = result["subject"]["external_ref"]
            if "id" in ref and "_type" not in ref["id"]:
                ref["id"] = identifier(ref["id"])
        result["name"].setdefault(
            "_type", "DV_CODED_TEXT" if "defining_code" in result["name"] else "DV_TEXT"
        )
        result = {k: v for k, v in result.items() if v is not None}
    if "items" in result and all(
        isinstance(item, dict) and ("versionId" in item or "version_id" in item)
        for item in result["items"]
    ):
        result["items"] = [
            {
                "version_id": identifier(
                    item.get("versionId", item.get("version_id")), "OBJECT_VERSION_ID"
                ),
                "audits": [audit(item["audit"])],
            }
            for item in result["items"]
        ]
    if "versions" in result and "audit" in result:
        result = {
            "uid": identifier(
                result.get("uid") or result.get("id") or result.get("_id")
            ),
            "versions": [
                {
                    "id": identifier(version["uid"], "OBJECT_VERSION_ID"),
                    "namespace": "local",
                    "type": version.get("target_type")
                    or (
                        "COMPOSITION"
                        if version.get("_type") == "DELETED"
                        else version.get("_type", "COMPOSITION")
                    ),
                }
                for version in result["versions"]
            ],
            "audit": audit(result["audit"]),
        }
    return result
