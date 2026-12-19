"""Atomic REST contributions containing canonical COMPOSITION, EHR_STATUS and FOLDER versions."""

from ..ehr.repository import ensure_ehr_identity_indexes
from kehrnel.engine.domains.openehr.temporal import milliseconds
from ..versioning import latest_contribution
from kehrnel.engine.domains.openehr.temporal import to_bson


from copy import deepcopy
from datetime import datetime, timezone
import re
from uuid import uuid4

from fastapi import HTTPException
from pydantic import BaseModel, ConfigDict, Field
from pymongo.errors import DuplicateKeyError, OperationFailure

from kehrnel.api.domains.openehr.identity import system_id
from kehrnel.api.domains.openehr.composition.models import CompositionCreate
from kehrnel.api.domains.openehr.composition.service import (
    _prepare_new_composition_artifacts,
)
from kehrnel.api.domains.openehr.ehr_status.models import EHRStatus
from kehrnel.api.domains.openehr.directory.models import Folder

CHANGE_CODES = {
    "249": "creation",
    "250": "amendment",
    "251": "modification",
    "252": "synthesis",
    "523": "deleted",
}


class NewContribution(BaseModel):
    model_config = ConfigDict(extra="forbid")
    uid: dict | None = None
    audit: dict
    versions: list[dict] = Field(min_length=1, max_length=100)


def code(value, allowed, field):
    defining = value.get("defining_code", {}) if isinstance(value, dict) else {}
    result = defining.get("code_string")
    if (
        defining.get("terminology_id", {}).get("value") != "openehr"
        or result not in allowed
    ):
        raise HTTPException(
            400, f"{field} must use a supported openEHR terminology code"
        )
    return result


def audit_details(value, now):
    if not isinstance(value, dict):
        raise HTTPException(400, "commit_audit must be an AUDIT_DETAILS object")
    if value.get("description") is not None and not isinstance(
        value["description"], (str, dict)
    ):
        raise HTTPException(400, "Audit description must be DV_TEXT")
    change = code(value.get("change_type"), CHANGE_CODES, "change_type")
    committer = value.get("committer")
    if not isinstance(committer, dict) or committer.get("_type") not in {
        "PARTY_IDENTIFIED",
        "PARTY_SELF",
        "PARTY_RELATED",
    }:
        raise HTTPException(400, "An audit committer PARTY_PROXY is required")
    if value.get("system_id") and value["system_id"] != system_id():
        raise HTTPException(400, "Audit system_id does not match the committing server")
    return {
        "system_id": system_id(),
        "time_committed": now,
        "change_type": CHANGE_CODES[change],
        "committer_name": committer.get("name", "System"),
        "committer": deepcopy(committer),
        "description": deepcopy(value.get("description")),
    }


def reference(uid, kind):
    return {
        "id": {
            "value": uid,
            "_type": "OBJECT_VERSION_ID" if "::" in uid else "HIER_OBJECT_ID",
        },
        "namespace": "local",
        "type": kind,
    }


async def commit_contribution(ehr_id, payload, db, config, flattener):
    from ..validation import validate_rm

    validate_rm(
        payload.model_dump(exclude_none=True), "NewContribution", status_code=400
    )
    now = milliseconds(datetime.now(timezone.utc))
    now = now.replace(microsecond=(now.microsecond // 1000) * 1000)
    uid = (payload.uid or {}).get("value") or str(uuid4())
    if not isinstance(uid, str) or not uid or "::" in uid:
        raise HTTPException(400, "Contribution uid must be a base object identifier")
    audit = audit_details(payload.audit, now)
    prepared = []
    touched = set()
    # Validate and flatten every member before beginning any clinical write.
    for version in payload.versions:
        if set(version) - {
            "preceding_version_uid",
            "lifecycle_state",
            "data",
            "commit_audit",
            "_type",
            "signature",
            "attestations",
        }:
            raise HTTPException(
                400,
                "Unsupported UPDATE_VERSION field",
            )
        lifecycle = code(
            version.get("lifecycle_state"), {"532", "553", "523"}, "lifecycle_state"
        )
        version_audit = audit_details(version.get("commit_audit") or {}, now)
        data = deepcopy(version.get("data"))
        if not isinstance(data, dict) or data.get("_type") not in {
            "COMPOSITION",
            "EHR_STATUS",
            "FOLDER",
        }:
            raise HTTPException(
                400,
                "Contribution data must be a canonical COMPOSITION, EHR_STATUS or FOLDER",
            )
        kind = data["_type"]
        prior_id = version.get("preceding_version_uid") or {}
        if not isinstance(prior_id, dict):
            raise HTTPException(
                400, "preceding_version_uid must be an OBJECT_VERSION_ID"
            )
        prior = prior_id.get("value")
        deleting = lifecycle == "523"
        if deleting != (version_audit["change_type"] == "deleted"):
            raise HTTPException(
                400, "Deleted lifecycle_state and audit change_type must agree"
            )
        if version_audit["change_type"] == "creation":
            if prior:
                raise HTTPException(
                    400, "A created version cannot have preceding_version_uid"
                )
            base, number = str(uuid4()), 1
        else:
            if not isinstance(prior, str) or not re.fullmatch(
                r"[^:]+::[^:]+::[1-9][0-9]*", prior
            ):
                raise HTTPException(
                    400, "A changed version requires preceding_version_uid"
                )
            base, _, old_number = prior.split("::")
            number = int(old_number) + 1
        key = kind if kind in {"FOLDER", "EHR_STATUS"} else base
        if key in touched:
            raise HTTPException(
                400, "A contribution may change each versioned object only once"
            )
        touched.add(key)
        new_uid = f"{base}::{system_id()}::{number}"
        data_uid = data.get("uid") or {}
        if not isinstance(data_uid, dict):
            raise HTTPException(400, "Resource uid must be a UID_BASED_ID object")
        supplied_uid = data_uid.get("value")
        if prior and supplied_uid and supplied_uid.split("::")[0] != base:
            raise HTTPException(
                400, "Version data uid conflicts with preceding_version_uid"
            )
        data["uid"] = {"_type": "OBJECT_VERSION_ID", "value": new_uid}
        artifacts = None
        if not deleting:
            if kind == "COMPOSITION":
                from ..composition.serialization import canonicalize

                composition = await canonicalize(data, db=db)
                artifacts = await _prepare_new_composition_artifacts(
                    ehr_id,
                    composition,
                    flattener,
                    new_uid,
                    str(number),
                    now,
                    version_audit["committer_name"],
                    version_audit["change_type"],
                )
            elif kind == "EHR_STATUS":
                data = EHRStatus.model_validate(data).model_dump(
                    by_alias=True, exclude_none=True
                )
            else:
                data = Folder.model_validate(data).model_dump(
                    by_alias=True, exclude_none=True
                )
        elif kind == "EHR_STATUS":
            raise HTTPException(400, "EHR_STATUS cannot be deleted")
        stored = (
            deepcopy(data)
            if kind != "COMPOSITION"
            else {
                "_type": kind,
                "uid": data["uid"],
                "template_id": data.get("archetype_details", {})
                .get("template_id", {})
                .get("value"),
            }
        )
        if deleting:
            stored["_type"] = "DELETED"
            stored["target_type"] = kind
        stored.update(
            preceding_version_uid=prior,
            lifecycle_state=deepcopy(version["lifecycle_state"]),
            commit_audit=version_audit,
        )
        if "signature" in version:
            stored["signature"] = version["signature"]
        if "attestations" in version:
            stored["attestations"] = [
                {
                    **deepcopy(attestation),
                    **audit_details(attestation, now),
                    "_type": "ATTESTATION",
                }
                for attestation in version["attestations"]
            ]
        prepared.append((kind, prior, new_uid, deleting, data, stored, artifacts))

    contribution = {
        "_id": uid,
        "ehr_id": ehr_id,
        "audit": audit,
        "versions": [item[5] for item in prepared],
    }
    if any(item[0] == "EHR_STATUS" for item in prepared):
        await ensure_ehr_identity_indexes(db)
    try:
        async with await db.client.start_session() as session:
            async with session.start_transaction():
                ehr = await db[config.ehr].find_one(
                    {"_id.value": ehr_id}, session=session
                )
                if not ehr:
                    raise HTTPException(404, "EHR not found")
                # RM explicitly permits changing EHR_STATUS to reopen an EHR.
                # A mixed contribution cannot use that exception to write content
                # while the EHR was inactive at the beginning of the transaction.
                if not ehr.get("ehr_status", {}).get("is_modifiable", True) and any(
                    item[0] != "EHR_STATUS" for item in prepared
                ):
                    raise HTTPException(409, "EHR is not modifiable")
                for kind, prior, new_uid, deleting, data, stored, artifacts in prepared:
                    if kind == "COMPOSITION" and prior:
                        base = prior.split("::")[0]
                        latest = await latest_contribution(
                            db,
                            config.contributions,
                            base,
                            ehr_id=ehr_id,
                            session=session,
                        )
                        head = (
                            next(
                                (
                                    v
                                    for v in latest["versions"]
                                    if v.get("uid", {}).get("value", "").split("::")[0]
                                    == base
                                ),
                                None,
                            )
                            if latest
                            else None
                        )
                        if not head:
                            raise HTTPException(
                                404,
                                "Preceding composition version not found in this EHR",
                            )
                        if (
                            head["uid"]["value"] != prior
                            or head.get("_type") == "DELETED"
                        ):
                            raise HTTPException(
                                409,
                                "Preceding composition version is no longer current",
                            )
                    elif kind in {"EHR_STATUS", "FOLDER"}:
                        current = (
                            ehr.get("ehr_status", {}).get("uid", {})
                            if kind == "EHR_STATUS"
                            else (ehr.get("directory") or {}).get("id", {})
                        ).get("value")
                        if current != prior:
                            raise HTTPException(
                                409, "Preceding resource version is no longer current"
                            )
                    if kind == "COMPOSITION":
                        if prior:
                            await db[config.flatten_compositions].delete_one(
                                {"_id": prior}, session=session
                            )
                            if config.search_compositions:
                                if config.merge_search_docs:
                                    await db[config.search_compositions].update_one(
                                        {"_id": ehr_id},
                                        {"$pull": {"comps": {"comp_id": prior}}},
                                        session=session,
                                    )
                                else:
                                    await db[config.search_compositions].delete_one(
                                        {"_id": prior}, session=session
                                    )
                        if not deleting:
                            document = artifacts["composition"].model_dump(
                                by_alias=True
                            )
                            document["ehr_id"] = ehr_id
                            await db[config.compositions].insert_one(
                                to_bson(document), session=session
                            )
                            flat = artifacts["flattened_base_doc"]
                            if flat:
                                flat["_id"] = new_uid
                                await db[config.flatten_compositions].insert_one(
                                    flat, session=session
                                )
                            search = artifacts["flattened_search_doc"]
                            if search and search.get(config.search_fields.nodes):
                                if config.merge_search_docs:
                                    part = {
                                        "comp_id": new_uid,
                                        "tid": search.get(
                                            config.search_fields.template_id
                                        ),
                                        config.search_fields.nodes: search[
                                            config.search_fields.nodes
                                        ],
                                    }
                                    await db[config.search_compositions].update_one(
                                        {"_id": ehr_id},
                                        {
                                            "$push": {"comps": part},
                                            "$setOnInsert": {"ehr_id": ehr_id},
                                        },
                                        upsert=True,
                                        session=session,
                                    )
                                else:
                                    search["_id"] = new_uid
                                    await db[config.search_compositions].insert_one(
                                        search, session=session
                                    )
                        if not deleting:
                            ehr.setdefault("compositions", []).append(
                                reference(new_uid, kind)
                            )
                    elif kind == "EHR_STATUS":
                        ehr["ehr_status"] = data
                    else:
                        ehr["directory"] = (
                            None if deleting else reference(new_uid, "FOLDER")
                        )
                contribution["_commit_order"] = len(ehr.get("contributions", []))
                ehr.setdefault("contributions", []).append(
                    reference(uid, "CONTRIBUTION")
                )
                await db[config.contributions].insert_one(
                    to_bson(contribution), session=session
                )
                await db[config.ehr].replace_one(
                    {"_id.value": ehr_id}, to_bson(ehr), session=session
                )
    except DuplicateKeyError as exc:
        raise HTTPException(
            409, "Contribution or version identifier already exists"
        ) from exc
    except OperationFailure as exc:
        if exc.has_error_label("TransientTransactionError"):
            raise HTTPException(
                409,
                "A concurrent change prevented this commit; retrieve the latest versions before retrying",
            ) from exc
        raise
    return contribution
