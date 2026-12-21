"""ITEM_TAG operations, scoped to an EHR and either an object or one version."""

import json

from fastapi import APIRouter, Body, Depends, HTTPException, Request, Response
from pydantic import BaseModel, ConfigDict, Field

from kehrnel.api.bridge.app.core.database import get_mongodb_ehr_db
from .composition.dependencies import get_composition_config
from .rest import ResourceRoute

router = APIRouter(route_class=ResourceRoute, tags=["ITEM_TAG"])


class UpdateItemTag(BaseModel):
    model_config = ConfigDict(extra="forbid")
    key: str = Field(min_length=1)
    value: str | None = None
    target_path: str | None = None


def collection(db, config):
    return db[config.contributions + "_item_tags"]


def identity(ehr_id, kind, uid):
    return json.dumps([ehr_id, kind, uid], separators=(",", ":"))


async def validate_target(db, config, ehr_id, kind, uid):
    ehr = await db[config.ehr].find_one({"_id.value": ehr_id})
    if not ehr:
        raise HTTPException(404, "EHR not found")
    base = uid.split("::")[0]
    if kind == "COMPOSITION":
        from .composition.service import retrieve_composition

        await retrieve_composition(ehr_id, uid, db, config)
    else:
        current = ehr.get("ehr_status", {}).get("uid", {}).get("value", "")
        if current.split("::")[0] != base:
            raise HTTPException(404, "EHR_STATUS not found in this EHR")
        if "::" in uid and uid != current:
            found = await db[config.contributions].find_one(
                {"ehr_id": ehr_id, "versions.uid.value": uid}
            )
            if not found:
                raise HTTPException(404, "EHR_STATUS version not found")


def representation(ehr_id, kind, uid, tag):
    return {
        **tag,
        "target": {
            "id": {
                "_type": "OBJECT_VERSION_ID" if "::" in uid else "HIER_OBJECT_ID",
                "value": uid,
            },
            "namespace": "local",
            "type": kind,
        },
        "owner_id": {
            "id": {"_type": "HIER_OBJECT_ID", "value": ehr_id},
            "namespace": "local",
            "type": "EHR",
        },
    }


async def get_tags(ehr_id, kind, uid, db, config):
    await validate_target(db, config, ehr_id, kind, uid)
    doc = (
        await collection(db, config).find_one({"_id": identity(ehr_id, kind, uid)})
        or {}
    )
    return [representation(ehr_id, kind, uid, tag) for tag in doc.get("tags", [])]


async def put_tags(ehr_id, kind, uid, tags, db, config):
    await validate_target(db, config, ehr_id, kind, uid)
    values = [tag.model_dump(exclude_none=True) for tag in tags]
    keys = [(tag["key"], tag.get("target_path", "")) for tag in values]
    if len(set(keys)) != len(keys):
        raise HTTPException(
            400, "Tag key and target_path must be unique within the replacement list"
        )
    await collection(db, config).replace_one(
        {"_id": identity(ehr_id, kind, uid)},
        {
            "_id": identity(ehr_id, kind, uid),
            "ehr_id": ehr_id,
            "kind": kind,
            "uid": uid,
            "tags": values,
        },
        upsert=True,
    )
    return [representation(ehr_id, kind, uid, tag) for tag in values]


async def delete_tags(ehr_id, kind, uid, key, db, config):
    await validate_target(db, config, ehr_id, kind, uid)
    await collection(db, config).update_one(
        {"_id": identity(ehr_id, kind, uid)}, {"$pull": {"tags": {"key": key}}}
    )
    return Response(status_code=204)


@router.get("/ehr/{ehr_id}/tags")
async def ehr_tags(
    ehr_id: str,
    tag_key: str | None = None,
    tag_value: str | None = None,
    tag_target_path: str | None = None,
    db=Depends(get_mongodb_ehr_db),
    config=Depends(get_composition_config),
):
    if not await db[config.ehr].find_one({"_id.value": ehr_id}):
        raise HTTPException(404, "EHR not found")
    match = {
        "tags." + key: value
        for key, value in (
            ("key", tag_key),
            ("value", tag_value),
            ("target_path", tag_target_path),
        )
        if value is not None
    }
    pipeline = [{"$match": {"ehr_id": ehr_id}}, {"$unwind": "$tags"}]
    if match:
        pipeline.append({"$match": match})
    return [
        representation(ehr_id, doc["kind"], doc["uid"], doc["tags"])
        async for doc in collection(db, config).aggregate(pipeline)
    ]


def add_resource_routes(kind, resource):
    async def read(
        ehr_id: str,
        uid_based_id: str,
        db=Depends(get_mongodb_ehr_db),
        config=Depends(get_composition_config),
    ):
        return await get_tags(ehr_id, kind, uid_based_id, db, config)

    async def replace(
        ehr_id: str,
        uid_based_id: str,
        request: Request,
        tags: list[UpdateItemTag] = Body(...),
        db=Depends(get_mongodb_ehr_db),
        config=Depends(get_composition_config),
    ):
        result = await put_tags(ehr_id, kind, uid_based_id, tags, db, config)
        if request.headers.get("prefer", "return=minimal") == "return=minimal":
            return Response(status_code=204)
        return result

    async def delete(
        ehr_id: str,
        uid_based_id: str,
        key: str,
        db=Depends(get_mongodb_ehr_db),
        config=Depends(get_composition_config),
    ):
        return await delete_tags(ehr_id, kind, uid_based_id, key, db, config)

    path = f"/ehr/{{ehr_id}}/{resource}/{{uid_based_id}}/tags"
    for method, endpoint in (("GET", read), ("PUT", replace)):
        router.add_api_route(
            path, endpoint, methods=[method], name=f"{method.lower()}_{resource}_tags"
        )
    router.add_api_route(
        path + "/{key}",
        delete,
        methods=["DELETE"],
        status_code=204,
        name=f"delete_{resource}_tags",
    )


add_resource_routes("COMPOSITION", "composition")
add_resource_routes("EHR_STATUS", "ehr_status")
