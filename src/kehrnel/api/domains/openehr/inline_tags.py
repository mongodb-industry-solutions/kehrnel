"""Inline ITEM_TAG headers, committed atomically with their resource version."""

import json
import re
from fastapi import HTTPException

HEADERS = ("openehr-item-tag", "openehr-version-item-tag")
PAIR = re.compile(
    r'\s*(key|value|target_path)\s*=\s*("(?:[^"\\\x00-\x1f]|\\["\\])*"|[^,;\s"]+)\s*'
)


def parse_tag_header(value):
    if not value.strip():
        return []
    tags, tag, offset = [], {}, 0
    while offset < len(value):
        match = PAIR.match(value, offset)
        if not match or match[1] in tag:
            raise HTTPException(400, "Invalid or duplicate inline ITEM_TAG attribute")
        raw = match[2]
        tag[match[1]] = json.loads(raw) if raw.startswith('"') else raw
        offset = match.end()
        separator = value[offset : offset + 1]
        if separator not in {"", ",", ";"}:
            raise HTTPException(400, "Invalid inline ITEM_TAG separator")
        if separator in {"", ";"}:
            if not tag.get("key"):
                raise HTTPException(400, "An inline ITEM_TAG requires a nonempty key")
            tags.append(tag)
            tag = {}
        offset += bool(separator)
        if separator and not value[offset:].strip():
            raise HTTPException(400, "Incomplete inline ITEM_TAG header")
    keys = [(t["key"], t.get("target_path", "")) for t in tags]
    if len(set(keys)) != len(keys):
        raise HTTPException(400, "ITEM_TAG key and target_path pairs must be unique")
    return tags


def read_inline_tags(request):
    return {
        name: parse_tag_header(request.headers[name])
        for name in HEADERS
        if name in request.headers
    }


def format_tag_header(tags):
    return "; ".join(
        ",".join(
            key + "=" + json.dumps(value, ensure_ascii=True)
            for key, value in tag.items()
        )
        for tag in tags
    )


async def write_inline_tags(db, contributions, ehr_id, kind, uid, values, *, session):
    for header, tags in (values or {}).items():
        target = uid.split("::")[0] if header == HEADERS[0] else uid
        identity = json.dumps([ehr_id, kind, target], separators=(",", ":"))
        await db[contributions + "_item_tags"].replace_one(
            {"_id": identity},
            {
                "_id": identity,
                "ehr_id": ehr_id,
                "kind": kind,
                "uid": target,
                "tags": tags,
            },
            upsert=True,
            session=session,
        )


async def response_tag_headers(db, contributions, ehr_id, kind, uid):
    headers = {}
    for header, target in zip(HEADERS, (uid.split("::")[0], uid)):
        identity = json.dumps([ehr_id, kind, target], separators=(",", ":"))
        document = await db[contributions + "_item_tags"].find_one({"_id": identity})
        if document is not None:
            headers[header] = format_tag_header(document.get("tags", []))
    return headers
