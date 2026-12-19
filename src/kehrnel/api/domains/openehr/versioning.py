"""Order trunk versions independently of BSON millisecond timestamp ties."""

import re


def version_number_expression(uid):
    return {
        "$convert": {
            "input": {"$arrayElemAt": [{"$split": [uid, "::"]}, 2]},
            "to": "long",
            "onError": 0,
            "onNull": 0,
        }
    }


async def latest_contribution(
    db, collection, base, *, ehr_id=None, timestamp=None, session=None
):
    where = {"versions.uid.value": {"$regex": "^" + re.escape(base) + "::"}}
    if ehr_id is not None:
        where["ehr_id"] = ehr_id
    if timestamp is not None:
        where["audit.time_committed"] = {"$lte": timestamp}
    pipeline = [
        {"$match": where},
        {
            "$set": {
                "__version_order": {
                    "$max": {
                        "$map": {
                            "input": {
                                "$filter": {
                                    "input": "$versions",
                                    "as": "v",
                                    "cond": {
                                        "$eq": [
                                            {
                                                "$arrayElemAt": [
                                                    {"$split": ["$$v.uid.value", "::"]},
                                                    0,
                                                ]
                                            },
                                            base,
                                        ]
                                    },
                                }
                            },
                            "as": "v",
                            "in": version_number_expression("$$v.uid.value"),
                        }
                    }
                }
            }
        },
        {"$sort": {"__version_order": -1}},
        {"$limit": 1},
        {"$unset": "__version_order"},
    ]
    documents = (
        await db[collection].aggregate(pipeline, session=session).to_list(length=1)
    )
    return documents[0] if documents else None


def contribution_version_number(document, base):
    return max(
        (
            int(v["uid"]["value"].rsplit("::", 1)[-1])
            for v in document.get("versions", [])
            if v.get("uid", {}).get("value", "").startswith(base + "::")
        ),
        default=0,
    )
