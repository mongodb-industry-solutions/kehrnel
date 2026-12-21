from ..ehr.repository import ensure_ehr_identity_indexes
from kehrnel.engine.domains.openehr.temporal import to_bson
from ..inline_tags import write_inline_tags
from kehrnel.api.bridge.app.core.scoped_database import collection_name
from motor.motor_asyncio import AsyncIOMotorDatabase
from pymongo.errors import PyMongoError
from fastapi import HTTPException
import logging
from kehrnel.api.bridge.app.core.config import settings

logger = logging.getLogger(__name__)

def _ehr_coll(db) -> str:
    return collection_name(db, 'ehr_collection', settings.EHR_COLL_NAME)


def _contrib_coll(db) -> str:
    return collection_name(db, 'contributions_collection', settings.EHR_CONTRIBUTIONS_COLL)


async def update_ehr_status_in_transaction(
    ehr_id: str,
    new_status_doc: dict,
    contribution_doc: dict,
    db: AsyncIOMotorDatabase,
    preceding_version_uid: str,
    inline_tags: dict | None = None,
):
    """
    Atomically updates the EHR document's status and pushes the new contribution ID.
    """
    await ensure_ehr_identity_indexes(db)
    async with await db.client.start_session() as session:
        async with session.start_transaction():
            try:
                ehr_update_criteria = {
                    "_id.value": ehr_id,
                    "ehr_status.uid.value": preceding_version_uid,
                }

                ehr_update_doc = {
                    "$set": {"ehr_status": to_bson(new_status_doc)},
                    "$push": {
                        "contributions": {  # Push an ObjectRef
                            "id": {"value": contribution_doc["_id"]},
                            "namespace": "local",
                            "type": "CONTRIBUTION",
                        }
                    },
                }

                # 1. Insert the new contribution document
                await db[_contrib_coll(db)].insert_one(
                    to_bson(contribution_doc), session=session
                )

                # 2. Update the main EHR document
                result = await db[_ehr_coll(db)].update_one(
                    ehr_update_criteria, ehr_update_doc, session=session
                )
                if result.matched_count != 1:
                    raise HTTPException(
                        412, "EHR_STATUS has changed; retrieve the current version"
                    )
                await write_inline_tags(
                    db,
                    _contrib_coll(db),
                    ehr_id,
                    "EHR_STATUS",
                    new_status_doc["uid"]["value"],
                    inline_tags,
                    session=session,
                )
            except PyMongoError as e:
                if getattr(e, "code", None) == 11000:
                    raise HTTPException(
                        409, "An EHR with this subject already exists"
                    ) from e
                if getattr(e, "code", None) == 112:
                    raise HTTPException(
                        412, "EHR_STATUS has changed; retrieve the current version"
                    ) from e
                logger.error(f"EHR status update transaction failed: {e}")
                raise
