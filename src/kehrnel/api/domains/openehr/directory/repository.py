from ..versioning import version_number_expression
from kehrnel.engine.domains.openehr.temporal import to_bson, from_bson
from fastapi import HTTPException
from ..write_policy import require_modifiable
from kehrnel.api.bridge.app.core.scoped_database import collection_name
# src/kehrnel/api/compatibility/v1/directory/repository.py

from motor.motor_asyncio import AsyncIOMotorDatabase
from pymongo.errors import PyMongoError
import logging
from datetime import datetime
from typing import Optional, Dict, Any, Tuple
from kehrnel.api.bridge.app.core.config import settings

logger = logging.getLogger(__name__)

def _ehr_coll(db) -> str:
    return collection_name(db, 'ehr_collection', settings.EHR_COLL_NAME)


def _contrib_coll(db) -> str:
    return collection_name(db, 'contributions_collection', settings.EHR_CONTRIBUTIONS_COLL)


async def update_ehr_and_insert_contribution_for_directory(
    ehr_id: str,
    directory_ref: dict,
    contribution_doc: dict,
    contribution_ref: dict,
    db: AsyncIOMotorDatabase,
    preceding_version_uid: str | None = None,
):

    """Updates the EHR with the directory and contribution references, and inserts
    the contribution document in a single atomic transaction

    Args:
        ehr_id: The ID of the EHR to update
        directory_ref: The ObjectRef dictionary for the new directory
        contribution_doc: The full Contribution document to insert
        contribution_ref: The ObjectRef dictionary for the new contribution
        db: The database session
    """

    async with await db.client.start_session() as session:
        async with session.start_transaction():
            try:
                ehr = await require_modifiable(
                    db, _ehr_coll(db), ehr_id, session=session
                )
                current = (ehr.get("directory") or {}).get("id", {}).get("value")
                if current != preceding_version_uid:
                    raise HTTPException(
                        412 if preceding_version_uid else 409,
                        "The directory has changed",
                    )
                # 1. Insert the new contribution document
                await db[_contrib_coll(db)].insert_one(
                    to_bson(
                        {
                            **contribution_doc,
                            "_commit_order": len(ehr.get("contributions", [])),
                        }
                    ),
                    session=session,
                )

                # 2. Update the EHR document
                result = await db[_ehr_coll(db)].update_one(
                    {
                        "_id.value": ehr_id
                    },
                    {
                        "$set": {
                            "directory": directory_ref
                        },
                        "$push": {
                            "contributions": contribution_ref
                        }
                    },
                    session=session,
                )

                if result.matched_count == 0:
                    await session.abort_transaction()
                    raise PyMongoError(f"Failed to find EHR with id {ehr_id} during transaction.")

            except PyMongoError as e:
                if getattr(e, "code", None) == 112:
                    raise HTTPException(
                        412 if preceding_version_uid else 409,
                        "The directory has changed",
                    ) from e
                logger.error(f"Directory creation transaction failed: {e}")
                # The transaction is automatically aborted on exception
                raise


async def find_folder_in_contribution_by_uid(
    ehr_id: str, version_uid: str, db: AsyncIOMotorDatabase
) -> Optional[Tuple[Dict[str, Any], Optional[datetime]]]:
    """
    Finds the contribution containing a specific FOLDER version for a given EHR
    and returns the FOLDER.

    Args:
        ehr_id: The ID of the EHR to search within.
        version_uid: The full version UID of the FOLDER.
        db: The database session.

    Returns:
        The dictionary of the FOLDER object if found, otherwise None.
    """

    contribution = await db[_contrib_coll(db)].find_one(
        {"ehr_id": ehr_id, "versions.uid.value": version_uid}
    )

    if not contribution:
        return None

    time_committed = contribution.get("audit", {}).get("time_committed")

    # Iterate through the versions in the contribution to find the matching FOLDER
    for version in contribution.get("versions", []):
        if (
            version.get("_type") == "FOLDER" or version.get("target_type") == "FOLDER"
        ) and version.get("uid", {}).get("value") == version_uid:
            return from_bson(version), time_committed

    return None


async def find_folder_in_contribution_at_time(
    ehr_id: str, timestamp: datetime, db: AsyncIOMotorDatabase
) -> Optional[Tuple[Dict[str, Any], Optional[datetime]]]:
    """
    Finds the latest FOLDER version for an EHR at or before a specific time

    Args:
        ehr_id: The ID of the EHR
        timestamp: The time to find the version at.
        db: The database session.

    Returns:
        The dictionary of the FOLDER object if found, otherwise None
    """
    pipeline = [
        # 1. Find all contributions for the given EHR.
        {"$match": {"ehr_id": ehr_id}},
        # 2. Deconstruct the 'versions' array to process each version individually.
        {"$unwind": "$versions"},
        # 3. Filter to keep only the documents that are FOLDERs.
        {
            "$match": {
                "$or": [
                    {"versions._type": "FOLDER"},
                    {"versions._type": "DELETED", "versions.target_type": "FOLDER"},
                ]
            }
        },
        # 4. Now, filter these FOLDER versions by the commit time.
        {"$match": {"audit.time_committed": {"$lte": timestamp}}},
        # Use the trunk version to break BSON millisecond commit-time ties.
        {"$set": {"__version_order": version_number_expression("$versions.uid.value")}},
        {
            "$sort": {
                "audit.time_committed": -1,
                "_commit_order": -1,
                "__version_order": -1,
            }
        },
        # 6. Limit to only the single latest version.
        {"$limit": 1},
        # 7. Return the folder together with the contribution commit time so headers can reflect the stored version.
        {
            "$project": {
                "_id": 0,
                "folder": "$versions",
                "time_committed": "$audit.time_committed",
            }
        },
    ]

    cursor = db[_contrib_coll(db)].aggregate(pipeline)
    result = await cursor.to_list(length=1)

    if not result:
        return None

    return from_bson(result[0].get("folder")), result[0].get("time_committed")


async def delete_directory_and_insert_contribution(
    ehr_id: str,
    contribution_doc: dict,
    contribution_ref: dict,
    db: AsyncIOMotorDatabase,
    preceding_version_uid: str | None = None,
):
    """
    Sets the EHR directory to null and inserts a deletion contribution in a transaction.

    Args:
        ehr_id: The ID of the EHR to update.
        contribution_doc: The full "deletion" Contribution document.
        contribution_ref: The ObjectRef for the new contribution.
        db: The database session.
    """
    async with await db.client.start_session() as session:
        async with session.start_transaction():
            try:
                ehr = await require_modifiable(
                    db, _ehr_coll(db), ehr_id, session=session
                )
                current = (ehr.get("directory") or {}).get("id", {}).get("value")
                if current != preceding_version_uid:
                    raise HTTPException(
                        412 if preceding_version_uid else 409,
                        "The directory has changed",
                    )
                # 1. Insert the new "deletion" contribution document
                await db[_contrib_coll(db)].insert_one(
                    to_bson(
                        {
                            **contribution_doc,
                            "_commit_order": len(ehr.get("contributions", [])),
                        }
                    ),
                    session=session,
                )

                # 2. Update the EHR document to remove the directory
                result = await db[_ehr_coll(db)].update_one(
                    {"_id.value": ehr_id},
                    {
                        "$set": {"directory": None},
                        "$push": {"contributions": contribution_ref}
                    },
                    session=session,
                )

                if result.matched_count == 0:
                    await session.abort_transaction()
                    raise PyMongoError(f"Failed to find EHR with id {ehr_id} during transaction.")

            except PyMongoError as e:
                if getattr(e, "code", None) == 112:
                    raise HTTPException(412, "The directory has changed") from e
                logger.error(f"Directory deletion transaction failed: {e}")
                raise
