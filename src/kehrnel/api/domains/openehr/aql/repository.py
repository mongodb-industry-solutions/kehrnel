from kehrnel.engine.domains.openehr.temporal import milliseconds
from kehrnel.api.bridge.app.core.scoped_database import collection_name as scoped_collection_name
# src/kehrnel/api/compatibility/v1/aql/repository.py

from motor.motor_asyncio import AsyncIOMotorDatabase
from pymongo.errors import PyMongoError
import logging
import os
from typing import Dict, Any, Optional, List
from datetime import datetime, timezone
from kehrnel.api.bridge.app.core.config import settings

logger = logging.getLogger(__name__)

STORED_QUERY_COLL_NAME = "stored_queries"


def _max_query_results() -> int:
    try:
        return max(1, int(os.getenv("KEHRNEL_MAX_QUERY_RESULTS", "1000")))
    except Exception:
        return 1000


def _max_query_time_ms() -> int:
    try:
        return max(100, int(os.getenv("KEHRNEL_MAX_QUERY_TIME_MS", "15000")))
    except Exception:
        return 15000


def _max_stored_query_list() -> int:
    try:
        return max(1, int(os.getenv("KEHRNEL_MAX_STORED_QUERY_LIST", "500")))
    except Exception:
        return 500


def _ehr_coll(db) -> str:
    return scoped_collection_name(db, 'ehr_collection', settings.EHR_COLL_NAME)


def _composition_coll(db) -> str:
    return scoped_collection_name(db, 'canonical_collection', settings.COMPOSITIONS_COLL_NAME)


def _flatten_coll(db) -> str:
    return scoped_collection_name(db, 'flat_collection', settings.FLAT_COMPOSITIONS_COLL_NAME)


def _codes_coll(db) -> str:
    return scoped_collection_name(db, 'codes_collection', settings.search_config.codes_collection)


async def detect_collection_format(
    db: AsyncIOMotorDatabase,
    collection_name: str | None = None,
) -> str:
    """
    Detects which collection format to use by checking for data structure.
    Returns either 'shortened' or 'full' based on the format found.
    """
    try:
        sample = await db[collection_name or _flatten_coll(db)].find_one({})
        if sample and "cn" in sample:
            first = sample["cn"][0] if sample["cn"] else {}
            path = str(first.get("p", ""))
            return "shortened" if len(path) < 20 and not path.startswith("at") else "full"
        if sample and "data" in sample:
            return "shortened"
        return "full"
    except PyMongoError:
        logger.info("Collection format detection failed; defaulting to full")
        return "full"


async def execute_aql_query(
    pipeline: List[Dict[str, Any]],
    db: AsyncIOMotorDatabase,
    collection_format: str = None,
    use_search_collection: bool = False,
    max_results: int | None = None,
    collection_name: str | None = None,
) -> List[Dict[str, Any]]:
    """
    Executes a MongoDB aggregation pipeline against the appropriate compositions collection.

    Args:
        pipeline: MongoDB aggregation pipeline
        db: Database connection
        collection_format: Format detection result (for backward compatibility)
        use_search_collection: If True, use search collection; if False, use standard collection
    """
    try:
        if collection_name:
            logger.info("Executing AQL query against request-scoped collection: %s", collection_name)
        elif use_search_collection:
            # Use search collection for Atlas Search queries
            from kehrnel.api.bridge.app.core.config import settings
            collection_name = scoped_collection_name(db, 'search_collection', settings.search_config.search_collection)
            logger.info(f"Executing search query against collection: {collection_name}")
        else:
            # Use standard collection selection logic
            # Auto-detect format if not specified
            if collection_format is None:
                collection_format = await detect_collection_format(db)

            collection_name = _flatten_coll(db)

        safe_max_results = min(max_results or _max_query_results(), _max_query_results())
        cursor = db[collection_name].aggregate(pipeline, maxTimeMS=_max_query_time_ms())
        doc_result = await cursor.to_list(length=safe_max_results)
        return doc_result
    except PyMongoError as e:
        logger.error(f"AQL query execution failed in repository: {e}")
        raise e


async def save_stored_query(name: str, aql_query: str, db: AsyncIOMotorDatabase) -> None:
    query_doc = {
        "query": aql_query,
        "created_timestamp": milliseconds(datetime.now(timezone.utc)),
    }
    try:
        await db[STORED_QUERY_COLL_NAME].update_one({"_id": name}, {"$set": query_doc, "$setOnInsert": {"_id": name}}, upsert=True)
    except PyMongoError as e:
        raise e

async def find_stored_query_by_name(name: str, db: AsyncIOMotorDatabase) -> Optional[Dict[str, Any]]:
    try:
        return await db[STORED_QUERY_COLL_NAME].find_one({"_id": name})
    except PyMongoError as e:
        raise e

async def find_all_stored_queries(db: AsyncIOMotorDatabase) -> List[Dict[str, Any]]:
    try:
        return await db[STORED_QUERY_COLL_NAME].find({}).to_list(length=_max_stored_query_list())
    except PyMongoError as e:
        raise e

async def delete_stored_query_by_name(name: str, db: AsyncIOMotorDatabase) -> int:
    try:
        result = await db[STORED_QUERY_COLL_NAME].delete_one({"_id": name})
        return result.deleted_count
    except PyMongoError as e:
        raise e


async def find_latest_stored_query(name: str, version: str | None, db):
    """Resolve a released semantic version by numeric components, not text order."""
    import re
    parts=version.split(".") if version else []
    if parts and (len(parts)>3 or any(not re.fullmatch(r"0|[1-9][0-9]*", part) for part in parts)):
        return None
    prefix=re.escape(name)+"/"
    regex="^"+prefix+(re.escape(version)+r"\." if version else "")+r"[0-9]+"+(r"\.[0-9]+"*(2-len(parts)))+"$"
    # Full versions use an exact lookup in the caller. This path is for 0-2
    # supplied components, with matching release IDs of the form name/1.2.3.
    pipeline=[{"$match":{"_id":{"$regex":regex}}},
        {"$set":{"_version_parts":{"$split":[{"$arrayElemAt":[{"$split":["$_id","/"]},-1]},"."]}}},
        {"$set":{f"_v{i}":{"$convert":{"input":{"$arrayElemAt":["$_version_parts",i]},"to":"long","onError":-1,"onNull":-1}} for i in range(3)}},
        {"$sort":{"_v0":-1,"_v1":-1,"_v2":-1}}, {"$limit":1},
        {"$project":{"_version_parts":0,"_v0":0,"_v1":0,"_v2":0}}]
    rows=await db[STORED_QUERY_COLL_NAME].aggregate(pipeline,maxTimeMS=_max_query_time_ms()).to_list(1)
    return rows[0] if rows else None
