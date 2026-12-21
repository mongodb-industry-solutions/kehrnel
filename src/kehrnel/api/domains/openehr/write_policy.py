"""EHR write policy checks made within the transaction that modifies the EHR."""

from fastapi import HTTPException


async def require_modifiable(db, ehr_collection, ehr_id, *, session):
    ehr = await db[ehr_collection].find_one({"_id.value": ehr_id}, session=session)
    if ehr is None:
        raise HTTPException(404, "EHR not found")
    if ehr.get("ehr_status", {}).get("is_modifiable", True) is False:
        raise HTTPException(409, "EHR is not modifiable")
    return ehr
