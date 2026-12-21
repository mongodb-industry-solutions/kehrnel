from pydantic import BaseModel, Field
from datetime import datetime
from typing import Optional, List, Literal, Any, Dict

from kehrnel.api.bridge.app.core.models import AuditDetails

class HierObjectID(BaseModel):
    value: str
    type: Optional[str] = Field(None, alias="_type")

    class Config:
        populate_by_name = True


class EhrIdModel(HierObjectID):
    pass

class SystemIdModel(HierObjectID):
    pass

class ObjectVersionID(BaseModel):
    value: str
    type: str = Field(alias="_type", default="OBJECT_VERSION_ID")

    class Config:
        populate_by_name = True

class PartySelf(BaseModel):
    type: Literal["PARTY_SELF"] = Field("PARTY_SELF", alias="_type")
    external_ref: Optional[Dict[str, Any]] = None

    class Config:
        populate_by_name = True

class SubjectModel(BaseModel):
    id: HierObjectID
    namespace: str

class DvDateTime(BaseModel):
    value: datetime

class ObjectRef(BaseModel):
    id: HierObjectID
    namespace: str = "local"
    type: str

class ErrorResponse(BaseModel):
    detail: str

class RevisionHistoryItem(BaseModel):
    version_id: ObjectVersionID = Field(..., alias="versionId")
    audit: AuditDetails

    class Config:
        populate_by_name = True

class RevisionHistory(BaseModel):
    items: List[RevisionHistoryItem]

class OriginalVersionResponse(BaseModel):
    uid: ObjectVersionID
    preceding_version_uid: Optional[ObjectVersionID] = Field(None, alias="precedingVersionUid")
    data: Optional[Dict[str, Any]] = None
    lifecycle_state: Dict[str, Any] = Field(default_factory=lambda: {
        "_type": "DV_CODED_TEXT", "value": "complete",
        "defining_code": {"terminology_id": {"value": "openehr"}, "code_string": "532"},
    })
    commit_audit: AuditDetails = Field(..., alias="commitAudit")
    contribution: ObjectRef
    signature: Optional[str] = None
    attestations: Optional[List[Dict[str, Any]]] = None
    type: Literal["ORIGINAL_VERSION"] = Field("ORIGINAL_VERSION", alias="_type")

    class Config:
        populate_by_name = True

class DvText(BaseModel):
    value: str
    type: str = Field("DV_TEXT", alias="_type", frozen=True)

    class Config:
        populate_by_name = True
        extra = "allow"
