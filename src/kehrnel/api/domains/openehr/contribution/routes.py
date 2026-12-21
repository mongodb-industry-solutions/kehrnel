from email.utils import formatdate

from fastapi import APIRouter, Depends, status, Response
from motor.motor_asyncio import AsyncIOMotorDatabase

from kehrnel.api.bridge.app.core.database import get_mongodb_ehr_db
from kehrnel.api.bridge.app.core.models import Contribution
from kehrnel.api.bridge.app.core.config_models import CompositionCollectionNames
from kehrnel.api.domains.openehr.composition.dependencies import get_composition_config
from kehrnel.api.domains.openehr.contribution.service import retrieve_contribution
from kehrnel.api.domains.openehr.contribution.api_responses import get_contribution_responses

from kehrnel.api.domains.openehr.rest import ResourceRoute

router = APIRouter(
    route_class=ResourceRoute,
    prefix="/ehr/{ehr_id}/contribution",
    tags=["Contribution"]
)


@router.get(
    "/{contribution_uid}",
    response_model=Contribution,
    response_model_by_alias=False,
    status_code=status.HTTP_200_OK,
    summary="Get Contribution by ID",
    responses=get_contribution_responses
)
async def get_contribution_endpoint(
    ehr_id: str,
    contribution_uid: str,
    response: Response,
    db: AsyncIOMotorDatabase = Depends(get_mongodb_ehr_db),
    config: CompositionCollectionNames = Depends(get_composition_config),
):
    """
    Retrieves a contribution by its unique identifier for a specific EHR.

    Contributions are the audit entries for every change made to an EHR.
    This endpoint allows clients to inspect the details of a change, such as
    the committer, the time, and what versions were created.
    """
    contribution = await retrieve_contribution(
        ehr_id=ehr_id, contribution_uid=contribution_uid, db=db, config=config
    )

    response.headers["Location"] = f"/v1/ehr/{ehr_id}/contribution/{contribution_uid}"
    response.headers["ETag"] = f'"{contribution_uid}"'
    response.headers["Last-Modified"] = formatdate(
        contribution.audit.time_committed.timestamp(),
        usegmt=True,
    )

    return contribution


from fastapi import Request, HTTPException
from pydantic import ValidationError
from .commit import NewContribution, commit_contribution
from ..composition.dependencies import get_composition_config
from ..composition.routes import get_flattener


@router.post("", status_code=201, summary="Commit a CONTRIBUTION atomically")
async def create_contribution_endpoint(ehr_id: str, payload: NewContribution, request: Request, response: Response,
    db=Depends(get_mongodb_ehr_db), config=Depends(get_composition_config), flattener=Depends(get_flattener)):
    if request.headers.get("content-type", "application/json").split(";")[0] != "application/json":
        raise HTTPException(415, "Contribution commits currently require canonical JSON")
    try:
        result = await commit_contribution(ehr_id, payload, db, config, flattener)
    except ValidationError as exc:
        import json
        raise HTTPException(400, json.loads(exc.json(include_url=False))) from exc
    response.headers["Location"] = f"/v1/ehr/{ehr_id}/contribution/{result['_id']}"
    response.headers["ETag"] = f'"{result["_id"]}"'
    response.headers["Last-Modified"] = formatdate(result["audit"]["time_committed"].timestamp(), usegmt=True)
    return result
