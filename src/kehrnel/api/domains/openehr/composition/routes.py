from ..inline_tags import read_inline_tags, response_tag_headers
from fastapi import APIRouter, Depends, status, Body, Response, Header, Query, Request, HTTPException
from fastapi.responses import JSONResponse
from motor.motor_asyncio import AsyncIOMotorDatabase
from typing import Optional, Dict, Any, List
from email.utils import formatdate
import logging
from uuid import UUID
from kehrnel.engine.strategies.openehr.rps_dual.ingest.flattener import CompositionFlattener
from kehrnel.engine.strategies.openehr.rps_dual.ingest.unflattener import CompositionUnflattener
from kehrnel.api.domains.openehr.composition.dependencies import get_composition_config
from kehrnel.api.bridge.app.core.config_models import CompositionCollectionNames


from kehrnel.api.domains.openehr.composition.service import (
    add_composition, 
    bulk_add_compositions,
    bulk_delete_compositions,
    list_composition_summaries,
    retrieve_composition,
    retrieve_and_unflatten_composition,
    update_composition,
    delete_composition_by_preceding_uid,
    retrieve_revision_history,
    retrieve_versioned_composition,
    retrieve_composition_version,
    retrieve_composition_version_by_uid,
)

from kehrnel.api.common.models import RevisionHistory, OriginalVersionResponse
from kehrnel.api.domains.openehr.composition.models import (
    BulkCompositionCreateRequest,
    BulkCompositionCreateResult,
    BulkCompositionDeleteRequest,
    BulkCompositionDeleteResult,
    Composition,
    CompositionCreate,
    CompositionSummary,
    VersionedComposition,
)


from kehrnel.api.bridge.app.core.database import (
    ensure_active_openehr_dictionaries,
    get_mongodb_ehr_db,
    resolve_active_openehr_context,
)


from kehrnel.api.domains.openehr.composition.api_responses import (
    create_composition_responses,
    get_composition_responses,
    update_composition_responses,
    delete_composition_responses,
    get_revision_history_responses,
    get_versioned_composition_responses,
    get_composition_version_at_time_responses,
)


from kehrnel.api.domains.openehr.composition.serialization import (
    INPUT_OPENAPI, MEDIA_TYPES, canonicalize, input_format, output_format,
    prepare_representation, render_representation, composition_responses,
)


from kehrnel.api.domains.openehr.rest import ResourceRoute

router = APIRouter(
    route_class=ResourceRoute,
    prefix="/ehr/{ehr_id}",
    tags=["Composition"]
)


def _template_id(request, query_value):
    header = request.headers.get("openehr-template-id")
    if header and query_value and header != query_value:
        raise HTTPException(400, "openehr-template-id conflicts with templateId")
    return header or query_value


async def get_flattener(request: Request) -> CompositionFlattener:
    """
    Dependency to retrieve the request-scoped CompositionFlattener
    """
    context = await resolve_active_openehr_context(request, ensure_ingestion=True)
    await ensure_active_openehr_dictionaries(request, context=context)
    flattener = getattr(getattr(request.state, "openehr_ingestion", None), "flattener", None)
    if flattener is None:
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail="Ingestion runtime is not initialized. Configure strategy ingestion first.",
        )
    return flattener


async def get_unflattener(request: Request) -> CompositionUnflattener:
    """Dependency to retrieve the request-scoped CompositionUnflattener."""
    await resolve_active_openehr_context(request, ensure_ingestion=True)
    unflattener = getattr(getattr(request.state, "openehr_ingestion", None), "unflattener", None)
    if unflattener is None:
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail="Unflattener runtime is not initialized. Configure strategy ingestion first.",
        )
    return unflattener


@router.post(
    "/composition",
    response_model = Composition,
    response_model_by_alias = False,
    status_code = status.HTTP_201_CREATED,
    summary = "Create Composition",
    responses = composition_responses(create_composition_responses, 201),
    openapi_extra=INPUT_OPENAPI,
)
async def create_composition_endpoint(
    ehr_id: str,
    response: Response,
    request: Request,
    composition_create: Dict[str, Any] = Body(
        ...,
        description = "Canonical, STRUCTURED, or FLAT composition. Simplified Formats require templateId."
    ),
    db: AsyncIOMotorDatabase = Depends(get_mongodb_ehr_db),
    flattener: CompositionFlattener = Depends(get_flattener),
    config: CompositionCollectionNames = Depends(get_composition_config),
    format: Optional[str] = Query(None, description="Better compatibility format: CANONICAL, STRUCTURED, or FLAT"),
    template_id: Optional[str] = Query(None, alias="templateId", description="Exact registered OPT identifier for Simplified Formats"),
):
    """
    Creates a new `composition` and adds it to the specified EHR.

    This endpoint creates the first version of a new `composition`.
    - A new `contribution` is created to audit this change.
    - The new `composition` is atomically stored and linked to the EHR.
    - A semi-flattened version of the composition is also created and stored.

    Upon successfull creation, the new `composition` object is returned, and the `Location`, `ETag`, and `Last-Modified` headers are set.
    """

    response_format = output_format(request.headers.get("accept"))
    composition_create = await canonicalize(
        composition_create,
        db=db,
        format=input_format(request.headers.get("content-type"), format),
        template_id=_template_id(request, template_id),
    )
    response_codec = await prepare_representation(db, composition_create.content, response_format, composition_create.source_metadata)
    try:
        new_composition = await add_composition(
            ehr_id=ehr_id,
            composition_create=composition_create,
            db=db,
            config=config,
            flattener=flattener,
            merge_search_docs=config.merge_search_docs,
            inline_tags=read_inline_tags(request),
        )
    except HTTPException:
        raise
    except Exception as exc:
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail=f"Failed to create composition: {exc}",
        ) from exc

    # Response Headers
    response.headers["Location"] = f"/v1/ehr/{ehr_id}/composition/{new_composition.uid}"
    response.headers["ETag"] = f'"{new_composition.uid}"'
    last_modified_gmt = formatdate(new_composition.time_created.timestamp(), usegmt = True)
    response.headers["Last-Modified"] = last_modified_gmt

    response.headers["Vary"] = "Accept"
    if response_codec is not None:
        return JSONResponse(
            content=render_representation(response_codec, new_composition.data, response_format, new_composition.source_metadata),
            status_code=201, headers=dict(response.headers), media_type=MEDIA_TYPES[response_format],
        )
    return new_composition


@router.post(
    "/composition/$bulk-create",
    response_model=BulkCompositionCreateResult,
    status_code=status.HTTP_200_OK,
    summary="Bulk create compositions (sandbox helper)",
)
async def bulk_create_compositions_endpoint(
    ehr_id: str,
    payload: BulkCompositionCreateRequest,
    db: AsyncIOMotorDatabase = Depends(get_mongodb_ehr_db),
    flattener: CompositionFlattener = Depends(get_flattener),
    config: CompositionCollectionNames = Depends(get_composition_config),
):
    """
    Sandbox-only helper that batches composition creation.

    The canonical single-resource POST endpoint remains unchanged.
    """
    return await bulk_add_compositions(
        ehr_id=ehr_id,
        items=payload.items,
        db=db,
        config=config,
        flattener=flattener,
        merge_search_docs=config.merge_search_docs,
    )


@router.get(
    "/composition",
    response_model=List[CompositionSummary],
    status_code=status.HTTP_200_OK,
    summary="List Composition summaries for an EHR",
)
async def list_compositions_for_ehr(
    ehr_id: str,
    db: AsyncIOMotorDatabase = Depends(get_mongodb_ehr_db),
    config: CompositionCollectionNames = Depends(get_composition_config),
):
    """
    Returns lightweight composition summaries for sandbox browsing.

    This route is intentionally optimized for list views: it uses the EHR's
    current composition references plus projected fields from the canonical
    collection, avoiding AQL compilation and avoiding any unflattening.
    """
    return await list_composition_summaries(
        ehr_id=ehr_id,
        db=db,
        config=config,
    )


@router.post(
    "/composition/$bulk-delete",
    response_model=BulkCompositionDeleteResult,
    status_code=status.HTTP_200_OK,
    summary="Bulk delete compositions (sandbox helper)",
)
async def bulk_delete_compositions_endpoint(
    ehr_id: str,
    payload: BulkCompositionDeleteRequest,
    db: AsyncIOMotorDatabase = Depends(get_mongodb_ehr_db),
    config: CompositionCollectionNames = Depends(get_composition_config),
):
    """
    Sandbox-only helper that batches logical composition deletions.

    The canonical single-resource DELETE endpoint remains unchanged.
    """
    return await bulk_delete_compositions(
        ehr_id=ehr_id,
        preceding_version_uids=payload.uids,
        db=db,
        config=config,
    )


@router.get(
    "/composition/{uid_based_id}",
    status_code = status.HTTP_200_OK,
    summary = "Get Composition by version or object ID",
    responses = get_composition_responses
)
async def get_composition_by_id(
    ehr_id: str,
    uid_based_id: str,
    response: Response,
    request: Request,
    db: AsyncIOMotorDatabase = Depends(get_mongodb_ehr_db),
    config: CompositionCollectionNames = Depends(get_composition_config),
    format: Optional[str] = Query(None),
    version_at_time: Optional[str] = Query(None, description="Version extant at this commit time; use a base object UID"),
):
    """
    Retrieves a version of a `COMPOSITION` from a given EHR.

    The composition is identified by its `uid_based_id`, which can be either:
    - A `version_uid` (e.g., `...::server::1`) to fetch a specific version.
    - A `versioned_object_uid` (e.g., `...`) to fetch the latest version.

    The full canonical `COMPOSITION` object is returned in the response body.
    The `ETag`, `Last-Modified`, and `Location` headers are set for the specific
    version that is returned.
    """
    if version_at_time:
        if "::" in uid_based_id:
            raise HTTPException(400, "version_at_time requires a base object UID")
        version = await retrieve_composition_version(ehr_id, uid_based_id, db, config, version_at_time)
        uid_based_id = version.uid.value
    composition = await retrieve_composition(
        ehr_id = ehr_id,
        uid_based_id = uid_based_id,
        db = db,
        config = config
    )

    # Return explicit JSONResponse with headers and status code
    # The 'composition.uid' will always be the full version_uid of the returned object
    last_modified_gmt = formatdate(composition.time_created.timestamp(), usegmt = True)

    # Convert the data to JSON-serializable format
    import json
    from datetime import datetime, date

    def json_serializer(obj):
        """JSON serializer for objects not serializable by default json code"""
        if isinstance(obj, (datetime, date)):
            return obj.isoformat()
        raise TypeError(f"Object of type {obj.__class__.__name__} is not JSON serializable")

    # Serialize and deserialize to ensure all datetime objects are converted to strings
    json_data = json.loads(json.dumps(composition.data, default=json_serializer))

    response_format = output_format(request.headers.get("accept"), format)
    # Stored versions remain readable under stricter write-time RM/OPT rules.
    response_codec = await prepare_representation(
        db, json_data, response_format, composition.source_metadata, validate=False
    )
    json_data = render_representation(
        response_codec, json_data, response_format, composition.source_metadata, validate=False
    )
    return JSONResponse(
        content=json_data,
        media_type=MEDIA_TYPES[response_format],
        status_code=status.HTTP_200_OK,
        headers={
            "ETag": f'"{composition.uid}"',
            "Location": f"/v1/ehr/{ehr_id}/composition/{composition.uid}",
            "Last-Modified": last_modified_gmt,
            "Vary": "Accept",
            **(
                await response_tag_headers(
                    db, config.contributions, ehr_id, "COMPOSITION", composition.uid
                )
                if getattr(request.state, "openehr_standard", False)
                else {}
            ),
        },
    )


@router.get(
    "/composition-unflatten/{uid_based_id}",
    status_code = status.HTTP_200_OK,
    summary = "Get Composition by un-flattening",
    responses = composition_responses(get_composition_responses, 200),
    description = "Retrieves a COMPOSITION by fetching its flattened version and reconstructing the canonical JSON on the fly."
)
async def get_composition_by_id_unflattened(
    ehr_id: str,
    request: Request,
    uid_based_id: str,
    response: Response,
    db: AsyncIOMotorDatabase = Depends(get_mongodb_ehr_db),
    format: Optional[str] = Query(None),
    config: CompositionCollectionNames = Depends(get_composition_config),
    unflattener: CompositionUnflattener = Depends(get_unflattener)
):
    """
    Retrieves a version of a `COMPOSITION` by reading from the optimized,
    flattened storage and reconstructing the canonical object.

    The composition is identified by its `uid_based_id`, which can be either:
    - A `version_uid` (e.g., `...::server::1`) to fetch a specific version.
    - A `versioned_object_uid` (e.g., `...`) to fetch the latest version.

    The reconstructed canonical `COMPOSITION` is returned, with headers set.
    This serves as a performant alternative to the standard GET endpoint.
    """
    try:
        composition = await retrieve_and_unflatten_composition(
            ehr_id=ehr_id,
            uid_based_id=uid_based_id,
            db=db,
            config=config,
            unflattener=unflattener
        )
    except HTTPException:
        raise
    except Exception as exc:
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail=f"Failed to reconstruct composition: {exc}",
        ) from exc

    last_modified_gmt = formatdate(composition.time_created.timestamp(), usegmt=True)
    
    # Convert the data to JSON-serializable format
    import json
    from datetime import datetime, date
    
    def json_serializer(obj):
        """JSON serializer for objects not serializable by default json code"""
        if isinstance(obj, (datetime, date)):
            return obj.isoformat()
        raise TypeError(f"Object of type {obj.__class__.__name__} is not JSON serializable")
    
    # Serialize and deserialize to ensure all datetime objects are converted to strings
    json_data = json.loads(json.dumps(composition.data, default=json_serializer))

    response_format = output_format(request.headers.get("accept"), format)
    # Stored versions remain readable under stricter write-time RM/OPT rules.
    response_codec = await prepare_representation(
        db, json_data, response_format, composition.source_metadata, validate=False
    )
    json_data = render_representation(
        response_codec, json_data, response_format, composition.source_metadata, validate=False
    )
    return JSONResponse(
        content=json_data,
        media_type=MEDIA_TYPES[response_format],
        status_code=status.HTTP_200_OK,
        headers={
            "ETag": f'"{composition.uid}"',
            "Location": f"/v1/ehr/{ehr_id}/composition/{composition.uid}",
            "Last-Modified": last_modified_gmt,
            "Vary": "Accept"
        }
    )


@router.put(
    "/composition/{preceding_version_uid}",
    response_model=Composition,
    response_model_by_alias=False,
    status_code = status.HTTP_200_OK,
    summary = "Update Composition by version ID",
    responses = composition_responses(update_composition_responses, 200),
    openapi_extra=INPUT_OPENAPI,
)
async def update_composition_endpoint(
    ehr_id: str,
    preceding_version_uid: str,
    response: Response,
    request: Request,
    composition_data: Dict[str, Any] = Body(..., description="The new composition version in canonical, STRUCTURED, or FLAT format"),
    if_match: str = Header(..., alias="If-Match", description="Quoted latest version UID. The URL may identify the base object or the preceding version"),
    db: AsyncIOMotorDatabase = Depends(get_mongodb_ehr_db),
    flattener: CompositionFlattener = Depends(get_flattener),
    config: CompositionCollectionNames = Depends(get_composition_config),
    format: Optional[str] = Query(None),
    template_id: Optional[str] = Query(None, alias="templateId"),
):
    """
    Updates an existing `COMPOSITION` by creating a new version.
    This operation is used for making corrections or additions to a clinical document.
    The `preceding_version_uid` in the path identifies the version to be replaced.

    Optimistic locking is enforced via the mandatory `If-Match` header, which must
    be set to the `preceding_version_uid`.

    A new `CONTRIBUTION` with `change_type: modification` is created to audit
    this change. The new version of the `COMPOSITION` is returned in the body.
    """

    response_format = output_format(request.headers.get("accept"))
    composition_data = await canonicalize(
        composition_data,
        db=db,
        format=input_format(request.headers.get("content-type"), format),
        template_id=_template_id(request, template_id),
    )
    response_codec = await prepare_representation(db, composition_data.content, response_format, composition_data.source_metadata)

    new_composition = await update_composition(
        ehr_id=ehr_id,
        preceding_version_uid=preceding_version_uid,
        if_match=if_match,
        new_composition_data=composition_data,
        db=db,
        config=config,
        flattener=flattener,
        merge_search_docs=config.merge_search_docs,
        inline_tags=read_inline_tags(request),
    )

    # Set the headers on the response object
    last_modified_gmt = formatdate(new_composition.time_created.timestamp(), usegmt=True)
    response.headers["ETag"] = f'"{new_composition.uid}"'
    response.headers["Location"] = f"/v1/ehr/{ehr_id}/composition/{new_composition.uid}"
    response.headers["Last-Modified"] = last_modified_gmt

    response.headers["Vary"] = "Accept"
    if response_codec is not None:
        return JSONResponse(
            content=render_representation(response_codec, new_composition.data, response_format, new_composition.source_metadata),
            status_code=200, headers=dict(response.headers), media_type=MEDIA_TYPES[response_format],
        )
    return new_composition


@router.delete(
    "/composition/{preceding_version_uid}",
    status_code = status.HTTP_204_NO_CONTENT,
    summary = "Delete composition by version ID",
    responses = delete_composition_responses
)
async def delete_composition_endpoint(
    ehr_id: str,
    preceding_version_uid: str,
    response: Response,
    if_match: Optional[str] = Header(None, alias="If-Match", description="Optional concurrency check; when supplied it must match the full version UID in the URL"),
    db: AsyncIOMotorDatabase = Depends(get_mongodb_ehr_db),
    config: CompositionCollectionNames = Depends(get_composition_config),
):
    """
    Logically deletes a `COMPOSITION` from the EHR.

    This operation doesn't physically delete the data. Instead, it creates a new `CONTRIBUTION` with `change_type: deleted` to audit the action
    This makes the specified version of the composition no longer the "latest" version.

    Optimistic locking is enforced via the mandatory `If-Match` header, which must be set to the `preceding_version_uid`.

    On success, this endpoint returns a `204 No Content` status.
    The `ETag`, `Location`, and `Last-Modified` headers are updated to reflect the new state.
    """
    result = await delete_composition_by_preceding_uid(
        ehr_id = ehr_id,
        preceding_version_uid = preceding_version_uid,
        if_match = if_match,
        db = db,
        config = config,
    )

    # Return explicit Response with headers and 204 status code
    last_modified_gmt = formatdate(result["time_committed"].timestamp(), usegmt=True)
    return Response(
        status_code=status.HTTP_204_NO_CONTENT,
        headers={
            "ETag": f'"{result["new_audit_uid"]}"',
            "Location": f"/v1/ehr/{ehr_id}/composition/{result['new_audit_uid']}",
            "Last-Modified": last_modified_gmt
        }
    )


@router.get(
    "/versioned_composition/{versioned_object_uid}",
    response_model=VersionedComposition,
    response_model_by_alias=True,
    status_code=status.HTTP_200_OK,
    summary="Get Versioned Composition metadata",
    responses=get_versioned_composition_responses
)
async def get_versioned_composition_endpoint(
    ehr_id: str,
    versioned_object_uid: str,
    db: AsyncIOMotorDatabase = Depends(get_mongodb_ehr_db),
    config: CompositionCollectionNames = Depends(get_composition_config),
):
    """
    Retrieves metadata about a VERSIONED_COMPOSITION, which is the container for all versions of a single clinical document.

    This includes its unique identifier (the versioned_object_uid), the EHR that owns it, and the time the very first version was created.
    """
    versioned_composition = await retrieve_versioned_composition(
        ehr_id=ehr_id,
        versioned_object_uid=versioned_object_uid,
        db=db,
        config=config,
    )
    return versioned_composition


@router.get(
    "/versioned_composition/{versioned_object_uid}/revision_history",
    response_model=RevisionHistory,
    status_code=status.HTTP_200_OK,
    summary="Get revision history of a Composition",
    responses=get_revision_history_responses
)
async def get_revision_history_endpoint(
    ehr_id: str,
    versioned_object_uid: str,
    db: AsyncIOMotorDatabase = Depends(get_mongodb_ehr_db),
    config: CompositionCollectionNames = Depends(get_composition_config),
):
    """
    Retrieves the revision history of a VERSIONED_COMPOSITION, which provides
    a list of audits for each version created for that composition.

    This endpoint provides a complete audit trail for a single clinical document
    (identified by its `versioned_object_uid`). It returns a chronological list
    of all changes, including the initial creation, all subsequent modifications,
    and any deletions.
    """

    revision_history = await retrieve_revision_history(
        ehr_id=ehr_id,
        versioned_object_uid=versioned_object_uid,
        db=db,
        config=config,
    )

    return revision_history


@router.get(
    "/versioned_composition/{versioned_object_uid}/version/{version_uid}",
    response_model=OriginalVersionResponse,
    response_model_by_alias=True,
    status_code=status.HTTP_200_OK,
    summary="Get Composition version by version UID",
    responses=get_composition_version_at_time_responses,
)
async def get_composition_version_by_uid_endpoint(
    ehr_id: str,
    versioned_object_uid: str,
    version_uid: str,
    response: Response,
    db: AsyncIOMotorDatabase = Depends(get_mongodb_ehr_db),
    config: CompositionCollectionNames = Depends(get_composition_config),
):
    """
    Retrieves a specific VERSION from the VERSIONED_COMPOSITION identified by
    `versioned_object_uid`, using the explicit `version_uid`.
    """
    version_response = await retrieve_composition_version_by_uid(
        ehr_id=ehr_id,
        versioned_object_uid=versioned_object_uid,
        version_uid=version_uid,
        db=db,
        config=config,
    )

    response.headers["ETag"] = f'"{version_response.uid.value}"'
    response.headers["Location"] = f"/v1/ehr/{ehr_id}/composition/{version_response.uid.value}"
    return version_response


@router.get(
    "/versioned_composition/{versioned_object_uid}/version",
    response_model=OriginalVersionResponse,
    response_model_by_alias=True,
    status_code=status.HTTP_200_OK,
    summary="Get Composition version at time",
    responses=get_composition_version_at_time_responses,
)
async def get_composition_version_endpoint(
    ehr_id: str,
    versioned_object_uid: str,
    response: Response,
    version_at_time: Optional[str] = Query(None, alias="version_at_time", description="A given time in the extended ISO 8601 format."),
    db: AsyncIOMotorDatabase = Depends(get_mongodb_ehr_db),
    config: CompositionCollectionNames = Depends(get_composition_config),
):
    """
    Retrieves a VERSION from the VERSIONED_COMPOSITION identified by `versioned_object_uid`.

    - If `version_at_time` is supplied, it retrieves the VERSION that was extant at the specified time.
    - If `version_at_time` is not supplied, it retrieves the latest (current) VERSION.

    The response is a full VERSION object, which includes the canonical composition data
    along with commit audit details.
    """

    version_response = await retrieve_composition_version(
        ehr_id=ehr_id,
        versioned_object_uid=versioned_object_uid,
        version_at_time=version_at_time,
        db=db,
        config=config,
    )

    version_uid = version_response.uid.value
    
    # Set headers on the injected Response object
    response.headers["ETag"] = f'"{version_uid}"'
    response.headers["Location"] = f"/v1/ehr/{ehr_id}/composition/{version_uid}"

    return version_response
