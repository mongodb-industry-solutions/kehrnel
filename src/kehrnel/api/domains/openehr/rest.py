"""openEHR REST URLs and representations alongside the existing domain API."""

from __future__ import annotations
from kehrnel.engine.domains.openehr.temporal import milliseconds

import json
import os
import re
from copy import deepcopy
from datetime import datetime, timezone
from typing import Any

from fastapi import (
    APIRouter,
    Body,
    Depends,
    Header,
    HTTPException,
    Query,
    Request,
    Response,
)
from fastapi.responses import JSONResponse
from fastapi.routing import APIRoute
from pydantic import BaseModel, ConfigDict, Field

from .environment import environment_parameters
from .rest_metadata import canonical_metadata as _canonical_metadata
from kehrnel.api.bridge.app.core.database import get_mongodb_ehr_db


def base_path() -> str:
    value = os.getenv("KEHRNEL_OPENEHR_BASE_PATH", "/openehr/v1").rstrip("/")
    if not re.fullmatch(r"(?:/[A-Za-z0-9_-]+)+", value):
        raise ValueError(
            "KEHRNEL_OPENEHR_BASE_PATH must be an absolute URL path without query parameters"
        )
    if value.startswith(
        ("/docs", "/redoc", "/guide", "/openapi/", "/strategies/")
    ) or value in {"/health", "/openapi.json", "/openapi", "/strategies"}:
        raise ValueError(
            "The openEHR REST base path must not overlap a public documentation or health path"
        )
    if value in {"/api", "/api/domains/openehr", "/v1/api/domains/openehr"}:
        raise ValueError(
            "The openEHR REST base path must not replace an existing API prefix"
        )
    return value


def resource_location(request: Request, old_location: str) -> str:
    route_path = request.url.path
    root = request.scope.get("root_path", "").rstrip("/")
    if root and route_path.startswith(root + "/"):
        route_path = route_path[len(root) :]
    if "/ehr" not in route_path or not old_location.startswith("/v1/ehr"):
        return old_location
    resource_start = list(re.finditer(r"/ehr(?:/|$)", route_path))[-1].start()
    prefix = route_path[:resource_start]
    return root + prefix + old_location[3:]


class ResourceRoute(APIRoute):
    """Keep Location aligned with the URL surface that served the request."""

    def get_route_handler(self):
        handler = super().get_route_handler()

        async def serve(request: Request):
            try:
                response = await handler(request)
            except HTTPException as exc:
                if exc.headers and "Location" in exc.headers:
                    exc.headers["Location"] = resource_location(
                        request, exc.headers["Location"]
                    )
                raise
            if "location" in response.headers:
                response.headers["Location"] = resource_location(
                    request, response.headers["location"]
                )
            return response

        return serve


class StandardRoute(ResourceRoute):
    def get_route_handler(self):
        handler = super().get_route_handler()

        async def serve(request: Request):
            request.state.openehr_standard = True
            from .validation import request_schema, validate_rm

            relative_path = self.path.removeprefix(base_path())
            schema = request_schema(request.method, relative_path)
            request_media = (
                request.headers.get("content-type", "application/json")
                .split(";", 1)[0]
                .strip()
                .lower()
            )
            if schema and request_media in {
                "application/json",
                "application/openehr.wt.flat+json",
                "application/openehr.wt.structured+json",
            }:
                raw_body = await request.body()
                if raw_body:
                    try:

                        def reject_constant(value):
                            raise ValueError("Nonfinite JSON number")

                        body = json.loads(raw_body, parse_constant=reject_constant)
                    except (ValueError, UnicodeDecodeError) as exc:
                        raise HTTPException(
                            400, "Request body must be valid JSON"
                        ) from exc
                    # Representation-specific composition validation is shared
                    # with the legacy endpoints and contribution commits.
                    if schema != "Composition" and request_media == "application/json":
                        validate_rm(body, schema, status_code=400)
            from .inline_tags import read_inline_tags, format_tag_header

            inline_tags = read_inline_tags(request)
            composition_representation = (
                "/composition" in self.path
                and "/versioned_composition" not in self.path
                and "/tags" not in self.path
            )
            if not composition_representation and "/definition/" not in self.path:
                from .composition.serialization import output_format

                # Canonical JSON is the transport for the other resource groups.
                if (
                    output_format(request.headers.get("accept"), "CANONICAL")
                    != "CANONICAL"
                ):
                    raise HTTPException(
                        406, "This resource supports canonical JSON only"
                    )
            if request.method in {"POST", "PUT"} and "/definition/" not in self.path:
                media = (
                    request.headers.get("content-type", "application/json")
                    .split(";", 1)[0]
                    .strip()
                    .lower()
                )
                if composition_representation:
                    from .composition.serialization import input_format

                    input_format(media)
                elif media != "application/json":
                    raise HTTPException(415, "This resource requires canonical JSON")
            prefer = request.headers.get("prefer", "return=minimal")
            preferences = [
                p.strip().lower()
                for p in prefer.split(",")
                if p.strip().lower().startswith("return=")
            ]
            if (
                len(preferences) > 1
                or preferences
                and preferences[0]
                not in {"return=minimal", "return=representation", "return=identifier"}
            ):
                raise HTTPException(
                    400, "Unsupported or conflicting Prefer return preference"
                )
            preference = preferences[0] if preferences else "return=minimal"
            if (
                request.method == "GET"
                and self.path.endswith("/ehr")
                and not all(
                    request.query_params.get(key)
                    for key in ("subject_id", "subject_namespace")
                )
            ):
                raise HTTPException(
                    400, "subject_id and subject_namespace are required for EHR lookup"
                )
            # Resource handlers that implement Prefer themselves must still give
            # this adapter a complete representation to shape consistently.
            if request.method in {"POST", "PUT"} and "/query" not in self.path:
                request.scope["headers"] = [
                    (key, value)
                    for key, value in request.scope["headers"]
                    if key.lower() != b"prefer"
                ] + [(b"prefer", b"return=representation")]
                if hasattr(request, "_headers"):
                    del request._headers
            from fastapi.exceptions import RequestValidationError

            try:
                response = await handler(request)
            except RequestValidationError as exc:
                raise HTTPException(400, "Invalid request parameters or body") from exc
            except HTTPException as exc:
                if exc.status_code == 410 and request.method == "GET":
                    if composition_representation or self.path.endswith("/directory"):
                        return Response(status_code=204, headers=exc.headers)
                    if "/directory/" in self.path:
                        raise HTTPException(
                            404, "Directory version has been deleted"
                        ) from exc
                raise
            if (
                response.status_code < 400
                and request.method in {"POST", "PUT"}
                and (composition_representation or self.path.endswith("/ehr_status"))
            ):
                for name, tags in inline_tags.items():
                    response.headers[name] = format_tag_header(tags)
            if response.status_code >= 400 or not getattr(response, "body", None):
                if response.status_code < 400 and request.method in {"POST", "PUT"}:
                    response.headers["Preference-Applied"] = preference
                return response
            if "json" not in response.headers.get("content-type", ""):
                return response
            data = json.loads(response.body)
            route_path = self.path
            # Legacy creation/update returns a storage envelope; standard REST
            # returns the canonical resource or the requested minimal response.
            if (
                isinstance(data, dict)
                and "data" in data
                and "time_created" in data
                and "/composition" in route_path
            ):
                data = data["data"]
            if isinstance(data, dict) and "system_id" in data and "ehr_status" in data:
                if "_id" in data:
                    data["ehr_id"] = data.pop("_id")
                if (
                    isinstance(data.get("ehr_status"), dict)
                    and "uid" in data["ehr_status"]
                ):
                    data["ehr_status"] = {
                        "id": data["ehr_status"]["uid"],
                        "namespace": "local",
                        "type": "EHR_STATUS",
                    }
            if (
                "/versioned_" in route_path
                or "/contribution" in route_path
                or "/ehr_status" in route_path
                or route_path.endswith("/ehr")
                or route_path.endswith("/ehr/{ehr_id}")
            ):
                data = _canonical_metadata(data)
            headers = dict(response.headers)
            headers.pop("content-length", None)
            resource_write = (
                request.method in {"POST", "PUT"} and "/query" not in route_path
            )
            if resource_write:
                headers["Preference-Applied"] = preference
            if resource_write and preference == "return=minimal":
                return Response(
                    status_code=201 if response.status_code == 201 else 204,
                    headers={k: v for k, v in headers.items() if k != "content-type"},
                )
            if (
                resource_write
                and preference == "return=identifier"
                and isinstance(data, dict)
            ):
                if "ehr_id" in data:
                    data = {"ehr_id": data["ehr_id"]}
                elif "uid" in data:
                    data = {"uid": data["uid"]}
                elif response.headers.get("etag"):
                    data = {
                        "uid": {
                            "_type": "OBJECT_VERSION_ID",
                            "value": response.headers["etag"].strip('"'),
                        }
                    }
            return JSONResponse(data, status_code=response.status_code, headers=headers)

        return serve


class StoredQueryParameters(BaseModel):
    model_config = ConfigDict(extra="forbid")
    query_parameters: dict[str, Any] = Field(default_factory=dict)
    fetch: int | None = Field(default=None, gt=0)
    offset: int | None = Field(default=None, ge=0)


class AdhocQuery(StoredQueryParameters):
    model_config = ConfigDict(extra="forbid")
    q: str = Field(min_length=1)
    query_parameters: dict[str, Any] = Field(default_factory=dict)
    fetch: int | None = Field(default=None, gt=0)
    offset: int | None = Field(default=None, ge=0)


def query_representation(result, request: Request, *, resultset=False):
    columns = [
        column.model_dump() if hasattr(column, "model_dump") else dict(column)
        for column in result.columns
    ]
    names = [column["name"] for column in columns]
    rows = [{name: row.get(name) for name in names} for row in result.rows]
    if resultset:
        return {
            "aql": result.q,
            "executedAql": result.meta.executed_aql,
            "resultSet": rows,
            "meta": {"href": str(request.url)},
        }
    return {
        "meta": {
            "_href": str(request.url),
            "_type": "RESULTSET",
            "_schema_version": "1.0.3",
            "_created": milliseconds(datetime.now(timezone.utc)).isoformat(),
            "_generator": "Kehrnel",
            "_executed_aql": result.meta.executed_aql,
        },
        "q": result.q,
        "columns": columns,
        "rows": [[row[name] for name in names] for row in rows],
    }


async def _execute(payload, request, response, db, feature_mode, *, resultset=False):
    from .aql.service import process_aql_query, query_timing_headers

    result = await process_aql_query(
        payload.q,
        str(request.url),
        db,
        request=request,
        query_parameters=payload.query_parameters,
        fetch=payload.fetch,
        offset=payload.offset,
        feature_mode=feature_mode,
    )
    response.headers.update(query_timing_headers(request))
    return query_representation(result, request, resultset=resultset)


def build_rest_router():
    from .routes import (
        ehr_router,
        ehr_status_router,
        composition_router,
        contribution_router,
        directory_router,
        template_router,
        tags_router,
    )

    router = APIRouter(
        prefix=base_path(),
        route_class=StandardRoute,
        dependencies=[Depends(environment_parameters)],
    )

    async def representation_headers(
        prefer: str = Header(
            "return=minimal",
            alias="Prefer",
            description="return=minimal, return=representation or return=identifier",
        ),
        template_header: str | None = Header(
            None,
            alias="openehr-template-id",
            description="Registered template identifier for a Simplified composition",
        ),
        item_tags: str | None = Header(
            None,
            alias="openehr-item-tag",
            description='Replace object tags: key="category",value="final"',
        ),
        version_tags: str | None = Header(
            None,
            alias="openehr-version-item-tag",
            description='Replace version tags: key="reviewed",value="true"',
        ),
    ):
        pass

    # Reuse the same resource services, storage and authorization dependencies.
    for route in [
        route
        for source in (
            ehr_router,
            ehr_status_router,
            composition_router,
            contribution_router,
            directory_router,
            template_router,
            tags_router,
        )
        for route in source.routes
    ]:
        if not isinstance(route, APIRoute):
            continue
        path = route.path.removeprefix("/api/domains/openehr")
        if (
            path.startswith("/query")
            or "$" in path
            or "composition-unflatten" in path
            or (path == "/ehr/{ehr_id}" and "DELETE" in route.methods)
            or (path.endswith("/composition") and "GET" in route.methods)
        ):
            continue
        responses = deepcopy(route.responses)
        model = route.response_model
        if (
            "/composition" in path
            and "/versioned_composition" not in path
            and "/tags" not in path
        ):
            model = None
            for code in (200, 201):
                if code in responses:
                    for media in responses[code].get("content", {}).values():
                        media["schema"] = {
                            "type": "object",
                            "description": "Composition in the negotiated representation",
                        }
        router.add_api_route(
            path,
            route.endpoint,
            methods=list(route.methods),
            response_model=model,
            response_model_by_alias=route.response_model_by_alias,
            response_model_exclude_none=True,
            status_code=route.status_code,
            tags=route.tags,
            summary=route.summary,
            description=route.description,
            responses=responses,
            openapi_extra=deepcopy(route.openapi_extra),
            name="rest_" + route.name,
            dependencies=[*route.dependencies, Depends(representation_headers)],
        )

    @router.post("/query/aql", tags=["AQL"], summary="Execute AQL (openEHR REST JSON)")
    async def query_post(
        request: Request,
        response: Response,
        payload: AdhocQuery,
        feature_mode: str | None = Header(None, alias="X-AQL-Feature-Mode"),
        db=Depends(get_mongodb_ehr_db),
    ):
        return await _execute(payload, request, response, db, feature_mode)

    @router.get("/query/aql", tags=["AQL"], summary="Execute AQL (openEHR REST GET)")
    async def query_get(
        request: Request,
        response: Response,
        q: str,
        query_parameters: str = Query(
            "{}", description="JSON object of AQL parameter values"
        ),
        fetch: int | None = Query(None, gt=0),
        offset: int | None = Query(None, ge=0),
        feature_mode: str | None = Header(None, alias="X-AQL-Feature-Mode"),
        db=Depends(get_mongodb_ehr_db),
    ):
        try:
            parameters = json.loads(query_parameters)
            if not isinstance(parameters, dict):
                raise ValueError()
        except (ValueError, TypeError):
            raise HTTPException(400, "query_parameters must be a JSON object")
        return await _execute(
            AdhocQuery(q=q, query_parameters=parameters, fetch=fetch, offset=offset),
            request,
            response,
            db,
            feature_mode,
        )

    @router.post(
        "/query",
        tags=["AQL"],
        summary="Execute AQL with object rows (compatibility extension)",
    )
    async def object_query(
        request: Request,
        response: Response,
        payload: AdhocQuery,
        feature_mode: str | None = Header(None, alias="X-AQL-Feature-Mode"),
        db=Depends(get_mongodb_ehr_db),
    ):
        return await _execute(
            payload, request, response, db, feature_mode, resultset=True
        )

    @router.get(
        "/query",
        tags=["AQL"],
        summary="Execute AQL with object rows (compatibility extension)",
    )
    async def object_query_get(
        request: Request, response: Response, aql: str, db=Depends(get_mongodb_ehr_db)
    ):
        return await _execute(
            AdhocQuery(q=aql), request, response, db, None, resultset=True
        )

    async def stored_payload(qualified_query_name, version, parameters, db):
        from .aql.service import retrieve_stored_query

        name = qualified_query_name + ("/" + version if version else "")
        if version and len(version.split(".")) == 3:
            definition = await retrieve_stored_query(name, db)
        else:
            from .aql.repository import find_latest_stored_query
            from .aql.models import StoredQuery

            latest = await find_latest_stored_query(qualified_query_name, version, db)
            definition = (
                StoredQuery.model_validate(latest)
                if latest
                else await retrieve_stored_query(name, db)
            )
        return AdhocQuery(q=definition.query, **parameters.model_dump())

    @router.post("/query/{qualified_query_name}/{version}", tags=["AQL"])
    @router.post("/query/{qualified_query_name}", tags=["AQL"])
    async def stored_post(
        qualified_query_name: str,
        request: Request,
        response: Response,
        version: str | None = None,
        payload: StoredQueryParameters = Body(default=StoredQueryParameters()),
        db=Depends(get_mongodb_ehr_db),
    ):
        query = await stored_payload(qualified_query_name, version, payload, db)
        return await _execute(query, request, response, db, None)

    @router.get("/query/{qualified_query_name}/{version}", tags=["AQL"])
    @router.get("/query/{qualified_query_name}", tags=["AQL"])
    async def stored_get(
        qualified_query_name: str,
        request: Request,
        response: Response,
        version: str | None = None,
        query_parameters: str = "{}",
        fetch: int | None = Query(None, gt=0),
        offset: int | None = Query(None, ge=0),
        db=Depends(get_mongodb_ehr_db),
    ):
        try:
            parameters = json.loads(query_parameters)
            if not isinstance(parameters, dict):
                raise ValueError()
        except ValueError:
            raise HTTPException(400, "query_parameters must be a JSON object")
        query = await stored_payload(
            qualified_query_name,
            version,
            StoredQueryParameters(
                query_parameters=parameters, fetch=fetch, offset=offset
            ),
            db,
        )
        return await _execute(query, request, response, db, None)

    return router
