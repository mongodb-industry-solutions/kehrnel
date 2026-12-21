"""Exercise every published EHR operation and validate its JSON success schema."""

from uuid import uuid4
from copy import deepcopy
import pytest
from jsonschema import Draft4Validator

from test_openehr_rest_integration import api, composition, audit, version, pytestmark
from kehrnel.api.domains.openehr.validation import specification, operation_contract


@pytest.mark.asyncio
async def test_all_ehr_operations_follow_the_published_json_contract(api):
    http, db, fixture_ehr = api
    document = specification()
    exercised = set()

    async def call(method, route, values=None, **kwargs):
        contract = operation_contract(method, route)
        assert contract is not None, (method, route)
        path = route
        for key, value in (values or {}).items():
            path = path.replace("{" + key + "}", value)
        headers = {"Prefer": "return=representation", **kwargs.pop("headers", {})}
        result = await http.request(
            method, "/openehr/v1" + path, headers=headers, **kwargs
        )
        assert result.status_code < 300, (
            contract["operationId"],
            result.status_code,
            result.text,
        )
        assert str(result.status_code) in contract["responses"], (
            contract["operationId"],
            result.status_code,
        )
        response = contract["responses"][str(result.status_code)]
        if "$ref" in response:
            response = document["components"]["responses"][
                response["$ref"].rsplit("/", 1)[-1]
            ]
        schema = response.get("content", {}).get("application/json", {}).get("schema")
        if schema and result.content:
            root = {"allOf": [schema], "components": document["components"]}
            errors = list(Draft4Validator(root).iter_errors(result.json()))

            def leaves(error):
                return (
                    [leaf for child in error.context for leaf in leaves(child)]
                    if error.context
                    else [(list(error.absolute_path), error.message)]
                )

            assert not errors, (
                contract["operationId"],
                [item for error in errors for item in leaves(error)],
            )
        exercised.add(contract["operationId"])
        return result

    subject_id = str(uuid4())
    status_body = {
        "_type": "EHR_STATUS",
        "name": {"_type": "DV_TEXT", "value": "EHR status"},
        "archetype_node_id": "openEHR-EHR-EHR_STATUS.generic.v1",
        "is_modifiable": True,
        "is_queryable": True,
        "subject": {
            "_type": "PARTY_SELF",
            "external_ref": {
                "id": {"_type": "HIER_OBJECT_ID", "value": subject_id},
                "namespace": "test",
                "type": "PERSON",
            },
        },
    }
    made = await call("POST", "/ehr", json=status_body)
    ids = {"ehr_id": made.json()["ehr_id"]["value"]}
    await call("PUT", "/ehr/{ehr_id}", {"ehr_id": str(uuid4())})
    await call("GET", "/ehr/{ehr_id}", ids)
    await call(
        "GET", "/ehr", params={"subject_id": subject_id, "subject_namespace": "test"}
    )

    current = await call("GET", "/ehr/{ehr_id}/ehr_status", ids)
    status_uid = current.json()["uid"]["value"]
    await call(
        "PUT",
        "/ehr/{ehr_id}/ehr_status",
        ids,
        json=status_body,
        headers={"If-Match": current.headers["etag"]},
    )
    await call(
        "GET",
        "/ehr/{ehr_id}/ehr_status/{version_uid}",
        {**ids, "version_uid": status_uid},
    )
    for suffix in ("", "/revision_history", "/version"):
        await call("GET", "/ehr/{ehr_id}/versioned_ehr_status" + suffix, ids)
    await call(
        "GET",
        "/ehr/{ehr_id}/versioned_ehr_status/version/{version_uid}",
        {**ids, "version_uid": status_uid},
    )

    comp = await call("POST", "/ehr/{ehr_id}/composition", ids, json=composition())
    uid = comp.json()["uid"]["value"]
    cids = {
        **ids,
        "uid_based_id": uid.split("::")[0],
        "versioned_object_uid": uid.split("::")[0],
        "version_uid": uid,
    }
    await call("GET", "/ehr/{ehr_id}/composition/{uid_based_id}", cids)
    updated = await call(
        "PUT",
        "/ehr/{ehr_id}/composition/{uid_based_id}",
        cids,
        json=composition(),
        headers={"If-Match": comp.headers["etag"]},
    )
    for suffix in ("", "/revision_history", "/version", "/version/{version_uid}"):
        await call(
            "GET",
            "/ehr/{ehr_id}/versioned_composition/{versioned_object_uid}" + suffix,
            cids,
        )

    folder = {
        "_type": "FOLDER",
        "archetype_node_id": "openEHR-EHR-FOLDER.directory.v1",
        "name": {"_type": "DV_TEXT", "value": "Visits"},
    }
    directory = await call("POST", "/ehr/{ehr_id}/directory", ids, json=folder)
    await call("GET", "/ehr/{ehr_id}/directory", ids)
    await call(
        "GET",
        "/ehr/{ehr_id}/directory/{version_uid}",
        {**ids, "version_uid": directory.json()["uid"]["value"]},
    )
    changed = await call(
        "PUT",
        "/ehr/{ehr_id}/directory",
        ids,
        json=folder,
        headers={"If-Match": directory.headers["etag"]},
    )
    await call(
        "DELETE",
        "/ehr/{ehr_id}/directory",
        ids,
        headers={"If-Match": changed.headers["etag"]},
    )

    contribution = await call(
        "POST",
        "/ehr/{ehr_id}/contribution",
        ids,
        json={"audit": audit(), "versions": [version(composition())]},
    )
    await call(
        "GET",
        "/ehr/{ehr_id}/contribution/{contribution_uid}",
        {**ids, "contribution_uid": contribution.json()["uid"]["value"]},
    )

    for resource, target in (("composition", uid), ("ehr_status", status_uid)):
        path = "/ehr/{ehr_id}/" + resource + "/{uid_based_id}/tags"
        target_ids = {**ids, "uid_based_id": target, "key": "review"}
        await call(
            "PUT", path, target_ids, json=[{"key": "review", "value": "complete"}]
        )
        await call("GET", path, target_ids)
        await call("DELETE", path + "/{key}", target_ids)
    await call("GET", "/ehr/{ehr_id}/tags", ids)
    await call(
        "DELETE",
        "/ehr/{ehr_id}/composition/{uid_based_id}",
        {**cids, "uid_based_id": updated.json()["uid"]["value"]},
    )
    expected = {
        operation["operationId"]
        for methods in document["paths"].values()
        for method, operation in methods.items()
        if method in {"get", "post", "put", "delete"}
    }
    assert exercised == expected
