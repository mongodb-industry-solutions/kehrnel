"""Upgrade compatibility with persisted versions, independently of new-write fixtures."""
from copy import deepcopy
from datetime import datetime, timezone

import pytest
from tests.integration.test_openehr_rest_integration import api, pytestmark, audit, version
from kehrnel.engine.domains.openehr.simplified import SimplifiedCompositionCodec, STRUCTURED, FLAT
from kehrnel.engine.domains.openehr.simplified.codec import structured_to_flat
from kehrnel.engine.domains.openehr.testing.structured import datatype_cases, datatype_expected, datatype_payload, datatype_template


def identifier_case():
    return next(c for c in datatype_cases() if c["rmType"] == "DV_IDENTIFIER")


async def snapshot(db):
    return {name: await db[name].find({}).sort("_id", 1).to_list(None)
            for name in await db.list_collection_names()}


@pytest.mark.asyncio
@pytest.mark.parametrize("with_metadata", [False, True])
async def test_prior_release_versions_read_in_all_formats_without_mutation(api, with_metadata):
    http, db, ehr = api
    codec = SimplifiedCompositionCodec.from_opt(datatype_template())
    await db.templates.insert_one({"_id": codec.template.template_id,
        "template_format": "adl1.4", "content": datatype_template()})
    source = datatype_expected(identifier_case())
    root = f"/openehr/v1/ehr/{ehr}/composition"
    first = await http.post(root, json=source, headers={"Prefer": "return=representation"})
    assert first.status_code == 201, first.text
    uid1 = first.json()["uid"]["value"]
    base = uid1.split("::")[0]
    source["content"][0]["data"]["items"][0]["value"]["id"] = "later-valid-id"
    second = await http.put(root+"/"+base, json=source,
        headers={"If-Match": first.headers["etag"], "Prefer": "return=representation"})
    assert second.status_code == 200, second.text
    uid2 = second.json()["uid"]["value"]
    # Simulate data already admitted by a prior release. Never run this against
    # an operator database: api creates/drops only its isolated rest_contract DB.
    for uid, year in [(uid1, 2024), (uid2, 2025)]:
        values = {"data.content.0.data.items.0.value.id": "",
                  "time_created": datetime(year, 1, 1, tzinfo=timezone.utc)}
        if with_metadata:
            values["source_metadata"] = {"template_source_digest": codec.template.source_digest,
                "context": {"tags": [{"tag": "origin", "value": "older-release"}]}}
        await db.compositions.update_one({"_id": uid}, {"$set": values})
        await db.contributions.update_one({"versions.uid.value": uid},
            {"$set": {"audit.time_committed": datetime(year, 1, 1, tzinfo=timezone.utc)}})
    before = await snapshot(db)
    for suffix, params, expected_uid in [(uid1, {}, uid1), (base, {}, uid2),
        (base, {"version_at_time": "2024-06-01T00:00:00Z"}, uid1)]:
        canonical = await http.get(root+"/"+suffix, params=params,
                                   headers={"Accept": "application/json"})
        assert canonical.status_code == 200, canonical.text
        assert canonical.json()["uid"]["value"] == expected_uid
        assert canonical.json()["content"][0]["data"]["items"][0]["value"]["id"] == ""
        for media in (STRUCTURED, FLAT):
            read = await http.get(root+"/"+suffix, params=params, headers={"Accept": media})
            assert read.status_code == 200, read.text
            assert read.headers["content-type"].startswith(media)
            for key in ("etag", "last-modified", "location", "vary"):
                assert read.headers[key] == canonical.headers[key]
            if media == STRUCTURED:
                identifier = read.json()["structured_contract"]["values"][0]["dv_identifier"][0]
                assert identifier == {"": "", "|issuer": "example-registry",
                    "|assigner": "example-service", "|type": "local-id"}
                if with_metadata:
                    assert read.json()["ctx"]["tags"][0]["value"] == "older-release"
            else:
                assert read.json()["structured_contract/values/dv_identifier"] == ""
                assert read.json()["structured_contract/values/dv_identifier|issuer"] == "example-registry"
                if with_metadata:
                    assert read.json()["ctx/tags"][0]["value"] == "older-release"
    assert await snapshot(db) == before
    # The read policy must not become a write-validation bypass.
    invalid = (await http.get(root+"/"+uid2)).json()
    for method, url, headers in [("POST", root, {}),
            ("PUT", root+"/"+base, {"If-Match": second.headers["etag"]})]:
        result = await http.request(method, url, json=invalid, headers=headers)
        assert result.status_code == 422, result.text
    contributed = await http.post(f"/openehr/v1/ehr/{ehr}/contribution",
        json={"audit": audit(), "versions": [version(invalid)]})
    assert contributed.status_code == 400, contributed.text
    assert contributed.json()["detail"]["code"] == "OPENEHR_RM_VALIDATION_FAILED"
    assert contributed.json()["detail"]["issues"][0]["message"].endswith("id_not_empty")
    for format, media in [("STRUCTURED", STRUCTURED), ("FLAT", FLAT)]:
        raw = datatype_payload(identifier_case(), {"|raw": invalid["content"][0]["data"]["items"][0]["value"]})
        if format == "FLAT":
            raw = structured_to_flat(raw, codec.template)
        rejected = await http.post(root, json=raw,
            headers={"Content-Type": media, "openehr-template-id": codec.template.template_id})
        assert rejected.status_code == 422, rejected.text
    assert await snapshot(db) == before
