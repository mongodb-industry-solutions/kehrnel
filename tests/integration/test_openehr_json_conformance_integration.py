"""JSON behavior beyond method/path coverage, against a disposable replica set."""

import asyncio
from copy import deepcopy
from pathlib import Path
from uuid import uuid4

import pytest
from test_openehr_rest_integration import api, composition, audit, version, pytestmark
from kehrnel.api.domains.openehr.validation import validate_rm
from kehrnel.engine.domains.openehr.simplified import SimplifiedCompositionCodec


@pytest.mark.asyncio
async def test_invalid_canonical_writes_have_no_side_effects(api):
    http, db, ehr = api
    url = f"/openehr/v1/ehr/{ehr}/composition"
    before = await db.contributions.count_documents({})
    for field in (
        "language",
        "territory",
        "category",
        "composer",
        "name",
        "archetype_node_id",
    ):
        value = composition()
        del value[field]
        response = await http.post(url, json=value)
        assert response.status_code == 422, response.text
    value = composition()
    value["archetype_details"]["template_id"]["value"] = "unregistered"
    assert (await http.post(url, json=value)).status_code == 422
    value = composition()
    value["category"]["defining_code"]["code_string"] = "431"
    assert (await http.post(url, json=value)).status_code == 422
    assert await db.compositions.count_documents({}) == 0
    assert await db.compositions_rps.count_documents({}) == 0
    assert await db.contributions.count_documents({}) == before


@pytest.mark.asyncio
async def test_inline_tags_are_atomic_and_version_scoped(api):
    http, db, ehr = api
    root = f"/openehr/v1/ehr/{ehr}/composition"
    made = await http.post(
        root,
        json=composition(),
        headers={
            "Prefer": "return=representation",
            "openehr-item-tag": 'key="category",value="final"',
            "openehr-version-item-tag": 'key="reviewed",value="false"',
        },
    )
    assert made.status_code == 201, made.text
    uid = made.json()["uid"]["value"]
    base = uid.split("::")[0]
    assert (await http.get(f"{root}/{base}/tags")).json()[0]["value"] == "final"
    assert (await http.get(f"{root}/{uid}/tags")).json()[0]["value"] == "false"
    updated = await http.put(
        f"{root}/{base}",
        json=composition(),
        headers={
            "If-Match": made.headers["etag"],
            "Prefer": "return=representation",
            "openehr-item-tag": "",
            "openehr-version-item-tag": 'key="reviewed",value="true"',
        },
    )
    assert updated.status_code == 200, updated.text
    assert (await http.get(f"{root}/{base}/tags")).json() == []
    assert (await http.get(f"{root}/{uid}/tags")).json()[0]["value"] == "false"
    uid2 = updated.json()["uid"]["value"]
    assert (await http.get(f"{root}/{uid2}/tags")).json()[0]["value"] == "true"
    failed = await http.put(
        f"{root}/{base}",
        json=composition(),
        headers={
            "If-Match": made.headers["etag"],
            "openehr-item-tag": 'key="must_not_commit"',
        },
    )
    assert failed.status_code == 412
    assert (await http.get(f"{root}/{base}/tags")).json() == []


@pytest.mark.asyncio
async def test_inactive_ehr_blocks_content_but_status_can_reopen_it(api):
    http, db, ehr = api
    root = f"/openehr/v1/ehr/{ehr}"
    read = await http.get(root + "/ehr_status")
    body = read.json()
    body.pop("uid")  # optional on input; the server assigns the next version
    body["is_modifiable"] = False
    body["name"] = {"_type": "DV_TEXT", "value": "Closed record"}
    closed = await http.put(
        root + "/ehr_status",
        json=body,
        headers={
            "If-Match": read.headers["etag"],
            "Prefer": "return=representation",
            "openehr-item-tag": 'key="inactive"',
        },
    )
    assert closed.status_code == 200, closed.text
    assert closed.json()["name"] == body["name"]
    assert (
        await http.post(root + "/composition", json=composition())
    ).status_code == 409
    folder = {
        "_type": "FOLDER",
        "name": {"_type": "DV_TEXT", "value": "Visits"},
        "archetype_node_id": "openEHR-EHR-FOLDER.directory.v1",
    }
    assert (await http.post(root + "/directory", json=folder)).status_code == 409
    assert (
        await http.post(
            root + "/contribution",
            json={"audit": audit(), "versions": [version(composition())]},
        )
    ).status_code == 409
    body["is_modifiable"] = True
    opened = await http.post(
        root + "/contribution",
        json={
            "audit": audit(),
            "versions": [version(body, closed.json()["uid"]["value"], "251")],
        },
    )
    assert opened.status_code == 201, opened.text
    assert (
        await http.post(root + "/composition", json=composition())
    ).status_code == 201


@pytest.mark.asyncio
async def test_signature_and_attestation_round_trip(api):
    http, db, ehr = api
    entry = version(composition())
    entry["signature"] = "opaque-signature-data"
    entry["attestations"] = [
        {
            **audit(),
            "_type": "UPDATE_ATTESTATION",
            "reason": {"_type": "DV_TEXT", "value": "Reviewed"},
            "is_pending": False,
            "proof": "opaque-proof",
        }
    ]
    root = f"/openehr/v1/ehr/{ehr}"
    made = await http.post(
        root + "/contribution",
        json={"audit": audit(), "versions": [entry]},
        headers={"Prefer": "return=representation"},
    )
    assert made.status_code == 201, made.text
    uid = made.json()["versions"][0]["id"]["value"]
    response = await http.get(
        root + "/versioned_composition/" + uid.split("::")[0] + "/version/" + uid
    )
    assert response.status_code == 200, response.text
    data = response.json()
    assert data["signature"] == entry["signature"]
    assert data["attestations"][0]["reason"] == entry["attestations"][0]["reason"]
    assert data["attestations"][0]["proof"] == "opaque-proof"
    assert data["attestations"][0]["time_committed"]["value"]
    validate_rm(data, "UMOriginalVersionOfComposition")


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "format,media",
    [
        ("STRUCTURED", "application/openehr.wt.structured+json"),
        ("FLAT", "application/openehr.wt.flat+json"),
    ],
)
async def test_simplified_compositions_use_standard_template_header(api, format, media):
    http, db, ehr = api
    codec = SimplifiedCompositionCodec.from_opt(
        (Path(__file__).parents[1] / "fixtures/openehr_rest/vitals.opt").read_text()
    )
    source = composition()
    encoded = codec.encode(source, format=format)
    made = await http.post(
        f"/openehr/v1/ehr/{ehr}/composition",
        json=encoded,
        headers={
            "Content-Type": media,
            "Accept": "application/json",
            "openehr-template-id": "Vitals.test",
            "Prefer": "return=representation",
        },
    )
    assert made.status_code == 201, made.text
    stored = made.json()
    assert stored["context"] == source["context"]
    validate_rm(stored, "Composition")
    retrieved = await http.get(
        f"/openehr/v1/ehr/{ehr}/composition/{stored['uid']['value']}",
        headers={"Accept": media},
    )
    assert retrieved.status_code == 200, retrieved.text
    assert retrieved.headers["content-type"].startswith(media)


@pytest.mark.asyncio
async def test_status_updates_cannot_overwrite_a_concurrent_version(api):
    http, db, ehr = api
    url = f"/openehr/v1/ehr/{ehr}/ehr_status"
    read = await http.get(url)
    body = read.json()
    responses = await asyncio.gather(
        *(
            http.put(
                url,
                json=body,
                headers={
                    "If-Match": read.headers["etag"],
                    "Prefer": "return=representation",
                },
            )
            for _ in range(2)
        )
    )
    assert sorted(r.status_code for r in responses) == [200, 412], [
        r.text for r in responses
    ]


@pytest.mark.asyncio
async def test_ingest_stores_bson_dates_and_exports_original_iso_strings(api):
    from datetime import datetime

    http, db, ehr = api
    timestamp = "2026-10-14T09:20:10.904016839+05:30"
    url = f"/openehr/v1/ehr/{ehr}/composition"
    made = await http.post(
        url, json=composition(timestamp), headers={"Prefer": "return=representation"}
    )
    assert made.status_code == 201, made.text
    uid = made.json()["uid"]["value"]
    stored = await db.compositions.find_one({"_id": uid})
    instant = stored["data"]["context"]["start_time"]["value"]
    assert isinstance(instant, datetime)
    assert instant.microsecond == 904000 and instant.hour == 3
    projected = await db.compositions_rps.find_one({"_id": uid})
    assert any(
        isinstance(
            node.get("data", {}).get("context", {}).get("start_time", {}).get("value"),
            datetime,
        )
        for node in projected["cn"]
    )
    read = await http.get(url + "/" + uid)
    assert read.status_code == 200
    assert read.json()["context"]["start_time"]["value"] == timestamp
    assert "_rps_original_value" not in read.text


@pytest.mark.asyncio
async def test_invalid_dates_and_nonfinite_numbers_are_rejected_before_writes(api):
    http, db, ehr = api
    url = f"/openehr/v1/ehr/{ehr}/composition"
    for timestamp in (
        "2026-02-30T12:00:00Z",
        "not-a-timestamp",
        "2026-10-14T29:00:00Z",
    ):
        reply = await http.post(url, json=composition(timestamp))
        assert reply.status_code == 422, reply.text
    import json

    raw = json.dumps(composition()).replace('"COMPOSITION"', "NaN", 1)
    assert (
        await http.post(url, content=raw, headers={"Content-Type": "application/json"})
    ).status_code == 400
    assert await db.compositions.count_documents({}) == 0


@pytest.mark.asyncio
async def test_directory_deletion_is_visible_at_time_and_keeps_history(api):
    from datetime import datetime, timezone, timedelta

    http, db, ehr = api
    url = f"/openehr/v1/ehr/{ehr}/directory"
    folder = {
        "_type": "FOLDER",
        "archetype_node_id": "openEHR-EHR-FOLDER.directory.v1",
        "name": {"_type": "DV_TEXT", "value": "Visits"},
    }
    made = await http.post(
        url, json=folder, headers={"Prefer": "return=representation"}
    )
    assert made.status_code == 201, made.text
    uid = made.json()["uid"]["value"]
    assert (
        await http.delete(url, headers={"If-Match": made.headers["etag"]})
    ).status_code == 204
    assert (await http.get(url)).status_code == 204
    future = (datetime.now(timezone.utc) + timedelta(seconds=1)).isoformat()
    assert (await http.get(url, params={"version_at_time": future})).status_code == 204
    assert (await http.get(url + "/" + uid)).status_code == 200
    contribution = await db.contributions.find_one(
        {"ehr_id": ehr, "versions.target_type": "FOLDER"}
    )
    deleted = contribution["versions"][0]
    assert deleted["preceding_version_uid"] == uid
    assert deleted["uid"]["value"].endswith("::2")


@pytest.mark.asyncio
async def test_version_order_survives_millisecond_ties_and_double_digit_versions(api):
    from datetime import datetime, timezone

    http, db, ehr = api
    root = f"/openehr/v1/ehr/{ehr}"
    response = await http.post(
        root + "/composition",
        json=composition(),
        headers={"Prefer": "return=representation"},
    )
    first = response.json()["uid"]["value"]
    base = first.split("::")[0]
    for i in range(2, 12):
        response = await http.put(
            root + "/composition/" + base,
            json=composition(),
            headers={
                "Prefer": "return=representation",
                "If-Match": response.headers["etag"],
            },
        )
        assert response.status_code == 200, response.text
        assert response.json()["uid"]["value"].endswith("::" + str(i))
    instant = datetime(2026, 1, 1, tzinfo=timezone.utc)
    await db.contributions.update_many(
        {"ehr_id": ehr}, {"$set": {"audit.time_committed": instant}}
    )
    await db.compositions.update_many(
        {"ehr_id": ehr}, {"$set": {"time_created": instant}}
    )
    read = await http.get(root + "/composition/" + base)
    assert read.json()["uid"]["value"].endswith("::11")
    versioned = root + "/versioned_composition/" + base
    at_time = await http.get(
        versioned + "/version", params={"version_at_time": instant.isoformat()}
    )
    assert at_time.json()["uid"]["value"].endswith("::11")
    history = (await http.get(versioned + "/revision_history")).json()["items"]
    assert [int(v["version_id"]["value"].rsplit("::", 1)[-1]) for v in history] == list(
        range(1, 12)
    )
    failed = await http.put(
        root + "/composition/" + base,
        json=composition(),
        headers={"If-Match": '"' + first + '"'},
    )
    assert failed.status_code == 412


@pytest.mark.asyncio
async def test_concurrent_composition_updates_commit_once(api):
    http, db, ehr = api
    url = f"/openehr/v1/ehr/{ehr}/composition"
    made = await http.post(
        url, json=composition(), headers={"Prefer": "return=representation"}
    )
    base = made.json()["uid"]["value"].split("::")[0]
    results = await asyncio.gather(
        *(
            http.put(
                url + "/" + base,
                json=composition(),
                headers={
                    "If-Match": made.headers["etag"],
                    "Prefer": "return=representation",
                },
            )
            for _ in range(2)
        )
    )
    assert sorted(r.status_code for r in results) == [200, 412], [
        (r.status_code, r.text) for r in results
    ]
    assert await db.compositions.count_documents({"ehr_id": ehr}) == 2


@pytest.mark.asyncio
async def test_duplicate_subjects_cannot_be_created_concurrently(api):
    http, db, ehr = api
    body = (await http.get(f"/openehr/v1/ehr/{ehr}/ehr_status")).json()
    body.pop("uid")
    body["subject"] = {
        "_type": "PARTY_SELF",
        "external_ref": {
            "id": {"_type": "HIER_OBJECT_ID", "value": str(uuid4())},
            "namespace": "test",
            "type": "PERSON",
        },
    }
    replies = await asyncio.gather(
        *(http.post("/openehr/v1/ehr", json=body) for _ in range(2))
    )
    assert sorted(r.status_code for r in replies) == [201, 409], [
        (r.status_code, r.text) for r in replies
    ]
    assert (
        await db.ehr.count_documents(
            {
                "ehr_status.subject.external_ref.id.value": body["subject"][
                    "external_ref"
                ]["id"]["value"]
            }
        )
        == 1
    )


@pytest.mark.asyncio
async def test_inline_tags_are_returned_when_reading_resources(api):
    http, db, ehr = api
    root = f"/openehr/v1/ehr/{ehr}"
    headers = {
        "Prefer": "return=representation",
        "openehr-item-tag": 'key="category",value="final"',
        "openehr-version-item-tag": 'key="review",value="approved"',
    }
    comp = await http.post(root + "/composition", json=composition(), headers=headers)
    assert comp.status_code == 201, comp.text
    read = await http.get(root + "/composition/" + comp.json()["uid"]["value"])
    assert read.headers["openehr-item-tag"] == headers["openehr-item-tag"]
    assert (
        read.headers["openehr-version-item-tag"] == headers["openehr-version-item-tag"]
    )
    status = await http.get(root + "/ehr_status")
    modified = await http.put(
        root + "/ehr_status",
        json=status.json(),
        headers={**headers, "If-Match": status.headers["etag"]},
    )
    assert modified.status_code == 200, modified.text
    for url in (
        root + "/ehr_status",
        root + "/ehr_status/" + modified.json()["uid"]["value"],
    ):
        read = await http.get(url)
        assert read.headers["openehr-item-tag"] == headers["openehr-item-tag"]
        assert (
            read.headers["openehr-version-item-tag"]
            == headers["openehr-version-item-tag"]
        )


@pytest.mark.asyncio
async def test_recreated_directory_wins_over_tombstone_in_same_millisecond(api):
    from datetime import datetime, timezone

    http, db, ehr = api
    url = f"/openehr/v1/ehr/{ehr}/directory"
    folder = {
        "name": {"_type": "DV_TEXT", "value": "Visits"},
        "archetype_node_id": "openEHR-EHR-FOLDER.directory.v1",
    }
    first = await http.post(
        url, json=folder, headers={"Prefer": "return=representation"}
    )
    assert first.status_code == 201, first.text
    assert (
        await http.delete(url, headers={"If-Match": first.headers["etag"]})
    ).status_code == 204
    second = await http.post(
        url, json=folder, headers={"Prefer": "return=representation"}
    )
    assert second.status_code == 201, second.text
    instant = datetime(2026, 1, 1, tzinfo=timezone.utc)
    await db.contributions.update_many(
        {"ehr_id": ehr}, {"$set": {"audit.time_committed": instant}}
    )
    read = await http.get(url, params={"version_at_time": instant.isoformat()})
    assert read.status_code == 200, read.text
    assert read.json()["uid"]["value"] == second.json()["uid"]["value"]
