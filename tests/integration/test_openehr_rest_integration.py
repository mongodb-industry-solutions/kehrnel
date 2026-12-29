"""End-to-end REST writes against a disposable MongoDB replica set."""

from copy import deepcopy
import os
import json
from pathlib import Path
from uuid import uuid4

import httpx
import pytest
import pytest_asyncio
from fastapi import FastAPI
from motor.motor_asyncio import AsyncIOMotorClient

from kehrnel.api.bridge.app.core.config import settings
from kehrnel.api.bridge.app.core.config_models import CompositionCollectionNames
from kehrnel.api.bridge.app.core.database import get_mongodb_ehr_db
from kehrnel.api.domains.openehr.composition.dependencies import get_composition_config
from kehrnel.api.domains.openehr.composition.routes import get_flattener
from kehrnel.api.domains.openehr.ehr.service import create_ehr
from kehrnel.api.domains.openehr.rest import build_rest_router

URI = os.getenv("OPENEHR_REST_TEST_MONGO_URI")
pytestmark = pytest.mark.skipif(
    not URI, reason="Set OPENEHR_REST_TEST_MONGO_URI to a disposable replica set"
)


class Flattener:
    def transform_composition(self, raw):
        return {
            "_id": raw["_id"],
            "comp_id": raw["_id"],
            "ehr_id": raw["ehr_id"],
            "cn": [],
        }, None


@pytest_asyncio.fixture
async def api(monkeypatch):
    client = AsyncIOMotorClient(URI, serverSelectionTimeoutMS=3000)
    db = client["rest_contract_" + uuid4().hex]
    monkeypatch.setattr(settings, "EHR_COLL_NAME", "ehr")
    monkeypatch.setattr(settings, "EHR_CONTRIBUTIONS_COLL", "contributions")
    config = CompositionCollectionNames(
        database=db.name,
        compositions="compositions",
        flatten_compositions="compositions_rps",
        search_compositions="compositions_search",
        contributions="contributions",
        ehr="ehr",
        dictionaries="_codes",
    )
    app = FastAPI(root_path="/gateway")
    app.include_router(build_rest_router())
    app.dependency_overrides[get_mongodb_ehr_db] = lambda: db
    app.dependency_overrides[get_composition_config] = lambda: config
    from kehrnel.engine.strategies.openehr.rps_dual.ingest.flattener import (
        CompositionFlattener,
    )

    flattener = CompositionFlattener(
        None,
        {"apply_shortcuts": False},
        "",
        mappings_content={},
        coding_opts={
            "arcodes": {"strategy": "literal"},
            "atcodes": {"strategy": "literal"},
        },
    )
    app.dependency_overrides[get_flattener] = lambda: flattener
    await db.templates.insert_one(
        {
            "_id": "Vitals.test",
            "template_format": "adl1.4",
            "content": (
                Path(__file__).parents[1] / "fixtures/openehr_rest/vitals.opt"
            ).read_text(),
        }
    )
    ehr = await create_ehr(db)
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as http:
        try:
            yield http, db, ehr.ehr_id.value
        finally:
            await client.drop_database(db.name)
            client.close()


def composition(timestamp="2026-12-17T00:00:00+05:30"):
    payload = json.loads(
        (
            Path(__file__).parents[1] / "fixtures/openehr_rest/composition.json"
        ).read_text()
    )
    payload["context"]["start_time"]["value"] = timestamp
    return payload


@pytest.mark.asyncio
async def test_composition_lifecycle_timestamps_location_and_stale_updates(api):
    http, db, ehr = api
    url = f"/openehr/v1/ehr/{ehr}/composition"
    payload = composition()
    created = await http.post(
        url, json=payload, headers={"Prefer": "return=representation"}
    )
    assert created.status_code == 201, created.text
    uid = created.json()["uid"]["value"]
    base = uid.split("::")[0]
    assert created.headers["location"] == f"/gateway{url}/{uid}"
    assert created.json()["context"] == payload["context"]
    read = await http.get(f"{url}/{uid}")
    assert read.json() == created.json()
    modified = deepcopy(payload)
    modified["context"]["start_time"]["value"] = "2026-10-14T09:20:10.904016839Z"
    updated = await http.put(
        f"{url}/{base}",
        json=modified,
        headers={
            "If-Match": created.headers["etag"],
            "Prefer": "return=representation",
        },
    )
    assert updated.status_code == 200, updated.text
    assert updated.json()["uid"]["value"].endswith("::2")
    assert updated.json()["context"] == modified["context"]
    stale = await http.put(
        f"{url}/{base}", json=modified, headers={"If-Match": created.headers["etag"]}
    )
    assert stale.status_code == 412, stale.text
    assert await db.compositions.count_documents({}) == 2
    deleted = await http.delete(f"{url}/{updated.json()['uid']['value']}")
    assert deleted.status_code == 204, deleted.text
    assert (await http.get(f"{url}/{base}")).status_code == 204
    assert (await http.get(f"{url}/{uid}")).status_code == 200
    version_url = f"/openehr/v1/ehr/{ehr}/versioned_composition/{base}"
    head = await http.get(version_url + "/version")
    assert head.status_code == 200, head.text
    assert head.json()["lifecycle_state"]["defining_code"]["code_string"] == "523"
    assert "data" not in head.json()  # Deleted ORIGINAL_VERSION has no data.
    assert (await http.get(version_url)).status_code == 200
    assert len((await http.get(version_url + "/revision_history")).json()["items"]) == 3
    assert await db.compositions_rps.count_documents({}) == 0
    minimal = await http.post(url, json=payload)
    assert minimal.status_code == 201 and not minimal.content


def audit(change="249"):
    return {
        "change_type": {
            "value": "ignored display",
            "defining_code": {
                "terminology_id": {"value": "openehr"},
                "code_string": change,
            },
        },
        "committer": {"_type": "PARTY_IDENTIFIED", "name": "Test operator"},
    }


def version(data, prior=None, change="249"):
    item = {
        "data": data,
        "commit_audit": audit(change),
        "lifecycle_state": {
            "value": "complete",
            "defining_code": {
                "terminology_id": {"value": "openehr"},
                "code_string": "532",
            },
        },
    }
    if prior:
        item["preceding_version_uid"] = {"value": prior}
    return item


@pytest.mark.asyncio
async def test_contribution_batch_is_atomic_and_retry_conflicts(api):
    http, db, ehr = api
    url = f"/openehr/v1/ehr/{ehr}/contribution"
    payload = {
        "uid": {"value": str(uuid4())},
        "audit": audit(),
        "versions": [version(composition()), version(composition())],
    }
    created = await http.post(
        url, json=payload, headers={"Prefer": "return=representation"}
    )
    assert created.status_code == 201, created.text
    assert created.json()["uid"]["value"] == payload["uid"]["value"]
    assert len(created.json()["versions"]) == 2
    assert await db.compositions.count_documents({}) == 2
    retrieved = await http.get(url + "/" + payload["uid"]["value"])
    assert retrieved.json() == created.json()
    duplicate = await http.post(url, json=payload)
    assert duplicate.status_code == 409, duplicate.text
    assert await db.compositions.count_documents({}) == 2
    # First member is valid; second member fails after the transaction begins.
    invalid = {
        "audit": audit(),
        "versions": [
            version(composition()),
            version(composition(), "missing::server::1", "251"),
        ],
    }
    failed = await http.post(url, json=invalid)
    assert failed.status_code == 404, failed.text
    assert await db.compositions.count_documents({}) == 2
    assert await db.contributions.count_documents({}) == 2  # Initial EHR + one batch.


@pytest.mark.asyncio
async def test_tags_keep_object_and_version_scope_separate(api):
    http, db, ehr = api
    resource = f"/openehr/v1/ehr/{ehr}/composition"
    res = await http.post(
        resource, json=composition(), headers={"Prefer": "return=representation"}
    )
    uid = res.json()["uid"]["value"]
    base = uid.split("::")[0]
    tags = [
        {
            "key": "flag",
            "value": "follow-up",
            "target_path": "/context/start_time/value",
        }
    ]
    stored = await http.put(
        f"{resource}/{base}/tags",
        json=tags,
        headers={"Prefer": "return=representation"},
    )
    assert stored.status_code == 200, stored.text
    assert stored.json()[0]["target"]["id"]["value"] == base
    assert (await http.get(f"{resource}/{uid}/tags")).json() == []
    assert (
        len(
            (
                await http.get(
                    f"/openehr/v1/ehr/{ehr}/tags",
                    params={"tag_key": "flag", "tag_value": "follow-up"},
                )
            ).json()
        )
        == 1
    )
    assert (
        await http.get(f"/openehr/v1/ehr/{ehr}/tags", params={"tag_value": "unrelated"})
    ).json() == []
    assert (await http.put(f"{resource}/{base}/tags", json=[])).status_code == 204
    assert (await http.get(f"{resource}/{base}/tags")).json() == []
    assert (
        await http.get(f"/openehr/v1/ehr/missing/composition/{base}/tags")
    ).status_code == 404


@pytest.mark.asyncio
async def test_ehr_status_directory_and_contribution_version_audits(api):
    http, db, ehr = api
    url = f"/openehr/v1/ehr/{ehr}"
    status_read = await http.get(url + "/ehr_status")
    assert status_read.status_code == 200, status_read.text
    status = status_read.json()
    prior = status["uid"]["value"]
    status["is_queryable"] = False
    folder = {
        "_type": "FOLDER",
        "archetype_node_id": "openEHR-EHR-FOLDER.directory.v1",
        "name": {"_type": "DV_TEXT", "value": "Visits"},
    }
    status_version = version(status, prior, "251")
    status_version["commit_audit"]["committer"]["name"] = "Status editor"
    result = await http.post(
        url + "/contribution",
        json={"audit": audit(), "versions": [status_version, version(folder)]},
        headers={"Prefer": "return=representation"},
    )
    assert result.status_code == 201, result.text
    latest = await http.get(url + "/ehr_status")
    assert latest.json()["is_queryable"] is False
    original = await http.get(url + "/versioned_ehr_status/version")
    assert original.status_code == 200, original.text
    assert original.json()["commit_audit"]["committer"]["name"] == "Status editor"
    assert "commit_audit" not in original.json()["data"]
    directory = await http.get(url + "/directory")
    assert directory.status_code == 200, directory.text
    assert directory.json()["name"]["value"] == "Visits"
    historical = await http.get(url + "/directory/" + directory.json()["uid"]["value"])
    assert historical.json() == directory.json()
    # Normal resource writes also honor comma-separated preferences.
    created = await http.post(
        "/openehr/v1/ehr", headers={"Prefer": "handling=strict, return=representation"}
    )
    assert created.status_code == 201, created.text
    assert created.json()["ehr_id"]["value"]
    assert created.json()["ehr_status"]["type"] == "EHR_STATUS"
    assert created.headers["preference-applied"] == "return=representation"


@pytest.mark.asyncio
async def test_query_json_contracts_and_parameter_forwarding(api, monkeypatch):
    from kehrnel.api.domains.openehr.aql import service
    from kehrnel.api.domains.openehr.aql.models import (
        QueryResponse,
        MetaData,
        StoredQuery,
    )

    http, db, ehr = api
    calls = []

    async def execute(q, url, db, **kwargs):
        calls.append(kwargs)
        return QueryResponse(
            q=q,
            meta=MetaData(href=url, executed_aql=q),
            columns=[
                {"name": "uid", "path": "c/uid/value"},
                {"name": "optional", "path": "c/context/location"},
            ],
            rows=[{"uid": "example::cdr.example.org::1"}],
        )

    async def stored(name, db):
        assert name == "org.example::by_id/1.0.0"
        return StoredQuery(
            name=name, query="SELECT c/uid/value AS uid FROM COMPOSITION c"
        )

    monkeypatch.setattr(service, "process_aql_query", execute)
    monkeypatch.setattr(service, "retrieve_stored_query", stored)
    q = "SELECT c/uid/value AS uid FROM COMPOSITION c"
    response = await http.post(
        "/openehr/v1/query/aql",
        json={"q": q, "query_parameters": {"id": "example"}, "fetch": 10, "offset": 2},
    )
    assert response.status_code == 200, response.text
    assert response.json()["rows"] == [["example::cdr.example.org::1", None]]
    assert calls[-1]["query_parameters"] == {"id": "example"}
    assert calls[-1]["fetch"] == 10 and calls[-1]["offset"] == 2
    compatible = await http.post("/openehr/v1/query", json={"q": q})
    assert set(compatible.json()) == {"aql", "executedAql", "resultSet", "meta"}
    assert compatible.json()["resultSet"] == [
        {"uid": "example::cdr.example.org::1", "optional": None}
    ]
    assert (
        await http.get(
            "/openehr/v1/query/aql", params={"q": q, "query_parameters": "[]"}
        )
    ).status_code == 400
    for method in (http.post, http.get):
        result = await method("/openehr/v1/query/org.example::by_id/1.0.0")
        assert result.status_code == 200, result.text
        assert result.json()["rows"] == response.json()["rows"]


@pytest.mark.asyncio
async def test_stored_query_versions_are_sorted_numerically(api):
    from kehrnel.api.domains.openehr.aql.repository import find_latest_stored_query

    http, db, ehr = api
    name = "org.example::observations"
    await db.stored_queries.insert_many(
        [
            {"_id": name + "/" + v, "query": "SELECT 1"}
            for v in ["1.2.3", "1.10.0", "2.0.0", "10.0.0"]
        ]
    )
    for supplied, expected in [(None, "10.0.0"), ("1", "1.10.0"), ("1.2", "1.2.3")]:
        result = await find_latest_stored_query(name, supplied, db)
        assert result["_id"] == name + "/" + expected
    assert await find_latest_stored_query("org.example::absent", None, db) is None
    assert (
        await http.get(f"/openehr/v1/ehr/{ehr}", headers={"Accept": "application/xml"})
    ).status_code == 406


@pytest.mark.asyncio
async def test_contribution_mixed_update_delete_and_malformed_audit(api):
    http, db, ehr = api
    base = f"/openehr/v1/ehr/{ehr}"
    first = await http.post(
        base + "/contribution",
        json={
            "audit": audit(),
            "versions": [version(composition()), version(composition())],
        },
        headers={"Prefer": "return=representation"},
    )
    ids = [item["id"]["value"] for item in first.json()["versions"]]
    removed = version(composition(), ids[1], "523")
    removed["lifecycle_state"] = {
        "value": "deleted",
        "defining_code": {"terminology_id": {"value": "openehr"}, "code_string": "523"},
    }
    changed = version(composition(), ids[0], "251")
    second = await http.post(
        base + "/contribution",
        json={"audit": audit(), "versions": [changed, removed]},
        headers={"Prefer": "return=representation"},
    )
    assert second.status_code == 201, second.text
    assert await db.compositions_rps.count_documents({}) == 1
    deleted_base = ids[1].split("::")[0]
    assert (await http.get(base + "/composition/" + deleted_base)).status_code == 204
    deletion = await http.get(
        base + "/versioned_composition/" + deleted_base + "/version"
    )
    assert deletion.status_code == 200, deletion.text
    assert (
        deletion.json()["commit_audit"]["change_type"]["defining_code"]["code_string"]
        == "523"
    )
    assert (await http.get(base + "/composition/" + ids[1])).status_code == 200
    malformed = version(composition())
    malformed["commit_audit"] = ["invalid"]
    rejected = await http.post(
        base + "/contribution", json={"audit": audit(), "versions": [malformed]}
    )
    assert rejected.status_code == 400, rejected.text
    assert await db.compositions.count_documents({}) == 3


@pytest.mark.asyncio
@pytest.mark.parametrize("format", ["STRUCTURED", "FLAT"])
async def test_simplified_placeholder_events_and_party_identifier_roundtrip(api, format):
    from kehrnel.engine.domains.openehr.simplified import SimplifiedCompositionCodec
    from kehrnel.engine.domains.openehr.simplified.codec import structured_to_flat
    from tests.unit.test_openehr_simplified_formats import fixture_opt

    http, db, ehr = api
    xml = fixture_opt(require_measurement=False)
    await db.templates.replace_one({"_id": "Vitals.test"}, {
        "_id": "Vitals.test", "template_format": "adl1.4", "content": xml,
    })
    codec = SimplifiedCompositionCodec.from_opt(xml)
    payload = {
        "ctx": {"language": "en", "territory": "GB", "composer_name": "Test clinician"},
        "vitals_test": {
            "context": [{
                "start_time": [{"|value": "2026-12-23T00:00:00+05:30"}],
                "health_care_facility": {"|name": "Example clinic", "|id": "ORG-12345",
                                         "|id_scheme": "regional-code", "|id_namespace": "regional-registry"},
            }],
            "physiological_measurements": [{"blood_pressure": [{"any_event": [{
                "systolic": [{"|magnitude": None, "|unit": "mm[Hg]"}],
                "time": [{"|value": "2026-12-21T18:04:44.123456+05:30"}],
            }]}]}],
        },
    }
    wire = structured_to_flat(payload, codec.template) if format == "FLAT" else payload
    url = f"/openehr/v1/ehr/{ehr}/composition"
    created = await http.post(url, params={"format": format, "templateId": "Vitals.test"},
                              json=wire, headers={"Prefer": "return=representation"})
    assert created.status_code == 201, created.text
    canonical = created.json()
    assert canonical["context"]["start_time"]["value"] == "2026-12-23T00:00:00+05:30"
    assert canonical["context"]["health_care_facility"]["external_ref"] == {
        "_type": "PARTY_REF", "id": {"_type": "GENERIC_ID", "value": "ORG-12345", "scheme": "regional-code"},
        "namespace": "regional-registry", "type": "PARTY",
    }
    event = canonical["content"][0]["items"][0]["data"]["events"][0]
    assert event["time"]["value"] == "2026-12-21T18:04:44.123456+05:30"
    assert event["data"]["_type"] == "ITEM_TREE"
    assert "items" not in event["data"]
    version_url = f'{url}/{canonical["uid"]["value"]}'
    fetched = await http.get(version_url)
    assert fetched.status_code == 200
    assert fetched.json() == canonical
    exported = await http.get(version_url, headers={"Accept": f"application/openehr.wt.{format.lower()}+json"})
    assert exported.status_code == 200, exported.text
    assert codec.decode(exported.json(), format=format) == canonical


@pytest.mark.asyncio
async def test_packaged_domain_examples_ingest_and_query_losslessly(api):
    """Deliverable canonical examples pass the real REST save and RPS query path."""
    from importlib.resources import files

    http,db,ehr=api
    from kehrnel.engine.domains.openehr.testing import load_json,data_root
    from kehrnel.engine.domains.openehr.testing.runner import fields_for
    from kehrnel.engine.strategies.openehr.rps_dual.config import normalize_config,build_flattener_config,build_coding_opts
    from kehrnel.engine.strategies.openehr.rps_dual.ingest.flattener import CompositionFlattener
    from kehrnel.engine.strategies.openehr.rps_dual.strategy import RPSDualStrategy,MANIFEST
    from kehrnel.engine.core.types import StrategyContext
    from kehrnel.persistence.mongodb.storage import MongoStorageAdapter
    public=load_json('public/manifest.json')
    cases=[('synthetic/occurrence.json','synthetic/occurrence-v1.opt'),('synthetic/occurrence-v2.json','synthetic/occurrence-v2.opt')]
    for file in ['composition_feeder_audit_in_element.json','Test_dv_boolean.v0__.json']:
        record=next(r for r in public['compositions'] if r['file']=='compositions/'+file)
        candidate=next(c for c in record['opt_candidates'] if c.get('errors')==0 and c.get('root_matches'))
        template=next(t for t in public['templates'] if t['sha256']==candidate['sha256'])
        cases.append(('public/'+record['file'],'public/'+template['file']))
    mappings=[]
    for composition_file,template_file in cases:
        canonical=load_json(composition_file)
        registered=await http.post('/openehr/v1/definition/template/adl1.4',content=data_root().joinpath(template_file).read_text(),headers={'Content-Type':'application/xml'})
        assert registered.status_code==201,registered.text
        mappings.append({'templateId':canonical['archetype_details']['template_id']['value'],'fields':fields_for(canonical)})
    config=load_json('config/new-store.json');config['database']=db.name
    cfg=normalize_config(config)
    bundled=json.loads(files('kehrnel.engine.strategies.openehr.rps_dual').joinpath('bundles/shortcuts/shortcuts.json').read_text(encoding='utf-8'))
    await db['_shortcuts'].insert_one(bundled)
    flattener=await CompositionFlattener.create(db,build_flattener_config(cfg),'',mappings_content={'templates':mappings},coding_opts=build_coding_opts(cfg))
    http._transport.app.dependency_overrides[get_flattener]=lambda:flattener
    second=await create_ehr(db);created=[]
    for index,(composition_file,_) in enumerate(cases):
        canonical=load_json(composition_file);canonical.pop('uid',None)
        target=ehr if index%2==0 else second.ehr_id.value
        saved=await http.post(f'/openehr/v1/ehr/{target}/composition?format=CANONICAL',json=canonical,headers={'Prefer':'return=representation'})
        assert saved.status_code==201,saved.text
        result=saved.json();expected={**canonical,'uid':result['uid']}
        assert result==expected
        created.append((target,result))
    context=StrategyContext(environment_id=db.name,config=config,adapters={'storage':MongoStorageAdapter(db)},manifest=MANIFEST,meta={})
    strategy=RPSDualStrategy()
    for target in [None,ehr,second.ehr_id.value]:
        scope=f" WHERE e/ehr_id/value='{target}'" if target else ''
        plan=await strategy.compile_query(context,'openehr',{'raw_aql':'SELECT c AS composition FROM EHR e CONTAINS COMPOSITION c'+scope})
        actual=await strategy.execute_query(context,plan)
        expected=[r for patient,r in created if target is None or target==patient]
        assert sorted(actual.result_set['rows'],key=lambda row:row[0]['uid']['value'])==[[r] for r in sorted(expected,key=lambda r:r['uid']['value'])]
