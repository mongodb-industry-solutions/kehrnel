"""Regressions found by comparing canonical REST responses with EHRbase."""

import json
import os
from pathlib import Path
from uuid import uuid4

import httpx
from motor.motor_asyncio import AsyncIOMotorClient
import pytest

URI = os.getenv("OPENEHR_REST_TEST_MONGO_URI")
pytestmark = pytest.mark.skipif(
    not URI, reason="Set OPENEHR_REST_TEST_MONGO_URI to a disposable replica set"
)


@pytest.mark.asyncio
async def test_canonical_roundtrip_and_uid_matches_with_default_id_policy(
    monkeypatch, tmp_path
):
    from kehrnel.api.app import create_app
    from kehrnel.strategy_sdk import StrategyBindings
    from kehrnel.engine.core.store_setup import setup_step

    monkeypatch.chdir(tmp_path)
    monkeypatch.setenv("KEHRNEL_AUTH_ENABLED", "false")
    monkeypatch.setenv("KEHRNEL_RATE_LIMIT", "0")
    monkeypatch.setenv("KEHRNEL_DEFAULT_ENV_ID", "reference-test")
    app = create_app(
        registry_path=str(tmp_path / "registry.json"),
        bundle_path=str(tmp_path / "bundles"),
    )
    runtime = app.state.strategy_runtime
    manifest = runtime.registry.get_manifest("openehr.rps_dual")
    client = AsyncIOMotorClient(URI)
    db = client["reference_rest_" + uuid4().hex]
    fixtures = Path(__file__).parents[1] / "fixtures/openehr_rest"
    try:
        await runtime.activate(
            env_id="reference-test",
            strategy_id=manifest.id,
            version=manifest.version,
            domain="openehr",
            config={
                "database": db.name,
                "collections": {"search": {"enabled": False}},
                "transform": {"apply_shortcuts": False},
            },
            bindings=StrategyBindings(
                db={"provider": "mongodb", "uri": URI, "database": db.name}
            ),
            allow_plaintext_bindings=True,
        )
        await db.templates.insert_one(
            {
                "_id": "Vitals.test",
                "template_format": "adl1.4",
                "content": (fixtures / "vitals.opt")
                .read_text()
                .replace("POINT_EVENT", "EVENT"),
            }
        )
        stores = runtime.list_data_stores("reference-test", "openehr")["data_stores"]
        assert len(stores) == 1
        assert stores[0]["database"] == db.name
        for step in ("storage", "dictionaries", "verify"):
            setup = await setup_step(runtime, "reference-test", "openehr", stores[0]["id"], step)
            assert setup["ok"] is True
        assert setup["data_store"]["setup"]["status"] == "ready"

        value = json.loads((fixtures / "composition.json").read_text())
        history = value["content"][0]["items"][0]["data"]
        del history["_type"]
        event = history["events"][0]
        event["_type"] = "INTERVAL_EVENT"
        event["width"] = {"_type": "DV_DURATION", "value": "PT1H"}
        event["math_function"] = {
            "_type": "DV_CODED_TEXT",
            "value": "mean",
            "defining_code": {
                "terminology_id": {"value": "openehr"},
                "code_string": "146",
            },
        }
        timestamp = "2026-12-17T09:20:10.123456789+05:30"
        value["context"]["start_time"]["value"] = timestamp
        ehr = str(uuid4())
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app),
            base_url="http://test",
            headers={"Prefer": "return=representation"},
        ) as http:
            made_ehr = await http.put("/openehr/v1/ehr/" + ehr)
            assert made_ehr.status_code == 201, made_ehr.text
            root = f"/openehr/v1/ehr/{ehr}/composition"
            made = await http.post(root, json=value)
            assert made.status_code == 201, made.text
            uid = made.json()["uid"]["value"]
            read = await http.get(root + "/" + uid)
            assert read.status_code == 200, read.text
            restored = read.json()
            restored.pop("uid")
            assert restored == value
            for predicate in (
                f"e/ehr_id/value = '{ehr}'",
                f"c/uid/value MATCHES {{'{uid}'}}",
            ):
                query = (
                    "SELECT c/uid/value AS uid, c/context/start_time/value AS timestamp "
                    "FROM EHR e CONTAINS COMPOSITION c WHERE " + predicate
                )
                result = await http.post("/openehr/v1/query/aql", json={"q": query})
                assert result.status_code == 200, result.text
                row = result.json()["rows"][0]
                assert row[0] == uid
                # Selection exports the original clinical timestamp; BSON dates
                # remain available internally for millisecond comparisons.
                assert row[1] == timestamp
    finally:
        await client.drop_database(db.name)
        client.close()
