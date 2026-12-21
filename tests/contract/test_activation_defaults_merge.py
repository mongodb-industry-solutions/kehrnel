from fastapi.testclient import TestClient

from kehrnel.api.app import create_app
from tests.helpers.ready_store import mark_fixture_store_ready


def test_activation_merges_defaults_and_overrides_and_updates_hash(tmp_path):
    client = TestClient(create_app(str(tmp_path / "reg.json")))
    # initial activation with defaults
    res = client.post(
        "/v1/environments/env-merge/activate",
        json={
            "strategy_id": "openehr.rps_dual",
            "version": "0.1.0",
            "domain": "openEHR",
            "config": {"database": "kehrnel_contract_test"},
            "bindings": {},
            "allow_plaintext_bindings": True,
        },
    )
    assert res.status_code == 200
    act1 = res.json()["activation"]
    cfg1 = act1["config"]
    assert cfg1.get("collections", {}).get("compositions", {}).get("name") == "compositions_rps"
    hash1 = act1["config_hash"]

    # re-activate with override and force replace
    res = client.post(
        "/v1/environments/env-merge/activate",
        json={
            "strategy_id": "openehr.rps_dual",
            "version": "0.1.0",
            "domain": "openEHR",
            "config": {"database": "kehrnel_contract_test", "collections": {"search": {"atlas_index_name": "custom_idx"}}},
            "bindings": {},
            "allow_plaintext_bindings": True,
            "force": True,
            "reason": "override",
        },
    )
    assert res.status_code == 200
    act2 = res.json()["activation"]
    cfg2 = act2["config"]
    assert cfg2["collections"]["search"]["atlas_index_name"] == "custom_idx"
    hash2 = act2["config_hash"]
    assert hash2 and hash2 != hash1

    # compile uses activation config (custom index)
    mark_fixture_store_ready(client.app.state.strategy_runtime, "env-merge", "openehr")
    res = client.post(
        "/v1/environments/env-merge/compile_query",
        json={
            "domain": "openEHR",
            "query": {
                "scope": "cross_patient",
                "predicates": [{"path": "text", "op": "eq", "value": "hello"}],
                "select": [{"path": "ehr_id", "alias": "ehr_id"}],
            },
        },
        params={"debug": "true"},
    )
    assert res.status_code == 200
    plan = res.json()["result"]["plan"]
    # Cross-patient reads use the exact base-store route by default
    # (queryPolicy "exact"); $search is only admitted for a verified
    # immutable Search projection generation.
    assert "$match" in plan["pipeline"][0]
    builder = plan["explain"]["builder"]
    assert builder["chosen"] == "pipeline_builder"
    assert builder["search_policy"] == "exact"

    # activation for rps_single also merges defaults
    res = client.post(
        "/v1/environments/env-single/activate",
        json={
            "strategy_id": "openehr.rps_dual",
            "version": "0.1.0",
            "domain": "openEHR",
            "config": {"database": "kehrnel_contract_test"},
            "bindings": {},
            "allow_plaintext_bindings": True,
        },
    )
    assert res.status_code == 200
    act_single = res.json()["activation"]
    assert act_single["config"]["collections"]["compositions"]["name"] == "compositions_rps"
    assert act_single["config_hash"]
