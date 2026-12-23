from pathlib import Path

import pytest

from kehrnel.engine.core.errors import KehrnelError
from kehrnel.engine.core.pack_loader import load_strategy
from kehrnel.engine.core.registry import FileActivationRegistry
from kehrnel.engine.core.runtime import StrategyRuntime
from kehrnel.strategy_sdk import StrategyBindings


def ready_compile_fixture(rt, manifest):
    # Compiler-only fixtures have no Mongo provider. Represent completed setup
    # explicitly, as routing fixtures do; retain the production readiness gate.
    from kehrnel.engine.core.store_setup import manifest_digest
    activation, _ = rt._require_activation('env', 'openehr')
    stores = rt._activation_data_stores('env', activation, manifest)
    for store in stores:
        store['setup'] = {'status': 'ready', 'config_hash': activation.config_hash,
                          'manifest_digest': manifest_digest(manifest), 'release': store.get('release')}
    rt._save_data_stores('env', activation, stores)


@pytest.mark.asyncio
async def test_compile_query_accepts_raw_aql_and_compiles_patient_pipeline(tmp_path):
    rt = StrategyRuntime(FileActivationRegistry(tmp_path / "reg.json"))
    pack_dir = Path(__file__).resolve().parents[3] / "src" / "kehrnel" / "engine" / "strategies" / "openehr" / "rps_dual"
    manifest = load_strategy("openehr.rps_dual", pack_dir)
    rt.register_manifest(manifest)

    env_id = "env"
    bindings = StrategyBindings(extras={"db": {"provider": "none"}})
    await rt.activate(env_id, manifest.id, manifest.version, manifest.default_config or {}, bindings, allow_plaintext_bindings=True)

    ready_compile_fixture(rt, manifest)

    raw_aql = """
    SELECT c/uid/value AS uid
    FROM EHR e CONTAINS COMPOSITION c
    WHERE e/ehr_id/value = 'p1'
    """
    res = await rt.dispatch(env_id, "compile_query", {"domain": "openEHR", "aql": raw_aql, "debug": True})
    pipeline = (res or {}).get("plan", {}).get("pipeline", []) if isinstance(res, dict) else []

    assert pipeline
    assert "$match" in pipeline[0]


@pytest.mark.asyncio
async def test_compile_query_accepts_unfiltered_cross_patient_inventory(tmp_path):
    rt = StrategyRuntime(FileActivationRegistry(tmp_path / "reg.json"))
    pack_dir = Path(__file__).resolve().parents[3] / "src" / "kehrnel" / "engine" / "strategies" / "openehr" / "rps_dual"
    manifest = load_strategy("openehr.rps_dual", pack_dir)
    rt.register_manifest(manifest)

    await rt.activate(
        "env",
        manifest.id,
        manifest.version,
        manifest.default_config or {},
        StrategyBindings(extras={"db": {"provider": "none"}}),
        allow_plaintext_bindings=True,
    )
    ready_compile_fixture(rt, manifest)
    aql = "SELECT c/uid/value AS uid FROM EHR e CONTAINS COMPOSITION c LIMIT 5"

    result = await rt.dispatch("env", "compile_query", {"domain": "openEHR", "aql": aql})
    plan = result["plan"]

    assert plan["collection"] == "compositions_rps"
    assert plan["pipeline"][0] == {"$match": {}}
    assert plan["pipeline"][1] == {"$limit": 5}

    count_aql = "SELECT COUNT(c) AS compositions FROM EHR e CONTAINS COMPOSITION c"
    count_plan = (await rt.dispatch("env", "compile_query", {"domain": "openEHR", "aql": count_aql}))["plan"]
    assert count_plan["pipeline"][0] == {"$match": {}}
    assert any("$group" in stage for stage in next(s["$facet"]["__aggregate_result"] for s in count_plan["pipeline"] if "$facet" in s))


@pytest.mark.asyncio
async def test_compile_query_rejects_invalid_aql_before_execute(tmp_path):
    rt = StrategyRuntime(FileActivationRegistry(tmp_path / "reg.json"))
    pack_dir = Path(__file__).resolve().parents[3] / "src" / "kehrnel" / "engine" / "strategies" / "openehr" / "rps_dual"
    manifest = load_strategy("openehr.rps_dual", pack_dir)
    rt.register_manifest(manifest)

    env_id = "env"
    bindings = StrategyBindings(extras={"db": {"provider": "none"}})
    await rt.activate(env_id, manifest.id, manifest.version, manifest.default_config or {}, bindings, allow_plaintext_bindings=True)

    ready_compile_fixture(rt, manifest)

    with pytest.raises(KehrnelError) as exc_info:
        await rt.dispatch(env_id, "compile_query", {"domain": "openEHR", "aql": "SELECT FROM"})

    assert exc_info.value.code == "INVALID_AQL"
