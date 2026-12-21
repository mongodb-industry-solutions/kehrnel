"""StrategyRuntime data stores: creation, adoption, selection and lifecycle."""
import textwrap
from copy import deepcopy

import pytest

from kehrnel.engine.core import request_scope
from kehrnel.engine.core.activation import EnvironmentActivation
from kehrnel.engine.core.errors import KehrnelError
from kehrnel.engine.core.manifest import AdapterRequirements, StrategyManifest
from kehrnel.engine.core.registry import FileActivationRegistry
from kehrnel.engine.core.runtime import StrategyRuntime
from kehrnel.strategy_sdk.plugin import StrategyBindings

STUB = textwrap.dedent(
    '''
    class StubStrategy:
        def __init__(self, manifest):
            self.manifest = manifest

        async def run_op(self, ctx, op, payload):
            return {
                "config_database": ctx.config.get("database"),
                "bindings_database": ctx.bindings["db"]["database"],
                "data_store": (ctx.meta.get("data_store") or {}).get("id"),
                "slot": ctx.meta.get("slot"),
                "dict_cache_id": id(ctx.meta["dict_cache"]),
            }
    '''
)

BINDINGS = {"db": {"provider": "mongodb", "uri": "mongodb://127.0.0.1:1/unused"}}


@pytest.fixture
def runtime(tmp_path, monkeypatch):
    (tmp_path / "stub_data_store_strategy.py").write_text(STUB)
    monkeypatch.syspath_prepend(str(tmp_path))
    manifest = StrategyManifest(
        id="test.stores",
        name="Stores",
        version="1.0.0",
        domain="test",
        entrypoint="stub_data_store_strategy:StubStrategy",
        adapters=AdapterRequirements(storage=["mongodb"]),
        ops=[
            {"name": "probe", "kind": "query"},
            {"name": "synthetic_generate_batch", "kind": "synthetic"},
        ],
    )
    rt = StrategyRuntime(FileActivationRegistry(tmp_path / "registry.json"))
    rt.register_manifest(manifest)
    return rt


async def _activate(rt, database="acme_store_1", **kwargs):
    return await rt.activate(
        "env-1",
        "test.stores",
        "1.0.0",
        {"database": database},
        StrategyBindings(**BINDINGS),
        allow_plaintext_bindings=True,
        **kwargs,
    )


async def _probe(rt, op="probe"):
    # These routing fixtures represent stores whose setup has already succeeded.
    # Unverified/failed setup is exercised independently in test_store_setup.py.
    from kehrnel.engine.core.store_setup import manifest_digest
    for activation in rt.registry.list_activations("env-1").values():
        manifest = rt.registry.get_manifest(activation.strategy_id)
        for fixture_store in activation.data_stores:
            fixture_store['setup'] = {'status': 'ready', 'config_hash': activation.config_hash,
                'manifest_digest': manifest_digest(manifest), 'release': fixture_store.get('release')}

    return await rt.dispatch("env-1", "op", {"domain": "test", "op": op, "payload": {}})


@pytest.mark.asyncio
async def test_activation_creates_a_test_store_1_on_the_activation_database(runtime):
    activation = await _activate(runtime)
    assert [(s["id"], s["purpose"], s["database"]) for s in activation.data_stores] == [("store-1", "test", "acme_store_1")]
    assert activation.factory_database == "acme_factory"
    result = await _probe(runtime)
    assert result["data_store"] == "store-1"
    assert result["config_database"] == "acme_store_1"
    assert result["bindings_database"] == "acme_store_1"


@pytest.mark.asyncio
async def test_operations_run_against_the_selected_store(runtime):
    await _activate(runtime)
    runtime.create_data_store("env-1", "test", database="acme_store_2")
    with pytest.raises(KehrnelError) as exc:
        await _probe(runtime)
    assert exc.value.code == "DATA_STORE_REQUIRED"

    token = request_scope.bind(request_scope.RequestScope(data_store="store-2"))
    try:
        second = await _probe(runtime)
    finally:
        request_scope.reset(token)
    assert second["data_store"] == "store-2"
    assert second["bindings_database"] == "acme_store_2"

    first = await runtime.dispatch("env-1", "op", {"domain": "test", "op": "probe", "payload": {}, "data_store": "store-1"})
    assert first["bindings_database"] == "acme_store_1"
    # Dictionaries belong to the store: each store has its own cache.
    assert first["dict_cache_id"] != second["dict_cache_id"]


@pytest.mark.asyncio
async def test_legacy_activation_is_adopted_as_a_production_store(runtime):
    runtime.registry.activate(
        EnvironmentActivation(env_id="env-1", domain="test", strategy_id="test.stores", version="1.0.0", config={"database": "legacy_db"}, bindings=BINDINGS)
    )
    listing = runtime.list_data_stores("env-1", "test")
    assert listing["data_stores"][0]["id"] == "store-1"
    assert listing["data_stores"][0]["purpose"] == "production"
    assert listing["data_stores"][0]["adopted"] is True
    # Persisted: a fresh registry sees the adopted store.
    reloaded = FileActivationRegistry(runtime.registry.path)
    assert reloaded.get_activation("env-1", "test").data_stores[0]["database"] == "legacy_db"

    with pytest.raises(KehrnelError) as exc:
        await _probe(runtime, "synthetic_generate_batch")
    assert exc.value.code == "DATA_STORE_PRODUCTION_SYNTHETIC_REFUSED"


@pytest.mark.asyncio
async def test_synthetic_data_is_accepted_by_test_stores(runtime):
    await _activate(runtime)
    result = await _probe(runtime, "synthetic_generate_batch")
    assert result["data_store"] == "store-1"


@pytest.mark.asyncio
async def test_reactivation_keeps_the_stores_and_moves_store_1_with_the_database(runtime):
    await _activate(runtime)
    runtime.create_data_store("env-1", "test", database="acme_store_2", purpose="production")
    activation = await _activate(runtime, database="acme_v2")
    by_id = {s["id"]: s for s in activation.data_stores}
    assert by_id["store-1"]["database"] == "acme_v2"
    assert by_id["store-2"]["database"] == "acme_store_2"
    assert by_id["store-2"]["purpose"] == "production"


@pytest.mark.asyncio
async def test_activation_accepts_explicit_data_stores(runtime):
    activation = await _activate(
        runtime,
        data_stores=[{"id": "eval", "database": "acme_eval"}, {"id": "prod", "database": "acme_prod", "purpose": "production"}],
    )
    assert [s["id"] for s in activation.data_stores] == ["eval", "prod"]


@pytest.mark.asyncio
async def test_store_lifecycle_guards(runtime):
    await _activate(runtime)
    with pytest.raises(KehrnelError) as dup:
        runtime.create_data_store("env-1", "test", database="acme_store_1")
    assert dup.value.code == "DATA_STORE_DATABASE_IN_USE"
    store = runtime.create_data_store("env-1", "test", database="acme_store_2", purpose="production", copy_release_from="store-1")
    assert store["id"] == "store-2"
    assert store["release"] == runtime.list_data_stores("env-1", "test")["data_stores"][0]["release"]

    with pytest.raises(KehrnelError) as downgrade:
        runtime.update_data_store("env-1", "test", "store-2", purpose="test")
    assert downgrade.value.code == "DATA_STORE_CONFIRMATION_REQUIRED"
    assert runtime.update_data_store("env-1", "test", "store-2", purpose="test", confirm="store-2")["purpose"] == "test"


@pytest.mark.asyncio
async def test_the_last_store_cannot_be_removed(runtime):
    await _activate(runtime)
    with pytest.raises(KehrnelError) as exc:
        await runtime.drop_data_store("env-1", "test", "store-1")
    assert exc.value.code == "DATA_STORE_LAST"


@pytest.mark.asyncio
async def test_detach_preserves_shared_database_other_tenants_and_remaining_store(runtime, monkeypatch):
    activation = await _activate(runtime)
    runtime.create_data_store("env-1", "test", database="acme_store_2")
    remaining = activation.data_stores[1]
    remaining["release"] = "sha256:immutable-release"
    remaining["release_kind"] = "configuration-release"
    remaining["setup"] = {"status": "ready", "completed": ["storage", "dictionaries", "verify"]}
    runtime.registry.update_activation_fields("env-1", "test", data_stores=activation.data_stores)
    other = await runtime.activate("env-2", "test.stores", "1.0.0", {"database": "acme_store_1"},
        StrategyBindings(**BINDINGS), allow_plaintext_bindings=True)
    other_before = deepcopy(other)
    remaining_before = deepcopy(remaining)
    removed_before = deepcopy(activation.data_stores[0])
    factory_before = activation.factory_database

    def forbidden(*args, **kwargs):
        pytest.fail("Detaching a registration must not resolve bindings or open a database")

    with monkeypatch.context() as detached:
        detached.setattr("kehrnel.engine.core.runtime._mongo_get_db", forbidden)
        detached.setattr(runtime, "_resolve_effective_bindings", forbidden)
        result = runtime.detach_data_store("env-1", "test", "STORE-1")

    assert result == {"data_store": removed_before, "removed": True, "database_preserved": True}
    assert result["data_store"]["database"] == "acme_store_1"
    reloaded = FileActivationRegistry(runtime.registry.path)
    kept = reloaded.get_activation("env-1", "test")
    assert kept.data_stores == [remaining_before]
    assert kept.factory_database == factory_before
    assert reloaded.get_activation("env-2", "test") == other_before
    # Re-activation's store carry-over must not recreate the detached default.
    carried = runtime._data_stores_for_activation(existing=kept, strategy_database="acme_store_1",
        requested=None, config_hash=kept.config_hash)
    assert carried == [remaining_before]


@pytest.mark.asyncio
async def test_detach_routes_subsequent_operations_to_the_only_retained_store(runtime):
    await _activate(runtime)
    runtime.create_data_store("env-1", "test", database="acme_store_2")
    runtime.detach_data_store("env-1", "test", "store-1")
    probe = await _probe(runtime)
    assert probe["data_store"] == "store-2"
    assert probe["bindings_database"] == "acme_store_2"


@pytest.mark.asyncio
async def test_detach_materializes_the_original_legacy_factory_database(runtime):
    activation = await _activate(runtime)
    runtime.create_data_store("env-1", "test", database="other_evaluation")
    runtime.registry.update_activation_fields("env-1", "test", factory_database=None)
    assert runtime.registry.get_activation("env-1", "test").factory_database is None
    runtime.detach_data_store("env-1", "test", "store-1")
    assert runtime.registry.get_activation("env-1", "test").factory_database == activation.factory_database
    assert activation.factory_database == "acme_factory"


@pytest.mark.asyncio
async def test_detach_rejects_a_target_changed_since_review(runtime):
    await _activate(runtime)
    runtime.create_data_store("env-1", "test", database="acme_store_2")
    before = runtime.registry.path.read_bytes()
    with pytest.raises(KehrnelError) as caught:
        runtime.detach_data_store("env-1", "test", "store-1", expected_database="old_shared_target")
    assert caught.value.code == "DATA_STORE_CHANGED"
    assert runtime.registry.path.read_bytes() == before
    assert runtime.detach_data_store("env-1", "test", "store-1", expected_database="acme_store_1")["database_preserved"]


@pytest.mark.asyncio
@pytest.mark.parametrize("case,code", [("missing", "DATA_STORE_NOT_FOUND"), ("last", "DATA_STORE_LAST"),
    ("disabled", "ENVIRONMENT_DISABLED"), ("wrong-slot", "ACTIVATION_NOT_FOUND")])
async def test_detach_guards_leave_registration_unchanged(runtime, case, code):
    await _activate(runtime)
    if case == "disabled":
        runtime.create_data_store("env-1", "test", database="acme_store_2")
        runtime.upsert_environment("env-1", metadata={"status": "disabled"})
    before = runtime.registry.path.read_bytes()
    with pytest.raises(KehrnelError) as caught:
        runtime.detach_data_store("env-1", "test:other" if case == "wrong-slot" else "test",
            "store-9" if case == "missing" else "store-1")
    assert caught.value.code == code
    assert runtime.registry.path.read_bytes() == before


@pytest.mark.asyncio
@pytest.mark.parametrize("key,env,status", [(None, "env-1", 401), ("reader", "env-1", 403),
    ("admin", "env-2", 403), ("admin", "env-1", 200)])
async def test_detach_http_requires_admin_and_matching_environment(runtime, monkeypatch, key, env, status):
    import json
    from fastapi import FastAPI
    from fastapi.testclient import TestClient
    from kehrnel.api.core.admin.routes import router

    await _activate(runtime)
    runtime.create_data_store("env-1", "test", database="acme_store_2")
    monkeypatch.setenv("KEHRNEL_AUTH_ENABLED", "true")
    monkeypatch.setenv("KEHRNEL_API_KEYS", "admin,reader")
    monkeypatch.setenv("KEHRNEL_ADMIN_API_KEYS", "admin")
    monkeypatch.setenv("KEHRNEL_API_KEY_ENV_SCOPES", json.dumps({"admin": ["env-1"], "reader": ["env-1"]}))
    app = FastAPI()
    app.state.strategy_runtime = runtime
    app.include_router(router)
    before = runtime.registry.path.read_bytes()
    response = TestClient(app).post(f"/environments/{env}/activations/test/data-stores/store-1/detach",
        headers={"X-API-Key": key} if key else {}, json={"expected_database": "acme_store_1"})
    assert response.status_code == status, response.text
    if status == 200:
        assert response.json()["database_preserved"] is True
        assert runtime.registry.get_activation("env-1", "test").data_stores[0]["id"] == "store-2"
    else:
        assert runtime.registry.path.read_bytes() == before


@pytest.mark.asyncio
async def test_dropping_a_production_store_needs_its_id(runtime):
    await _activate(runtime)
    runtime.create_data_store("env-1", "test", database="acme_store_2", purpose="production")
    with pytest.raises(KehrnelError) as exc:
        await runtime.drop_data_store("env-1", "test", "store-2")
    assert exc.value.code == "DATA_STORE_CONFIRMATION_REQUIRED"


@pytest.mark.asyncio
async def test_unknown_variant_slot_never_falls_back(runtime):
    await _activate(runtime)
    token = request_scope.bind(request_scope.RequestScope(slot="test:other"))
    try:
        with pytest.raises(KehrnelError) as exc:
            await _probe(runtime)
    finally:
        request_scope.reset(token)
    assert exc.value.code == "ACTIVATION_NOT_FOUND"


def test_strategies_without_mongodb_storage_have_no_data_stores(tmp_path):
    rt = StrategyRuntime(FileActivationRegistry(tmp_path / "registry.json"))
    rt.register_manifest(StrategyManifest(id="test.nostore", name="No store", version="1.0.0", domain="nostore"))
    rt.registry.activate(EnvironmentActivation(env_id="env-1", domain="nostore", strategy_id="test.nostore", version="1.0.0"))
    with pytest.raises(KehrnelError) as exc:
        rt.list_data_stores("env-1", "nostore")
    assert exc.value.code == "DATA_STORES_UNSUPPORTED"


@pytest.mark.asyncio
async def test_new_store_without_database_gets_a_derived_name(runtime):
    await _activate(runtime)
    store = runtime.create_data_store("env-1", "test")
    assert store["id"] == "store-2"
    assert store["database"] == "acme_store_2"
    assert store["purpose"] == "test"


@pytest.mark.asyncio
async def test_concurrent_sessions_keep_slots_stores_and_dictionary_caches_separate(runtime):
    import asyncio

    await _activate(runtime)
    runtime.create_data_store('env-1', 'test', database='acme_store_2')
    await _activate(runtime, database='other_store_1', domain='test:other')
    before = {slot: activation.config.copy() for slot, activation in runtime.registry.list_activations('env-1').items()}
    ready = asyncio.Event()
    count = 0

    async def session(slot, store):
        nonlocal count
        token = request_scope.bind(request_scope.RequestScope(slot=slot, data_store=store))
        try:
            count += 1
            if count == 3:
                ready.set()
            await ready.wait()
            first = await _probe(runtime)
            await asyncio.sleep(0)
            second = await _probe(runtime)
            assert first == second
            return first
        finally:
            request_scope.reset(token)

    results = await asyncio.gather(session('test', 'store-1'), session('test', 'store-2'), session('test:other', 'store-1'))
    assert [result['config_database'] for result in results] == ['acme_store_1', 'acme_store_2', 'other_store_1']
    assert len({result['dict_cache_id'] for result in results}) == 3
    assert {slot: activation.config for slot, activation in runtime.registry.list_activations('env-1').items()} == before
    assert request_scope.current().slot is None
