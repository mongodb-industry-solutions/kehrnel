import asyncio
from pathlib import Path
from typing import Dict, Any

from fastapi.testclient import TestClient

from kehrnel.api.app import create_app
from kehrnel.engine.core.runtime import StrategyRuntime
from kehrnel.strategy_sdk import StrategyBindings
from tests.helpers.fixture_storage import FixtureStorage


def setup_test_app(registry_path: Path, fixture_dir: Path):
    app = create_app(str(registry_path))
    client = TestClient(app)
    runtime: StrategyRuntime = app.state.strategy_runtime
    # These fixtures describe the RPS collection model, not every openEHR strategy.
    manifest = next(m for m in runtime.list_strategies() if m.id == "openehr.rps_dual")
    env_id = "env-contract"

    async def _activate():
        bindings = StrategyBindings(extras={"db": {"provider": "none"}})
        cfg = dict(manifest.default_config or {})
        # ensure search is enabled for cross-patient branch
        cfg.setdefault("collections", {}).setdefault("search", {}).setdefault("enabled", True)
        cfg.setdefault("database", "kehrnel_test_contract")
        domain = getattr(manifest, "domain", "default")
        await runtime.activate(env_id, manifest.id, manifest.version, cfg, bindings, allow_plaintext_bindings=True, domain=domain)
        from kehrnel.engine.core.store_setup import manifest_digest
        activation = runtime.registry.get_activation(env_id, domain)
        for store in activation.data_stores or []:
            store["setup"] = {"status": "ready", "config_hash": activation.config_hash, "manifest_digest": manifest_digest(manifest), "release": store.get("release")}
        storage = FixtureStorage(fixture_dir)
        # Adapters are cached per event loop; replace the builder so every loop gets the fixtures.
        runtime._build_adapters = lambda _env_id, _bindings: {"storage": storage, "index_admin": storage}
        runtime._env_cache.setdefault(env_id, {})["dict_cache"] = {}

    asyncio.run(_activate())  # Python 3.12: no implicit event loop
    return app, client, runtime, manifest, env_id
