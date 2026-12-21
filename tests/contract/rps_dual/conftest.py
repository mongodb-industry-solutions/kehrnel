"""Offline compiler fixtures; setup failures are covered by test_store_setup."""
import pytest
from kehrnel.engine.core.store_setup import manifest_digest


@pytest.fixture
def ready_store():
    def mark(runtime, env_id):
        activation = runtime.registry.get_activation(env_id)
        manifest = runtime.registry.get_manifest(activation.strategy_id)
        for store in activation.data_stores or []:
            store["setup"] = {
                "status": "ready", "config_hash": activation.config_hash,
                "manifest_digest": manifest_digest(manifest), "release": store.get("release"),
            }
    return mark
