"""Setup receipts for explicitly isolated, offline contract fixtures."""
from kehrnel.engine.core.store_setup import manifest_digest


def mark_fixture_store_ready(runtime, env_id, domain=None):
    activation = runtime.registry.get_activation(env_id, domain)
    assert activation is not None
    manifest = runtime.registry.get_manifest(activation.strategy_id)
    for store in activation.data_stores or []:
        store["setup"] = {
            "status": "ready",
            "config_hash": activation.config_hash,
            "manifest_digest": manifest_digest(manifest),
            "release": store.get("release"),
        }
