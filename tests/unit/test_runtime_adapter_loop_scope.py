"""MongoDB adapters must be isolated by event loop and resolved bindings."""

import asyncio

import pytest

from kehrnel.engine.core.runtime import StrategyRuntime


BINDINGS = {
    "db": {
        "provider": "mongodb",
        "uri": "mongodb://localhost:27017",
        "database": "kehrnel_test",
    }
}


def _runtime() -> StrategyRuntime:
    return StrategyRuntime(registry=None)


async def _build_for(runtime: StrategyRuntime) -> dict:
    return runtime._build_adapters("env-1", BINDINGS)


@pytest.mark.asyncio
async def test_adapters_are_reused_within_one_loop():
    runtime = _runtime()
    first = runtime._build_adapters("env-1", BINDINGS)
    second = runtime._build_adapters("env-1", BINDINGS)
    assert first is second
    assert first["storage"].db.client is second["storage"].db.client


@pytest.mark.asyncio
async def test_adapters_are_isolated_by_strategy_database_within_one_environment():
    runtime = _runtime()
    fhir = runtime._build_adapters("env-1", BINDINGS)
    openehr_bindings = {"db": {**BINDINGS["db"], "database": "kehrnel_openehr"}}
    openehr = runtime._build_adapters("env-1", openehr_bindings)
    assert fhir is not openehr
    assert fhir["storage"].db.name == "kehrnel_test"
    assert openehr["storage"].db.name == "kehrnel_openehr"


@pytest.mark.asyncio
async def test_adapters_are_not_shared_across_loops():
    runtime = _runtime()

    def build_in_new_loop():
        loop = asyncio.new_event_loop()
        try:
            return loop.run_until_complete(_build_for(runtime))
        finally:
            loop.close()

    api_adapters = runtime._build_adapters("env-1", BINDINGS)
    worker_adapters = await asyncio.to_thread(build_in_new_loop)
    assert api_adapters is not worker_adapters
    assert api_adapters["storage"].db.client is not worker_adapters["storage"].db.client


@pytest.mark.asyncio
async def test_dead_loop_entries_are_pruned():
    runtime = _runtime()

    def build_in_new_loop():
        loop = asyncio.new_event_loop()
        try:
            return loop.run_until_complete(_build_for(runtime))
        finally:
            loop.close()

    first = await asyncio.to_thread(build_in_new_loop)
    second = await asyncio.to_thread(build_in_new_loop)
    assert first is not second
    cache = runtime._env_cache["env-1"]["adapters_by_loop"]
    assert len(cache) == 1
