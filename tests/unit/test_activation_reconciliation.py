import asyncio
from copy import deepcopy

import pytest

from kehrnel.engine.core.errors import KehrnelError
from test_data_store_runtime import runtime, _activate  # reuse an entirely offline runtime fixture


@pytest.mark.asyncio
async def test_reconcile_restores_a_missing_registration(runtime):
    activation = await _activate(runtime, if_missing=True)
    assert activation.strategy_id == "test.stores"
    assert activation.data_stores[0]["database"] == "acme_store_1"
    assert runtime.registry.get_activation("env-1", "test").activation_id == activation.activation_id


@pytest.mark.asyncio
async def test_reconcile_preserves_existing_configuration_and_pins(runtime):
    first = await _activate(runtime)
    first.data_stores[0]["release"] = "pinned-release"
    runtime.registry.update_activation_fields("env-1", "test", data_stores=first.data_stores)
    before = deepcopy(runtime.registry.get_activation("env-1", "test").__dict__)
    restored = await _activate(runtime, database="must_not_replace", if_missing=True)
    assert restored.already_active is True
    assert restored.activation_id == first.activation_id
    assert runtime.registry.get_activation("env-1", "test").__dict__ == before


@pytest.mark.asyncio
async def test_reconcile_cannot_replace_another_strategy(runtime):
    await _activate(runtime)
    runtime.registry.get_activation("env-1", "test").strategy_id = "another.strategy"
    with pytest.raises(KehrnelError) as exc:
        await _activate(runtime, if_missing=True)
    assert exc.value.code == "ACTIVATION_CONFLICT"


@pytest.mark.asyncio
async def test_concurrent_reconciliation_provisions_once(runtime, monkeypatch):
    original = runtime._activate_locked
    entered = asyncio.Event()
    release = asyncio.Event()
    calls = []

    async def delayed(*args, **kwargs):
        calls.append(args)
        entered.set()
        await release.wait()
        return await original(*args, **kwargs)

    monkeypatch.setattr(runtime, "_activate_locked", delayed)
    first = asyncio.create_task(_activate(runtime, if_missing=True))
    await entered.wait()
    second = asyncio.create_task(_activate(runtime, if_missing=True))
    await asyncio.sleep(0)
    release.set()
    one, two = await asyncio.gather(first, second)
    assert len(calls) == 1
    assert one.activation_id == two.activation_id
    assert two.already_active is True
