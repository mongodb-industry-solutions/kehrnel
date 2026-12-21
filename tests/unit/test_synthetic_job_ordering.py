"""Queued jobs must be durable before their worker can run."""

import asyncio
import threading

import pytest

from kehrnel.engine.core.synthetic_jobs import SyntheticJobManager


class BlockingStore:
    def __init__(self):
        self.entered = threading.Event()
        self.release = threading.Event()

    def upsert(self, record):
        self.entered.set()
        assert self.release.wait(timeout=3)

    def patch(self, job_id, record):
        pass


class TestExecutor:
    async def run(self, runtime, **options):
        return await runtime.dispatch(options["env_id"], "op", options["payload"]), {}


class RecordingRuntime:
    def __init__(self):
        self.started = threading.Event()

    async def prepare_synthetic_job(self, **options):
        return {"domain": options["domain"], "data_store": options.get("data_store"),
                "activation_precondition": {"activationId": "fixture-activation"}}

    async def dispatch(self, env_id, operation, payload):
        self.started.set()
        return {"ok": True}


@pytest.mark.asyncio
async def test_worker_waits_for_queued_job_persistence():
    store = BlockingStore()
    runtime = RecordingRuntime()
    manager = SyntheticJobManager(runtime, store=store, executor=TestExecutor())
    creating = asyncio.create_task(
        manager.create_job(env_id="env", domain="openehr", op="synthetic_generate_batch", payload={"patient_count": 1})
    )
    try:
        assert await asyncio.to_thread(store.entered.wait, 1)
        await asyncio.sleep(0.05)
        assert not runtime.started.is_set()
    finally:
        store.release.set()
    created = await asyncio.wait_for(creating, timeout=2)
    await asyncio.wait_for(manager._tasks[created["job_id"]], timeout=2)
    assert runtime.started.is_set()
