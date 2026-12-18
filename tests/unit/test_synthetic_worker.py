import asyncio
import gc
import os
import threading
from copy import deepcopy
import weakref

import pytest

from kehrnel.engine.core.activation import EnvironmentActivation
from kehrnel.engine.core.errors import KehrnelError
from kehrnel.engine.core.manifest import StrategyManifest
from kehrnel.engine.core.runtime import StrategyRuntime
from kehrnel.engine.core.synthetic_jobs import SyntheticJobManager
from kehrnel.engine.core.synthetic_worker import SpawnJobExecutor, _SnapshotRegistry, resident_bytes


def runtime():
    manifest = StrategyManifest(id='test.synthetic', name='Synthetic worker fixture', domain='test', version='1',
        entrypoint='tests.helpers.synthetic_worker_strategy:MemoryStrategy')
    activation = EnvironmentActivation(env_id='env', domain='test', strategy_id=manifest.id, version='1', bindings={'extras': {'fixture': True}})
    return StrategyRuntime(_SnapshotRegistry(activation, manifest))


async def ignore_progress(**values):
    pass


def assert_reaped(pid):
    with pytest.raises(ProcessLookupError):
        os.kill(pid, 0)


@pytest.mark.asyncio
async def test_completed_workers_release_retained_heaps():
    executor = SpawnJobExecutor(memory_mb=512, timeout_seconds=20)
    async def run():
        return await executor.run(runtime(), env_id='env', domain='test', op='synthetic_generate_batch',
            payload={'allocate_mb': 64}, progress_cb=ignore_progress, should_cancel=lambda: False)
    await run()  # Warm the parent's spawn machinery before measuring its RSS.
    before = resident_bytes(os.getpid())
    pids = set()
    for _ in range(3):
        result, stats = await run()
        assert result['env_id'] == 'env'
        assert result['bytes_retained'] == 64 * 1024 * 1024
        assert result['pid'] != os.getpid()
        assert_reaped(result['pid'])
        pids.add(result['pid'])
    gc.collect()
    assert len(pids) == 3
    assert resident_bytes(os.getpid()) - before < 32 * 1024 * 1024


@pytest.mark.asyncio
@pytest.mark.parametrize('payload,timeout,memory,code', [
    ({'sleep': 60}, 1, 512, 'JOB_TIMEOUT'),
    ({'allocate_mb': 192, 'sleep': 5}, 20, 128, 'JOB_MEMORY_LIMIT'),
    ({'crash': True}, 20, 512, 'JOB_WORKER_EXITED'),
])
async def test_failed_workers_are_stopped_and_reaped(payload, timeout, memory, code):
    executor = SpawnJobExecutor(memory_mb=memory, timeout_seconds=timeout)
    with pytest.raises(KehrnelError) as caught:
        await executor.run(runtime(), env_id='env', domain='test', op='synthetic_generate_batch', payload=payload,
            progress_cb=ignore_progress, should_cancel=lambda: False)
    assert caught.value.code == code
    assert_reaped(caught.value.details['worker']['worker_pid'])


@pytest.mark.asyncio
@pytest.mark.parametrize('cancel_task', [False, True])
async def test_cancellation_stops_uncooperative_worker(cancel_task):
    executor = SpawnJobExecutor(memory_mb=512, timeout_seconds=20)
    cancel = threading.Event()
    ready = asyncio.Event()
    pid = None
    async def progress(**values):
        nonlocal pid
        pid = values['stats']['test_worker_pid']
        ready.set()
    task = asyncio.create_task(executor.run(runtime(), env_id='env', domain='test', op='synthetic_generate_batch',
        payload={'sleep': 60}, progress_cb=progress, should_cancel=cancel.is_set))
    await asyncio.wait_for(ready.wait(), 15)
    if cancel_task:
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await asyncio.wait_for(task, 10)
    else:
        cancel.set()
        with pytest.raises(KehrnelError) as caught:
            await asyncio.wait_for(task, 10)
        assert caught.value.code == 'JOB_CANCELED'
    assert_reaped(pid)


class MemoryStore:
    def __init__(self):
        self.records = {}
    def upsert(self, record):
        self.records[record['job_id']] = deepcopy(record)
    def patch(self, job_id, record):
        self.upsert(record)
    def get(self, job_id):
        return deepcopy(self.records.get(job_id))
    def list(self, **filters):
        return list(deepcopy(self.records).values())


class ControlledExecutor:
    memory_bytes = 0
    def __init__(self):
        self.release = asyncio.Event()
    async def run(self, runtime, **options):
        await self.release.wait()
        return {'ok': True}, {}


class Payload(dict):
    pass


@pytest.mark.asyncio
async def test_manager_bounds_history_releases_payloads_and_keeps_persisted_detail(monkeypatch):
    monkeypatch.setattr('kehrnel.engine.core.synthetic_jobs.available_memory_bytes', lambda: None)
    store, executor = MemoryStore(), ControlledExecutor()
    executor.release.set()
    manager = SyntheticJobManager(runtime(), store, executor=executor, history_limit=2)
    ids = []
    for _ in range(6):
        payload = Payload(patient_count=1, models=[{'definition': 'x' * 100_000}])
        reference = weakref.ref(payload)
        job = await manager.create_job(env_id='env', domain='test', op='synthetic_generate_batch', payload=payload)
        ids.append(job['job_id'])
        task = manager._tasks[job['job_id']]
        await task
        del payload, task
        gc.collect()
        assert reference() is None
    assert len(manager._jobs) == 2
    assert not manager._tasks and not manager._cancel_events and not manager._active
    for identifier in ids:
        stored = await manager.get_job(identifier)
        assert stored['status'] == 'completed'
        assert stored['request']['model_count'] == 1
        assert 'models' not in store.records[identifier]['payload']
    assert len(manager._jobs) == 2


@pytest.mark.asyncio
async def test_inline_and_background_work_share_one_admission_budget(monkeypatch):
    monkeypatch.setattr('kehrnel.engine.core.synthetic_jobs.available_memory_bytes', lambda: None)
    executor, rt = ControlledExecutor(), runtime()
    manager = SyntheticJobManager(rt, executor=executor)
    job = await manager.create_job(env_id='env', domain='test', op='synthetic_generate_batch', payload={})
    task = manager._tasks[job['job_id']]
    try:
        with pytest.raises(KehrnelError) as caught:
            await rt.dispatch('env', 'op', {'domain': 'test', 'op': 'SYNTHETIC_GENERATE_BATCH', 'payload': {'plan_only': True}})
        assert caught.value.code == 'JOBS_BUSY'
        assert caught.value.status == 429
        with pytest.raises(KehrnelError):
            await manager.create_job(env_id='env', domain='test', op='synthetic_generate_batch', payload={})
    finally:
        executor.release.set()
        await task
    assert not manager._active


@pytest.mark.asyncio
async def test_memory_pressure_rejects_work_before_creating_records(monkeypatch):
    monkeypatch.setattr('kehrnel.engine.core.synthetic_jobs.available_memory_bytes', lambda: 100 * 1024 * 1024)
    manager = SyntheticJobManager(runtime())
    with pytest.raises(KehrnelError) as caught:
        await manager.create_job(env_id='env', domain='test', op='synthetic_generate_batch', payload={})
    assert caught.value.code == 'JOB_MEMORY_PRESSURE'
    assert not manager._active and not manager._jobs


@pytest.mark.asyncio
async def test_history_has_a_byte_budget_as_well_as_a_record_limit(monkeypatch):
    monkeypatch.setattr('kehrnel.engine.core.synthetic_jobs.available_memory_bytes', lambda: None)
    class LargeResultExecutor:
        memory_bytes = 0
        async def run(self, runtime, **options):
            return {'summary': 'x' * 900_000}, {}
    store = MemoryStore()
    manager = SyntheticJobManager(runtime(), store, executor=LargeResultExecutor(), history_limit=50)
    for _ in range(7):
        job = await manager.create_job(env_id='env', domain='test', op='synthetic_generate_batch', payload={})
        await manager._tasks[job['job_id']]
    assert len(manager._jobs) <= 4
    assert len(store.records) == 7


@pytest.mark.asyncio
async def test_queued_cancellation_does_not_start_a_worker(monkeypatch):
    monkeypatch.setattr('kehrnel.engine.core.synthetic_jobs.available_memory_bytes', lambda: None)
    class NeverRun:
        memory_bytes = 0
        async def run(self, *args, **kwargs):
            pytest.fail('A canceled queued job must not start work')
    manager = SyntheticJobManager(runtime(), executor=NeverRun())
    job = await manager.create_job(env_id='env', domain='test', op='synthetic_generate_batch', payload={})
    task = manager._tasks[job['job_id']]
    await manager.cancel_job(job['job_id'])
    await task
    assert (await manager.get_job(job['job_id']))['status'] == 'canceled'
    assert not manager._active and not manager._tasks and not manager._cancel_events
