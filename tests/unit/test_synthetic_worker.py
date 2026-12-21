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
    activation = EnvironmentActivation(env_id='env', domain='test', strategy_id=manifest.id, version='1', activation_id='fixture-activation', bindings={'extras': {'fixture': True}})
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


def runtime_with_stores():
    from kehrnel.engine.core.manifest import AdapterRequirements
    from kehrnel.engine.core.store_setup import manifest_digest
    rt = runtime()
    activation, manifest = rt.registry.activation, rt.registry.manifest
    activation.domain = "test:evaluation"
    activation.config = {"database": "worker_fixture_one"}
    activation.config_hash = "fixture-config"
    manifest.adapters = AdapterRequirements(storage=["mongodb"])
    activation.bindings = {"db": {"provider": "mongodb", "uri": "mongodb://127.0.0.1:1/unused"}}
    activation.data_stores = [
        {"id": identifier, "database": database, "purpose": "test",
         "release": "activation-config:fixture-config", "release_kind": "activation-config",
         "setup": {"status": "ready", "config_hash": activation.config_hash,
                   "release": "activation-config:fixture-config", "manifest_digest": manifest_digest(manifest)}}
        for identifier, database in [("store-1", "worker_fixture_one"), ("store-2", "worker_fixture_two")]
    ]
    return rt


@pytest.mark.asyncio
async def test_spawned_job_keeps_selected_store_and_provenance(monkeypatch):
    monkeypatch.setattr('kehrnel.engine.core.synthetic_jobs.available_memory_bytes', lambda: None)
    manager = SyntheticJobManager(runtime_with_stores())
    job = await manager.create_job(env_id='env', domain='test:evaluation', op='synthetic_generate_batch',
        payload={}, metadata={'data_store': 'store-2'})
    await manager._tasks[job['job_id']]
    result = await manager.get_job(job['job_id'])
    assert result['status'] == 'completed', result
    assert result['result']['data_store'] == 'store-2'
    assert result['result']['database'] == 'worker_fixture_two'
    assert result['result']['job_id'] == job['job_id']
    assert result['result']['slot'] == 'test:evaluation'
    assert_reaped(result['result']['pid'])


@pytest.mark.asyncio
async def test_inline_worker_preserves_request_selected_variant_and_store(monkeypatch):
    from kehrnel.engine.core import request_scope
    monkeypatch.setattr('kehrnel.engine.core.synthetic_jobs.available_memory_bytes', lambda: None)
    rt = runtime_with_stores()
    SyntheticJobManager(rt)
    token = request_scope.bind(request_scope.RequestScope(slot='test:evaluation', data_store='store-2'))
    try:
        result = await rt.dispatch('env', 'op', {'domain': 'test', 'op': 'synthetic_generate_batch', 'payload': {}})
    finally:
        request_scope.reset(token)
    assert result['slot'] == 'test:evaluation'
    assert result['data_store'] == 'store-2'
    assert result['database'] == 'worker_fixture_two'
    assert_reaped(result['pid'])


@pytest.mark.asyncio
@pytest.mark.parametrize('guard,code', [('disabled', 'ENVIRONMENT_DISABLED'),
    ('production', 'DATA_STORE_PRODUCTION_SYNTHETIC_REFUSED'), ('unready', 'DATA_STORE_NOT_READY')])
async def test_worker_keeps_environment_and_store_guards(monkeypatch, guard, code):
    from kehrnel.engine.core.environment import EnvironmentRecord
    monkeypatch.setattr('kehrnel.engine.core.synthetic_jobs.available_memory_bytes', lambda: None)
    rt = runtime_with_stores()
    if guard == 'disabled':
        rt.registry.environment = EnvironmentRecord(env_id='env', metadata={'status': 'disabled'})
    elif guard == 'production':
        rt.registry.activation.data_stores[1]['purpose'] = 'production'
    else:
        rt.registry.activation.data_stores[1]['setup'] = {}
    manager = SyntheticJobManager(rt)
    with pytest.raises(KehrnelError) as caught:
        await rt.dispatch('env', 'op', {'domain': 'test:evaluation', 'data_store': 'store-2',
            'op': 'synthetic_generate_batch', 'payload': {}})
    assert caught.value.code == code
    assert not manager._active


@pytest.mark.asyncio
async def test_completed_job_keeps_study_summary_without_retaining_recipe(monkeypatch):
    monkeypatch.setattr('kehrnel.engine.core.synthetic_jobs.available_memory_bytes', lambda: None)
    executor = ControlledExecutor()
    executor.release.set()
    manager = SyntheticJobManager(runtime(), executor=executor)
    job = await manager.create_job(env_id='env', domain='test', op='synthetic_generate_batch',
        payload={'recipe': {'studyId': 'fixture-study', 'profile': 'fixture-profile', 'subjects': 7},
                 'persist': False, 'publish': True})
    await manager._tasks[job['job_id']]
    result = await manager.get_job(job['job_id'])
    assert result['request']['study_id'] == 'fixture-study'
    assert result['request']['profile'] == 'fixture-profile'
    assert result['request']['subjects'] == 7
    assert result['request']['persist'] is False
    assert result['request']['publish'] is True
    assert 'recipe' not in manager._jobs[job['job_id']]['payload']


@pytest.mark.asyncio
async def test_recovery_respects_capacity_and_does_not_replay_summaries(monkeypatch):
    monkeypatch.setattr('kehrnel.engine.core.synthetic_jobs.available_memory_bytes', lambda: None)
    store, executor = MemoryStore(), ControlledExecutor()
    for identifier in ['first', 'second']:
        store.upsert({'job_id': identifier, 'status': 'running', 'env_id': 'env', 'domain': 'test',
                      'op': 'synthetic_generate_batch', 'payload': {'allocate_mb': 1},
                      'activation_precondition': {key: 'fixture-' + key for key in
                          ('activationId', 'strategyId', 'configHash', 'manifestDigest', 'dataTargetDigest', 'effectiveConfigHash')}})
    store.upsert({'job_id': 'summary', 'status': 'running', 'env_id': 'env', 'domain': 'test',
                  'op': 'synthetic_generate_batch', 'payload': {'keys': ['models']}, 'request': {'model_count': 2}})
    manager = SyntheticJobManager(runtime(), store, executor=executor)
    counts = await manager.recover_incomplete_jobs(retry=True)
    assert counts == {'found': 3, 'retried': 1, 'failed': 2}
    assert store.records['second']['error']['code'] == 'JOBS_BUSY'
    assert store.records['summary']['error']['code'] == 'JOB_INTERRUPTED'
    assert len(manager._active) == 1
    executor.release.set()
    await manager._tasks['first']
    assert not manager._active


@pytest.mark.asyncio
@pytest.mark.parametrize("field,code", [
    ("activationId", "ACTIVATION_PRECONDITION_FAILED"),
    ("configHash", "ACTIVATION_PRECONDITION_FAILED"),
    ("dataTargetDigest", "DATA_TARGET_PRECONDITION_FAILED"),
])
async def test_inline_worker_rejects_stale_authorization_before_admission(monkeypatch, field, code):
    monkeypatch.setattr('kehrnel.engine.core.synthetic_jobs.available_memory_bytes', lambda: None)
    class NeverRun:
        memory_bytes = 0
        async def run(self, *args, **kwargs):
            pytest.fail("Stale authority must be rejected before a worker is admitted")
    rt = runtime_with_stores()
    manager = SyntheticJobManager(rt, executor=NeverRun())
    with pytest.raises(KehrnelError) as caught:
        await rt.dispatch('env', 'op', {
            'domain': 'test:evaluation', 'data_store': 'store-2',
            'op': 'synthetic_generate_batch', 'payload': {},
            '__activation_precondition': {field: 'stale-reviewed-value'},
        })
    assert caught.value.code == code
    assert not manager._active


@pytest.mark.asyncio
@pytest.mark.parametrize("change,code", [
    ("activation", "ACTIVATION_PRECONDITION_FAILED"),
    ("target", "DATA_TARGET_PRECONDITION_FAILED"),
])
async def test_spawned_worker_rechecks_parent_authority_after_snapshot_race(monkeypatch, change, code):
    monkeypatch.setattr('kehrnel.engine.core.synthetic_jobs.available_memory_bytes', lambda: None)
    class SwitchingExecutor(SpawnJobExecutor):
        async def run(self, runtime, **options):
            assert options['activation_precondition']['activationId'] == runtime.registry.activation.activation_id
            if change == 'activation':
                runtime.registry.activation.config_hash = 'changed-after-parent-check'
            else:
                runtime.registry.activation.data_stores[1]['database'] = 'unreviewed_target'
            return await super().run(runtime, **options)
    rt = runtime_with_stores()
    manager = SyntheticJobManager(rt, executor=SwitchingExecutor(timeout_seconds=20))
    with pytest.raises(KehrnelError) as caught:
        await rt.dispatch('env', 'op', {
            'domain': 'test:evaluation', 'data_store': 'store-2',
            'op': 'synthetic_generate_batch', 'payload': {},
        })
    assert caught.value.code == code
    assert 'worker' not in (caught.value.details or {})
    assert not manager._active


@pytest.mark.asyncio
@pytest.mark.parametrize('change,code', [
    ('activation', 'ACTIVATION_PRECONDITION_FAILED'),
    ('target', 'DATA_TARGET_PRECONDITION_FAILED'),
])
async def test_queued_job_persists_authority_and_rejects_changed_target(monkeypatch, change, code):
    monkeypatch.setattr('kehrnel.engine.core.synthetic_jobs.available_memory_bytes', lambda: None)
    rt, store = runtime_with_stores(), MemoryStore()
    manager = SyntheticJobManager(rt, store)
    job = await manager.create_job(env_id='env', domain='test:evaluation', op='synthetic_generate_batch',
        payload={}, metadata={'data_store': 'store-2'})
    pin = deepcopy(store.records[job['job_id']]['activation_precondition'])
    assert pin['activationId'] == rt.registry.activation.activation_id
    assert pin['dataTargetDigest']
    assert 'activation_precondition' not in job
    if change == 'activation':
        rt.registry.activation.config_hash = 'changed-after-queue'
    else:
        rt.registry.activation.data_stores[1]['database'] = 'changed-after-queue'
    await manager._tasks[job['job_id']]
    result = await manager.get_job(job['job_id'])
    assert result['status'] == 'failed'
    assert result['error']['code'] == code
    assert store.records[job['job_id']]['activation_precondition'] == pin
    assert not manager._active


@pytest.mark.asyncio
async def test_recovered_job_keeps_its_original_target_precondition(monkeypatch):
    monkeypatch.setattr('kehrnel.engine.core.synthetic_jobs.available_memory_bytes', lambda: None)
    rt, store = runtime_with_stores(), MemoryStore()
    prepared = await rt.prepare_synthetic_job(env_id='env', domain='test:evaluation',
        op='synthetic_generate_batch', payload={}, data_store='store-2')
    store.upsert({'job_id': 'recover-pinned', 'status': 'running', 'env_id': 'env',
        'domain': prepared['domain'], 'op': 'synthetic_generate_batch', 'payload': {},
        'data_store': prepared['data_store'], 'activation_precondition': prepared['activation_precondition']})
    rt.registry.activation.data_stores[1]['database'] = 'changed-during-restart'
    manager = SyntheticJobManager(rt, store)
    assert await manager.recover_incomplete_jobs(retry=True) == {'found': 1, 'retried': 1, 'failed': 0}
    await manager._tasks['recover-pinned']
    result = await manager.get_job('recover-pinned')
    assert result['status'] == 'failed'
    assert result['error']['code'] == 'DATA_TARGET_PRECONDITION_FAILED'


@pytest.mark.asyncio
@pytest.mark.parametrize('change,code', [
    ('activation', 'ACTIVATION_PRECONDITION_FAILED'),
    ('target', 'DATA_TARGET_PRECONDITION_FAILED'),
])
async def test_parent_revalidates_after_snapshot_before_admitting_worker(monkeypatch, change, code):
    from kehrnel.engine.core import synthetic_worker
    original = synthetic_worker.dispatch_snapshot
    async def switch_after_snapshot(rt, *args, **kwargs):
        snapshot = await original(rt, *args, **kwargs)
        if change == 'activation':
            rt.registry.activation.config_hash = 'changed-after-snapshot'
        else:
            rt.registry.activation.data_stores[1]['database'] = 'changed-after-snapshot'
        return snapshot
    monkeypatch.setattr(synthetic_worker, 'dispatch_snapshot', switch_after_snapshot)
    async def must_not_run(**values):
        pytest.fail('The child must wait for parent admission before strategy execution')
    with pytest.raises(KehrnelError) as caught:
        await SpawnJobExecutor(timeout_seconds=20).run(runtime_with_stores(), env_id='env',
            domain='test:evaluation', data_store='store-2', op='synthetic_generate_batch', payload={},
            progress_cb=must_not_run, should_cancel=lambda: False)
    assert caught.value.code == code
    assert_reaped(caught.value.details['worker']['worker_pid'])


@pytest.mark.asyncio
async def test_slow_parent_admission_respects_job_deadline(monkeypatch):
    rt = runtime()
    original = rt.prepare_synthetic_job
    calls = 0
    async def slow_admission(**options):
        nonlocal calls
        calls += 1
        if calls == 2:
            await asyncio.sleep(60)
        return await original(**options)
    monkeypatch.setattr(rt, 'prepare_synthetic_job', slow_admission)
    async def must_not_run(**values):
        pytest.fail('The worker must wait for successful parent admission')
    with pytest.raises(KehrnelError) as caught:
        await asyncio.wait_for(SpawnJobExecutor(timeout_seconds=1).run(rt, env_id='env',
            domain='test', op='synthetic_generate_batch', payload={},
            progress_cb=must_not_run, should_cancel=lambda: False), timeout=5)
    assert caught.value.code == 'JOB_TIMEOUT'
    assert_reaped(caught.value.details['worker']['worker_pid'])


def release_runtime(monkeypatch):
    rt = runtime_with_stores()
    store = rt.registry.activation.data_stores[1]
    store.update(release='release-a', release_kind='configuration-release')
    store['setup']['release'] = store['release']
    configs = {'release-a': {'database': store['database'], 'batch_size': 10},
               'release-b': {'database': store['database'], 'batch_size': 20}}
    async def load_release(env_id, activation, manifest, selected):
        return deepcopy(configs[selected['release']]), {'digest': selected['release']}
    monkeypatch.setattr(rt, '_store_config', load_release)
    return rt, store, configs


@pytest.mark.asyncio
@pytest.mark.parametrize('change', ['release', 'effective_config'])
async def test_queued_job_rejects_changed_release_config_in_same_database(monkeypatch, change):
    monkeypatch.setattr('kehrnel.engine.core.synthetic_jobs.available_memory_bytes', lambda: None)
    rt, store, configs = release_runtime(monkeypatch)
    manager = SyntheticJobManager(rt)
    job = await manager.create_job(env_id='env', domain='test:evaluation', op='synthetic_generate_batch',
        payload={}, metadata={'data_store': 'store-2'})
    pin = manager._jobs[job['job_id']]['activation_precondition']
    assert pin['storeRelease'] == 'release-a'
    assert pin['dataStoreId'] == 'store-2'
    assert pin['effectiveConfigHash'] == rt._config_hash(configs['release-a'])
    if change == 'release':
        store['release'] = store['setup']['release'] = 'release-b'
    else:
        configs['release-a']['batch_size'] = 99
    await manager._tasks[job['job_id']]
    result = await manager.get_job(job['job_id'])
    assert result['status'] == 'failed'
    assert result['error']['code'] == 'DATA_STORE_PRECONDITION_FAILED'
    assert not manager._active


@pytest.mark.asyncio
async def test_parent_rejects_release_switch_after_snapshot_in_same_database(monkeypatch):
    from kehrnel.engine.core import synthetic_worker
    rt, store, _ = release_runtime(monkeypatch)
    original = synthetic_worker.dispatch_snapshot
    async def repin_after_snapshot(*args, **kwargs):
        snapshot = await original(*args, **kwargs)
        store['release'] = store['setup']['release'] = 'release-b'
        return snapshot
    monkeypatch.setattr(synthetic_worker, 'dispatch_snapshot', repin_after_snapshot)
    async def must_not_run(**values):
        pytest.fail('An old snapshot must not run after the selected release changes')
    with pytest.raises(KehrnelError) as caught:
        await SpawnJobExecutor(timeout_seconds=20).run(rt, env_id='env', domain='test:evaluation',
            data_store='store-2', op='synthetic_generate_batch', payload={},
            progress_cb=must_not_run, should_cancel=lambda: False)
    assert caught.value.code == 'DATA_STORE_PRECONDITION_FAILED'
    assert_reaped(caught.value.details['worker']['worker_pid'])
