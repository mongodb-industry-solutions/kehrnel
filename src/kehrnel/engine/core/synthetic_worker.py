"""One spawned process per job: its heap and database clients die with the job."""
from __future__ import annotations

import asyncio
from copy import deepcopy
from dataclasses import replace
import json
import math
import multiprocessing
import os
from pathlib import Path
import signal
import subprocess
import time
import threading

from kehrnel.engine.core.errors import KehrnelError

MAX_MESSAGE_BYTES = 1024 * 1024


def resident_bytes(pid: int) -> int:
    """Current RSS, not the process's historical high-water mark."""
    try:
        if Path('/proc').exists():
            return int(Path(f'/proc/{pid}/statm').read_text().split()[1]) * os.sysconf('SC_PAGE_SIZE')
        return int(subprocess.check_output(['ps', '-o', 'rss=', '-p', str(pid)], timeout=2)) * 1024
    except (OSError, ValueError, IndexError, subprocess.SubprocessError):
        return 0


def available_memory_bytes() -> int | None:
    """Honor both host headroom and the containing cgroup's remaining budget."""
    budgets = []
    try:
        for line in Path('/proc/meminfo').read_text().splitlines():
            if line.startswith('MemAvailable:'):
                budgets.append(int(line.split()[1]) * 1024)
    except (OSError, ValueError):
        pass
    for limit_path, usage_path in (
        ('/sys/fs/cgroup/memory.max', '/sys/fs/cgroup/memory.current'),
        ('/sys/fs/cgroup/memory/memory.limit_in_bytes', '/sys/fs/cgroup/memory/memory.usage_in_bytes'),
    ):
        try:
            limit = int(Path(limit_path).read_text())
            usage = int(Path(usage_path).read_text())
            budgets.append(max(0, limit - usage))
        except (OSError, ValueError):
            pass
    return min(budgets) if budgets else None


class _SnapshotRegistry:
    """Job-local activation; never rewrites the API's registry file."""
    def __init__(self, activation, manifest, environment=None):
        self.activation, self.manifest = activation, manifest
        self.environment = environment

    def get_environment(self, env_id):
        return self.environment if env_id == self.activation.env_id else None

    def get_activation(self, env_id, domain=None):
        if env_id == self.activation.env_id and (domain is None or domain.lower() == self.activation.domain.lower()):
            return self.activation
        return None

    def get_manifest(self, strategy_id):
        return self.manifest if strategy_id == self.manifest.id else None

    def update_activation_fields(self, env_id, domain, **fields):
        if self.get_activation(env_id, domain):
            self.activation = replace(self.activation, **fields)
            return self.activation
        return None


async def dispatch_snapshot(runtime, env_id, domain, op, payload, data_store=None, job_id=None, activation_precondition=None):
    """Copy only the selected activation; never pickle a live client or runtime."""
    from kehrnel.engine.core.bindings_resolver import resolve_bindings
    runtime.ensure_environment_enabled(env_id)
    activation = runtime.registry.get_activation(env_id, domain)
    if activation is None:
        raise KehrnelError(code='ACTIVATION_NOT_FOUND', status=404, message='No active strategy for this environment and domain')
    manifest = runtime.registry.get_manifest(activation.strategy_id)
    if manifest is None:
        raise KehrnelError(code='STRATEGY_NOT_FOUND', status=404, message='Active strategy is unavailable')
    bindings = activation.bindings
    if not bindings and activation.bindings_ref:
        if runtime.bindings_resolver is None:
            raise KehrnelError(code='BINDINGS_RESOLVER_NOT_CONFIGURED', status=503, message='The active environment needs a bindings resolver')
        bindings = await resolve_bindings(
            runtime.bindings_resolver, bindings_ref=activation.bindings_ref, env_id=env_id,
            domain=activation.domain, strategy_id=activation.strategy_id, op='op',
            context={'payload': {'domain': domain, 'op': op, 'payload': payload, 'data_store': data_store}, 'activation_config': activation.config or {}},
        )
    return {
        'activation': deepcopy(replace(activation, bindings=bindings)),
        'manifest': deepcopy(manifest),
        'bundle_root': str(runtime.bundle_store.root) if runtime.bundle_store else None,
        'domain': domain, 'op': op, 'payload': payload,
        'environment': deepcopy(runtime.registry.get_environment(env_id)),
        'data_store': data_store, 'job_id': job_id,
        'activation_precondition': deepcopy(activation_precondition),
    }


def _send(connection, kind, data):
    message = json.dumps({'kind': kind, 'data': data}, allow_nan=False).encode()
    if len(message) > MAX_MESSAGE_BYTES:
        raise KehrnelError(code='JOB_RESULT_TOO_LARGE', status=413, message='Job output exceeds the bounded result size')
    connection.send_bytes(message)


def _worker_entry(snapshot, connection, cancel_event, admitted, address_limit, parent_pid):
    # A new interpreter avoids inheriting API threads, sockets and allocator arenas.
    if hasattr(os, 'setsid'):
        os.setsid()
    try:
        if os.name == 'posix' and Path('/proc').exists():
            import resource
            import ctypes
            # Stop an orphan immediately if the API is killed, including OOM exits.
            if ctypes.CDLL(None, use_errno=True).prctl(1, signal.SIGKILL) != 0:
                raise OSError("Could not establish worker parent-death protection")
            if os.getppid() != parent_pid:
                os._exit(1)
            resource.setrlimit(resource.RLIMIT_AS, (address_limit, address_limit))
        _send(connection, 'ready', {'pid': os.getpid()})
        # The parent revalidates live authority after spawn, before any plugin runs.
        while not admitted.wait(.1):
            if cancel_event.is_set() or os.getppid() != parent_pid:
                return

        async def run():
            from kehrnel.engine.core.runtime import StrategyRuntime
            from kehrnel.engine.core.bundle_store import BundleStore
            runtime = StrategyRuntime(
                _SnapshotRegistry(snapshot['activation'], snapshot['manifest'], snapshot['environment']),
                bundle_store=BundleStore(Path(snapshot['bundle_root'])) if snapshot['bundle_root'] else None,
            )

            async def progress(**values):
                _send(connection, 'progress', values)

            try:
                return await runtime.dispatch(snapshot['activation'].env_id, 'op', {
                    'domain': snapshot['domain'], 'op': snapshot['op'], 'payload': snapshot['payload'],
                    'data_store': snapshot['data_store'], '__job_id': snapshot['job_id'],
                    '__progress_cb': progress, '__should_cancel': cancel_event.is_set,
                    '__activation_precondition': snapshot.get('activation_precondition'),
                })
            finally:
                for cache in runtime._env_cache.values():
                    for entry in cache.get('adapters_by_loop', {}).values():
                        runtime._close_adapters(entry.get('adapters', {}))

        result = asyncio.run(run())
        _send(connection, 'result', result)
    except MemoryError:
        _send(connection, 'error', {'code': 'JOB_MEMORY_LIMIT', 'status': 413, 'message': 'Job exceeded its memory budget'})
    except KehrnelError as error:
        _send(connection, 'error', {'code': error.code, 'status': error.status, 'message': str(error), 'details': error.details})
    except BaseException as error:
        # Never forward tracebacks, bindings or arbitrary exception text over IPC.
        _send(connection, 'error', {'code': 'JOB_WORKER_FAILED', 'message': f'Job worker failed ({type(error).__name__})'})
    finally:
        connection.close()


def _stop_process(process, owns_group):
    def send(sig):
        try:
            if owns_group and hasattr(os, 'killpg'):
                os.killpg(process.pid, sig)
            elif process.is_alive():
                process.terminate() if sig == signal.SIGTERM else process.kill()
        except ProcessLookupError:
            pass
    send(signal.SIGTERM)
    process.join(timeout=2)
    if process.is_alive() or owns_group:
        send(signal.SIGKILL)
    process.join(timeout=2)


class SpawnJobExecutor:
    def __init__(self, *, memory_mb=512, timeout_seconds=900):
        if not all(math.isfinite(value) and value > 0 for value in (memory_mb, timeout_seconds)):
            raise ValueError('Job memory and timeout limits must be finite and positive')
        self.memory_bytes = int(memory_mb * 1024 * 1024)
        self.timeout_seconds = timeout_seconds

    async def run(self, runtime, *, env_id, domain, op, payload, progress_cb, should_cancel, data_store=None, job_id=None, activation_precondition=None):
        prepared = await runtime.prepare_synthetic_job(
            env_id=env_id, domain=domain, op=op, payload=payload,
            data_store=data_store, activation_precondition=activation_precondition,
        )
        domain, data_store = prepared['domain'], prepared['data_store']
        activation_precondition = prepared['activation_precondition']
        snapshot = await dispatch_snapshot(runtime, env_id, domain, op, payload, data_store, job_id, activation_precondition)
        loop = asyncio.get_running_loop()

        def progress(values):
            future = asyncio.run_coroutine_threadsafe(progress_cb(**values), loop)
            # A dead API loop must not leave its worker running indefinitely.
            future.result(timeout=10)

        def admit(remaining):
            future = asyncio.run_coroutine_threadsafe(runtime.prepare_synthetic_job(
                env_id=env_id, domain=domain, op=op, payload=payload, data_store=data_store,
                activation_precondition=snapshot.get('activation_precondition'),
            ), loop)
            try:
                future.result(timeout=min(10, max(0, remaining)))
            except TimeoutError as exc:
                future.cancel()
                raise KehrnelError(code='JOB_TIMEOUT', status=408, message='Job admission exceeded its deadline; worker stopped') from exc
            except BaseException:
                future.cancel()
                raise

        stopped = threading.Event()
        worker = asyncio.create_task(asyncio.to_thread(self._supervise, snapshot, progress,
            lambda: stopped.is_set() or should_cancel(), admit))
        try:
            return await asyncio.shield(worker)
        except asyncio.CancelledError:
            stopped.set()
            try:
                await asyncio.shield(worker)
            except Exception:
                pass
            raise

    def _supervise(self, snapshot, progress, should_cancel, admit):
        context = multiprocessing.get_context('spawn')
        receiving, sending = context.Pipe(duplex=False)
        canceled = context.Event()
        admitted = context.Event()
        process = context.Process(target=_worker_entry, args=(snapshot, sending, canceled, admitted, self.memory_bytes * 4, os.getpid()))
        started = time.monotonic()
        peak_rss = 0
        owns_group = False
        result = None
        received_result = False
        try:
            process.start()
            sending.close()
            while True:
                if should_cancel():
                    canceled.set()
                    raise KehrnelError(code='JOB_CANCELED', status=499, message='Job canceled; worker stopped')
                if time.monotonic() - started >= self.timeout_seconds:
                    raise KehrnelError(code='JOB_TIMEOUT', status=408, message='Job exceeded its execution deadline; worker stopped')
                peak_rss = max(peak_rss, resident_bytes(process.pid))
                if peak_rss > self.memory_bytes:
                    raise KehrnelError(code='JOB_MEMORY_LIMIT', status=413, message='Job exceeded its memory budget; worker stopped')
                if receiving.poll(.1):
                    try:
                        message = json.loads(receiving.recv_bytes(MAX_MESSAGE_BYTES))
                    except EOFError:
                        break
                    kind, data = message['kind'], message['data']
                    if kind == 'ready':
                        owns_group = hasattr(os, 'killpg') and data['pid'] == process.pid
                        admit(self.timeout_seconds - (time.monotonic() - started))
                        if should_cancel():
                            canceled.set()
                            raise KehrnelError(code='JOB_CANCELED', status=499, message='Job canceled before worker admission')
                        admitted.set()
                    elif kind == 'progress':
                        progress(data)
                    elif kind == 'result':
                        result, received_result = data, True
                    elif kind == 'error':
                        raise KehrnelError(code=data['code'], status=int(data.get('status', 500)), message=data['message'], details=data.get('details'))
                elif not process.is_alive():
                    # A final message may arrive between poll() and the exit check.
                    if receiving.poll():
                        continue
                    break
            process.join(timeout=1)
            if not received_result or process.exitcode != 0:
                raise KehrnelError(code='JOB_WORKER_EXITED', status=500, message='Job worker exited before successful completion')
            return result, {'worker_pid': process.pid, 'worker_peak_rss_bytes': peak_rss, 'duration_seconds': round(time.monotonic() - started, 3)}
        except KehrnelError as error:
            error.details = {**(error.details or {}), "worker": {"worker_pid": process.pid,
                "worker_peak_rss_bytes": peak_rss, "duration_seconds": round(time.monotonic() - started, 3)}}
            raise
        finally:
            if process.pid is not None:
                _stop_process(process, owns_group)
                process.close()
            receiving.close()
            sending.close()
