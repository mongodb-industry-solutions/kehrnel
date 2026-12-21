"""Test workload deliberately retains allocations until its process exits."""
import asyncio
import os

RETAINED = []


class MemoryStrategy:
    def __init__(self, manifest):
        self.manifest = manifest

    async def run_op(self, context, op, payload):
        size = int(payload.get('allocate_mb', 0)) * 1024 * 1024
        allocation = bytearray(size)
        for offset in range(0, size, 4096):
            allocation[offset] = 1
        RETAINED.append(allocation)
        progress = context.meta.get('progress_cb')
        if progress:
            await progress(progress=25, phase='allocated', stats={'test_worker_pid': os.getpid()})
        if payload.get('crash'):
            os._exit(17)
        await asyncio.sleep(payload.get('sleep', .2))
        return {'ok': True, 'pid': os.getpid(), 'bytes_retained': sum(map(len, RETAINED)), 'env_id': context.environment_id,
            'data_store': (context.meta.get('data_store') or {}).get('id'),
            'database': context.config.get('database'), 'slot': context.meta.get('slot'),
            'job_id': context.meta.get('job_id'),
            'threshold': context.config.get('threshold'),
            'release': (context.meta.get('release') or {}).get('digest')}
