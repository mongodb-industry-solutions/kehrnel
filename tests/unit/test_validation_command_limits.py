import asyncio
import json
import os
import subprocess
import sys
from pathlib import Path
from time import monotonic

import pytest

from kehrnel.persistence.validation import CommandValidationEngine


async def validate(code, *, limit=2048, timeout=3):
    adapter = CommandValidationEngine([sys.executable, '-c', code, '{input}', '{output}'],
                                     max_output_bytes=limit, timeout_seconds=timeout)
    return await adapter.validate(snapshot={}, datasets=[], options={})


@pytest.mark.asyncio
async def test_stdout_result_and_stderr_logs_fit_combined_budget():
    result = await validate("import os; os.write(2,b'notice'); os.write(1,b'{\"findings\":[]}')", limit=21)
    assert result == {'findings': []}


@pytest.mark.asyncio
@pytest.mark.parametrize('stream', [1, 2])
async def test_logging_is_limited_even_with_small_result_file(stream):
    code = f"import os,sys; open(sys.argv[2],'w').write('{{\"findings\":[]}}'); os.write({stream},b'x'*4096)"
    with pytest.raises(RuntimeError, match='output exceeds configured limit'):
        await validate(code)


@pytest.mark.asyncio
async def test_separate_streams_share_one_budget():
    code = "import os; os.write(1,b' '*1100); os.write(2,b' '*1100)"
    with pytest.raises(RuntimeError, match='output exceeds configured limit'):
        await validate(code)


@pytest.mark.asyncio
async def test_result_file_and_both_streams_share_one_budget():
    code = "import os,sys; open(sys.argv[2],'w').write('{\"findings\":[],\"padding\":\"'+'x'*850+'\"}'); os.write(1,b' '*600); os.write(2,b' '*600)"
    with pytest.raises(RuntimeError, match='output exceeds configured limit'):
        await validate(code)


@pytest.mark.asyncio
async def test_unbounded_logger_is_stopped_before_timeout(tmp_path):
    marker = tmp_path / 'unexpected-completion'
    code = f"import os,time; os.write(2,b'x'*4096); time.sleep(10); open({str(marker)!r},'w').write('done')"
    start = monotonic()
    with pytest.raises(RuntimeError, match='output exceeds configured limit'):
        await validate(code, timeout=5)
    assert monotonic() - start < 3
    assert not marker.exists()


@pytest.mark.asyncio
@pytest.mark.skipif(os.name != 'posix', reason='POSIX inherited file quota')
async def test_large_output_write_has_an_inherited_file_quota():
    code = "import os,sys,time; f=open(sys.argv[2],'wb',buffering=0); f.write(b'x'*1_000_000); time.sleep(5)"
    with pytest.raises(RuntimeError, match='output exceeds configured limit'):
        await validate(code, timeout=3)


@pytest.mark.asyncio
async def test_timeout_keeps_public_exception_type():
    with pytest.raises(subprocess.TimeoutExpired):
        await validate('import time; time.sleep(10)', timeout=1)


@pytest.mark.asyncio
async def test_failure_detail_is_a_bounded_stderr_prefix():
    with pytest.raises(RuntimeError) as caught:
        await validate("import os,sys; os.write(2,b'x'*5000); sys.exit(7)", limit=6000)
    assert 'status 7' in str(caught.value)
    assert len(str(caught.value)) < 4200


@pytest.mark.parametrize('kwargs', [{'max_output_bytes': 0}, {'max_output_bytes': -1}, {'timeout_seconds': 0}])
def test_nonpositive_limits_are_rejected(kwargs):
    with pytest.raises(ValueError, match='positive'):
        CommandValidationEngine([sys.executable, '{input}'], **kwargs)


@pytest.mark.asyncio
@pytest.mark.skipif(os.name != 'posix', reason='process-group cancellation assertion')
async def test_cancellation_stops_its_child_process(tmp_path):
    pid_file = tmp_path / 'pid'
    code = f"import os,time; open({str(pid_file)!r},'w').write(str(os.getpid())); time.sleep(10)"
    task = asyncio.create_task(validate(code, timeout=8))
    for _ in range(100):
        if pid_file.exists(): break
        await asyncio.sleep(0.01)
    assert pid_file.exists()
    pid = int(pid_file.read_text())
    task.cancel()
    with pytest.raises(asyncio.CancelledError): await task
    with pytest.raises(ProcessLookupError): os.kill(pid, 0)


@pytest.mark.asyncio
@pytest.mark.skipif(os.name != 'posix', reason='POSIX file quota')
async def test_one_direct_file_write_cannot_overshoot_the_file_quota(tmp_path):
    probe = tmp_path / 'quota-probe'
    code = (f"import json; f=open({str(probe)!r},'wb',buffering=0); "
            "written=f.write(b'x'*1_000_000); f.close(); "
            "print(json.dumps({'findings':[], 'written':written}))")
    result = await validate(code)
    assert result['written'] == probe.stat().st_size
    assert probe.stat().st_size <= 2049


@pytest.mark.asyncio
async def test_large_pipe_burst_does_not_deadlock_cleanup():
    code = "import os\nwhile True:\n os.write(1,b'x'*65536)\n os.write(2,b'x'*65536)"
    with pytest.raises(RuntimeError, match='output exceeds configured limit'):
        await asyncio.wait_for(validate(code, timeout=5), timeout=3)
