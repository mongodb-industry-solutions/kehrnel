"""Subprocess bridge for CDISC CORE, Pinnacle 21, and compatible validators."""

from __future__ import annotations

import asyncio
import json
import os
import signal
import subprocess
import sys
import tempfile
from pathlib import Path
from typing import Any, Dict, List


# A separate exec wrapper avoids preexec_fn, which is unsafe in threaded hosts.
# The inherited file-size limit bounds a fast direct output-file write between
# monitor checks. Pipes are accounted for separately in the combined budget.
_POSIX_LIMIT_EXEC = """
import os, resource, sys
limit = int(sys.argv[1])
for inherited in resource.getrlimit(resource.RLIMIT_FSIZE):
    if inherited != resource.RLIM_INFINITY:
        limit = min(limit, inherited)
resource.setrlimit(resource.RLIMIT_FSIZE, (limit, limit))
os.execvpe(sys.argv[2], sys.argv[2:], os.environ)
"""


def _read_prefix(path: Path, limit: int) -> bytes:
    """Read at most ``limit`` bytes without loading the whole file."""
    with path.open("rb") as handle:
        return handle.read(limit)


class CommandValidationEngine:
    """Run a validator through a bounded JSON envelope protocol.

    ``argv`` must contain ``{input}`` and may contain ``{output}``. The input
    file contains the snapshot, canonical datasets, and caller options. The
    adapter reads a JSON result from the output file or stdout. A shell is never
    used. ``max_output_bytes`` applies to stdout, stderr and the result file
    combined, including logs when a separate result file is present.
    """

    def __init__(
        self,
        argv: List[str],
        *,
        timeout_seconds: int = 900,
        max_output_bytes: int = 20_000_000,
        environment: Dict[str, str] | None = None,
    ):
        if not argv or not all(isinstance(item, str) and item for item in argv):
            raise ValueError("validation command argv must be a non-empty string array")
        if not any("{input}" in item for item in argv):
            raise ValueError("validation command argv must include {input}")
        self.argv = list(argv)
        self.timeout_seconds = int(timeout_seconds)
        self.max_output_bytes = int(max_output_bytes)
        if self.timeout_seconds <= 0 or self.max_output_bytes <= 0:
            raise ValueError("validation timeout and output limit must be positive")
        self.environment = dict(environment or {})

    async def validate(
        self,
        *,
        snapshot: Dict[str, Any],
        datasets: List[Dict[str, Any]],
        options: Dict[str, Any],
    ) -> Dict[str, Any]:
        envelope = {"protocol": "kehrnel-validation/v1", "snapshot": snapshot, "datasets": datasets, "options": options}
        with tempfile.TemporaryDirectory(prefix="kehrnel-validation-") as directory:
            root = Path(directory)
            input_path = root / "input.json"
            output_path = root / "output.json"
            async def blocking(operation):
                # Keep JSON/file work off the API event loop and finish any
                # in-flight file access before the temporary directory closes.
                task = asyncio.create_task(asyncio.to_thread(operation))
                try:
                    return await asyncio.shield(task)
                except asyncio.CancelledError:
                    await task
                    raise

            await blocking(lambda: input_path.write_text(
                json.dumps(envelope, ensure_ascii=False, default=str), encoding="utf-8"))
            argv = [item.replace("{input}", str(input_path)).replace("{output}", str(output_path)) for item in self.argv]
            env = {**os.environ, **self.environment}
            launch = ([sys.executable, "-c", _POSIX_LIMIT_EXEC, str(self.max_output_bytes + 1), *argv]
                      if os.name == "posix" else argv)
            process = await asyncio.create_subprocess_exec(
                *launch, stdin=subprocess.DEVNULL,
                stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE,
                limit=min(65536, self.max_output_bytes + 1),
                start_new_session=os.name == "posix", env=env,
            )
            stdout = bytearray()
            stderr = bytearray()
            pipe_bytes = 0

            def check_budget():
                try:
                    file_bytes = output_path.stat().st_size
                except FileNotFoundError:
                    file_bytes = 0
                if pipe_bytes + file_bytes > self.max_output_bytes:
                    raise RuntimeError("validator output exceeds configured limit")

            async def drain(stream, captured, capture_limit):
                nonlocal pipe_bytes
                while chunk := await stream.read(65536):
                    pipe_bytes += len(chunk)
                    check_budget()
                    remaining = capture_limit - len(captured)
                    if remaining > 0:
                        captured.extend(chunk[:remaining])

            async def monitor():
                while True:
                    check_budget()
                    if process.returncode is not None:
                        return
                    await asyncio.sleep(0.02)

            tasks = [asyncio.create_task(drain(process.stdout, stdout, self.max_output_bytes)),
                     asyncio.create_task(drain(process.stderr, stderr, 4096)),
                     asyncio.create_task(monitor())]
            try:
                try:
                    await asyncio.wait_for(asyncio.gather(*tasks), timeout=self.timeout_seconds)
                except TimeoutError as exc:
                    raise subprocess.TimeoutExpired(argv, self.timeout_seconds) from exc
                await process.wait()
                check_budget()
                if process.returncode != 0:
                    detail = stderr.decode("utf-8", errors="replace")
                    raise RuntimeError(f"validator exited with status {process.returncode}: {detail}")
                def parse_result():
                    has_result_file = output_path.is_file()
                    content = (_read_prefix(output_path, self.max_output_bytes + 1)
                               if has_result_file else bytes(stdout))
                    if len(content) + (pipe_bytes if has_result_file else 0) > self.max_output_bytes:
                        raise RuntimeError("validator output exceeds configured limit")
                    parsed = json.loads(content.decode("utf-8"))
                    if not isinstance(parsed, dict) or not isinstance(parsed.get("findings", []), list):
                        raise RuntimeError("validator output must be an object containing a findings array")
                    return parsed

                return await blocking(parse_result)
            finally:
                # Stop descendants too: a failed validator must not leave a
                # child holding pipes open or continuing to write temporary data.
                try:
                    if os.name == "posix":
                        os.killpg(process.pid, signal.SIGKILL)
                    elif process.returncode is None:
                        process.kill()
                except ProcessLookupError:
                    pass
                for task in tasks:
                    if not task.done():
                        task.cancel()
                await asyncio.gather(*tasks, return_exceptions=True)

                async def discard(stream):
                    # Release paused pipe transports after termination without
                    # collecting another unbounded communicate() result.
                    while await stream.read(65536):
                        pass

                await asyncio.gather(discard(process.stdout), discard(process.stderr), process.wait())
