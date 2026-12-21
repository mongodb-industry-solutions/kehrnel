"""Behaviour tests for the ``startKehrnel`` ``--env-file`` flag.

These drive the bash launcher through ``bash`` as a subprocess. They skip
gracefully when no ``bash`` is available (the launcher already requires Git
Bash to run at all). No test ever reads the real ``.env.local`` — each uses a
throwaway dummy env file created in a pytest ``tmp_path``.
"""

from __future__ import annotations

import os
import shutil
import subprocess
from pathlib import Path

import pytest

REPO_ROOT = Path(__file__).resolve().parents[2]
SCRIPT = REPO_ROOT / "startKehrnel"


def _resolve_bash() -> str | None:
    """Resolve a REAL bash, mirroring startKehrnel.ps1.

    On Windows the ``bash`` on PATH is usually the WindowsApps WSL launcher
    stub, which cannot run a POSIX script against Windows paths. Prefer Git
    for Windows' bash, then any PATH bash that is not the WindowsApps stub.
    """
    for cand in (
        os.environ.get("KEHRNEL_BASH"),
        r"C:\Program Files\Git\bin\bash.exe",
        r"C:\Program Files (x86)\Git\bin\bash.exe",
    ):
        if cand and os.path.isfile(cand):
            return cand
    on_path = shutil.which("bash")
    if on_path and "WindowsApps" not in on_path:
        return on_path
    return None


bash = _resolve_bash()
pytestmark = pytest.mark.skipif(bash is None, reason="no usable (non-WSL-stub) bash available")


def _run_bash(script: str, cwd: Path) -> subprocess.CompletedProcess:
    return subprocess.run(
        [bash, "-c", script],
        cwd=str(cwd),
        capture_output=True,
        text=True,
    )


# Harness: source ONLY the load_env_file function from the launcher (so we do
# not trigger the uv/venv bootstrap or the uvicorn exec), then exercise it.
_HARNESS = r"""
set -euo pipefail
log() {{ printf '[startKehrnel] %s\n' "$*" >&2; }}
# Extract the load_env_file function definition from the real script.
eval "$(awk '/^load_env_file\(\) \{{/{{f=1}} f{{print}} f&&/^\}}/{{exit}}' '{script}')"
ENV_FILE="{env_file}"
load_env_file
printf 'AUTH=%s\n' "${{KEHRNEL_AUTH_ENABLED:-false}}"
printf 'ING=%s\n' "${{KEHRNEL_INIT_INGESTION_RUNTIME:-false}}"
printf 'QUOTED=%s\n' "${{KEHRNEL_API_KEYS:-UNSET}}"
"""


def test_env_file_exports_and_wins_over_default(tmp_path: Path):
    env_file = tmp_path / "dummy.env.local"
    env_file.write_text(
        "\n".join(
            [
                "# a comment line",
                "",
                "KEHRNEL_AUTH_ENABLED=true",
                "export KEHRNEL_INIT_INGESTION_RUNTIME=true",
                'KEHRNEL_API_KEYS="abc123"',
            ]
        )
        + "\n"
    )
    script = _HARNESS.format(script=SCRIPT.as_posix(), env_file=env_file.as_posix())
    proc = _run_bash(script, cwd=tmp_path)
    assert proc.returncode == 0, proc.stderr
    out = proc.stdout
    # AC2: the file's value wins over the ${VAR:-false} default.
    assert "AUTH=true" in out, out
    # export-prefixed line is handled.
    assert "ING=true" in out, out
    # AC4: surrounding quotes are stripped.
    assert "QUOTED=abc123" in out, out


def test_missing_env_file_is_hard_error(tmp_path: Path):
    missing = tmp_path / "does-not-exist.env"
    script = _HARNESS.format(script=SCRIPT.as_posix(), env_file=missing.as_posix())
    proc = _run_bash(script, cwd=tmp_path)
    assert proc.returncode != 0
    assert "startKehrnel" in proc.stderr


def test_help_lists_env_file():
    # AC1: --help runs fully and exits before any bootstrap.
    proc = subprocess.run(
        [bash, str(SCRIPT), "--help"],
        cwd=str(REPO_ROOT),
        capture_output=True,
        text=True,
    )
    assert proc.returncode == 0, proc.stderr
    assert "--env-file" in proc.stdout, proc.stdout


def test_script_syntax_ok():
    # AC5: no bash syntax regression.
    proc = subprocess.run(
        [bash, "-n", str(SCRIPT)],
        cwd=str(REPO_ROOT),
        capture_output=True,
        text=True,
    )
    assert proc.returncode == 0, proc.stderr
