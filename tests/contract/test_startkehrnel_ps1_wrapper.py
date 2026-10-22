"""Contract tests for the PowerShell entrypoint wrapper (`startKehrnel.ps1`).

The wrapper exists so Windows users can launch the POSIX `startKehrnel` script from
PowerShell. The critical behaviour is that it resolves a *real* bash (Git Bash) and
never the `WindowsApps` WSL stub, which is what `bash` on PATH usually points at.

These tests shell out to PowerShell, so they are Windows-only and skip elsewhere.
"""

import shutil
import subprocess
import sys
from pathlib import Path

import pytest

REPO_ROOT = Path(__file__).resolve().parents[2]
WRAPPER = REPO_ROOT / "startKehrnel.ps1"

pytestmark = pytest.mark.skipif(
    sys.platform != "win32" or shutil.which("powershell") is None,
    reason="startKehrnel.ps1 is a Windows entrypoint; requires win32 and powershell on PATH",
)


def _run_wrapper(*args, env=None):
    """Invoke the wrapper with the given arguments and return the CompletedProcess."""
    return subprocess.run(
        ["powershell", "-NoProfile", "-File", str(WRAPPER), *args],
        capture_output=True,
        text=True,
        cwd=str(REPO_ROOT),
        env=env,
    )


def _print_bash_only(env=None):
    """Invoke the wrapper's resolution-only mode and return the CompletedProcess."""
    return _run_wrapper("--print-bash-only", env=env)


def test_wrapper_script_exists():
    assert WRAPPER.is_file(), f"Missing PowerShell entrypoint: {WRAPPER}"


def test_print_bash_only_resolves_a_non_wsl_bash():
    result = _print_bash_only()
    assert result.returncode == 0, (
        f"-PrintBashOnly exited {result.returncode}\n"
        f"stdout: {result.stdout}\nstderr: {result.stderr}"
    )
    resolved = result.stdout.strip().splitlines()[-1].strip() if result.stdout.strip() else ""
    assert resolved.lower().endswith("bash.exe"), f"Expected a bash.exe path, got: {resolved!r}"
    assert "windowsapps" not in resolved.lower(), (
        f"Resolved the WSL stub instead of Git Bash: {resolved!r}"
    )
    assert Path(resolved).is_file(), f"Resolved bash does not exist on disk: {resolved!r}"


def test_arguments_reach_the_bash_script():
    """--help must be handled by startKehrnel itself, proving pass-through works."""
    result = _run_wrapper("--help")
    assert result.returncode == 0, (
        f"--help exited {result.returncode}\nstderr: {result.stderr}"
    )
    assert "Usage: ./startKehrnel" in result.stdout, (
        f"--help did not reach the bash script; stdout was: {result.stdout!r}"
    )


def test_bare_double_dash_is_not_swallowed_as_a_switch_abbreviation():
    """Regression: a declared param() made PowerShell bind a bare `--` by prefix.

    With a `[switch]$PrintBashOnly` parameter the separator was consumed as an
    abbreviation of the switch name (so the wrapper printed a bash path instead
    of starting the runtime); declaring any parameter instead produced "the
    parameter name '' is ambiguous". The separator must reach the bash script,
    which forwards everything after it to uvicorn.
    """
    result = _run_wrapper("--", "--some-uvicorn-flag")
    combined = result.stdout + result.stderr

    # The separator must not bind to a wrapper parameter by prefix.
    assert "is ambiguous" not in combined, (
        f"`--` bound to a declared parameter by prefix: {combined!r}"
    )
    # Nor may it silently trigger the wrapper's print-and-exit path.
    assert not result.stdout.strip().lower().endswith("bash.exe"), (
        f"`--` triggered --print-bash-only instead of being forwarded: {result.stdout!r}"
    )
    # It must reach the bash script, which announces itself before bootstrapping.
    assert "[startKehrnel]" in combined, (
        f"`--` never reached the bash script; output was: {combined!r}"
    )


def test_docs_mention_the_powershell_entrypoint():
    readme_dev = (REPO_ROOT / "README-dev.md").read_text(encoding="utf-8")
    assert "startKehrnel.ps1" in readme_dev, (
        "README-dev.md does not tell Windows users about startKehrnel.ps1"
    )
