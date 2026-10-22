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


def _print_bash_only(env=None):
    """Invoke the wrapper's resolution-only mode and return the CompletedProcess."""
    return subprocess.run(
        [
            "powershell",
            "-NoProfile",
            "-File",
            str(WRAPPER),
            "-PrintBashOnly",
        ],
        capture_output=True,
        text=True,
        cwd=str(REPO_ROOT),
        env=env,
    )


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


def test_docs_mention_the_powershell_entrypoint():
    readme_dev = (REPO_ROOT / "README-dev.md").read_text(encoding="utf-8")
    assert "startKehrnel.ps1" in readme_dev, (
        "README-dev.md does not tell Windows users about startKehrnel.ps1"
    )
