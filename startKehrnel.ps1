# PowerShell entrypoint for the POSIX `startKehrnel` script.
# Resolves a real Git Bash (never the WindowsApps WSL stub) and delegates, forwarding
# every argument verbatim and propagating the exit code.
#
# Usage: .\startKehrnel.ps1 [options] [-- <extra uvicorn args>]
#        .\startKehrnel.ps1 --skip-sync
#        .\startKehrnel.ps1 -PrintBashOnly      # print the resolved bash and exit
#
# Options are those of ./startKehrnel (--host, --port, --reload, --no-reload,
# --build-docs, --skip-docs, --skip-sync, --force-sync, -h/--help) and are passed
# through unchanged. Set $env:KEHRNEL_BASH to override bash resolution.

param(
    [switch]$PrintBashOnly
)

$ErrorActionPreference = "Stop"

function Resolve-Bash {
    # $env:KEHRNEL_BASH wins when it points at a real file.
    if ($env:KEHRNEL_BASH) {
        if (Test-Path -LiteralPath $env:KEHRNEL_BASH -PathType Leaf) {
            return (Resolve-Path -LiteralPath $env:KEHRNEL_BASH).Path
        }
        Write-Error "KEHRNEL_BASH is set to '$env:KEHRNEL_BASH' but that file does not exist. Point it at bash.exe from Git for Windows (https://git-scm.com/download/win), or unset it to auto-detect."
    }

    $candidates = @(
        "C:\Program Files\Git\bin\bash.exe",
        "C:\Program Files (x86)\Git\bin\bash.exe"
    )
    if ($env:ProgramFiles) {
        $candidates += (Join-Path $env:ProgramFiles "Git\bin\bash.exe")
    }
    if (${env:ProgramFiles(x86)}) {
        $candidates += (Join-Path ${env:ProgramFiles(x86)} "Git\bin\bash.exe")
    }

    # git.exe-relative: <git root>\cmd\git.exe -> <git root>\bin\bash.exe
    $gitCmd = Get-Command git -ErrorAction SilentlyContinue
    if ($gitCmd) {
        $gitRoot = Split-Path (Split-Path $gitCmd.Source)
        if ($gitRoot) {
            $candidates += (Join-Path $gitRoot "bin\bash.exe")
        }
    }

    foreach ($candidate in $candidates) {
        if ($candidate -and (Test-Path -LiteralPath $candidate -PathType Leaf)) {
            return (Resolve-Path -LiteralPath $candidate).Path
        }
    }

    # Last resort: a bash.exe on PATH that is NOT the WindowsApps WSL stub.
    foreach ($onPath in @(Get-Command bash.exe -All -ErrorAction SilentlyContinue)) {
        if ($onPath.Source -and $onPath.Source -notmatch 'WindowsApps') {
            return $onPath.Source
        }
    }

    Write-Error "No usable bash found. startKehrnel is a bash script; install Git for Windows (https://git-scm.com/download/win) so that 'C:\Program Files\Git\bin\bash.exe' exists, or set `$env:KEHRNEL_BASH to a bash.exe. Note that the 'bash' shipped via WindowsApps is the WSL launcher stub and cannot run this script."
}

$bash = Resolve-Bash

if ($PrintBashOnly) {
    Write-Output $bash
    exit 0
}

$script = Join-Path $PSScriptRoot "startKehrnel"
if (-not (Test-Path -LiteralPath $script -PathType Leaf)) {
    Write-Error "Cannot find the startKehrnel script next to this wrapper (expected at '$script')."
}

& $bash $script @args
exit $LASTEXITCODE
