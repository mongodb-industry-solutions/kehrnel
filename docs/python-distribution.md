# Official Python distribution

Kehrnel 0.3.1 is distributed as `kehrnel-core` through GitHub Releases.
Use Python 3.11 or newer. This release supplies a wheel, source archive and
`SHA256SUMS`. It is not a PyPI publication. The openEHR API requires the
`api,cli` extras; MongoDB remains an external service.

## Install the release

Run these commands in a download directory on Linux or macOS after the
0.3.1 release has been published:

```sh
release_url=https://github.com/mongodb-industry-solutions/kehrnel/releases/download/v0.3.1
curl --fail --location --remote-name "$release_url/kehrnel_core-0.3.1-py3-none-any.whl"
curl --fail --location --remote-name "$release_url/kehrnel_core-0.3.1.tar.gz"
curl --fail --location --remote-name "$release_url/SHA256SUMS"
shasum -a 256 -c SHA256SUMS
python3 -m venv "$HOME/kehrnel-0.3.1"
"$HOME/kehrnel-0.3.1/bin/python" -m pip install './kehrnel_core-0.3.1-py3-none-any.whl[api,cli]'
"$HOME/kehrnel-0.3.1/bin/python" -c 'import kehrnel; print(kehrnel.__version__)'
```

Do not continue if a checksum fails. Keep the previous environment until the
upgrade passes your smoke checks.

### Windows PowerShell

Use an installed Python 3.11 or newer. This example selects Python 3.11 with
the Windows Python launcher. Run it after the release is published:

```powershell
$ErrorActionPreference = 'Stop'
$releaseUrl = 'https://github.com/mongodb-industry-solutions/kehrnel/releases/download/v0.3.1'
$releaseDir = Join-Path $env:TEMP 'kehrnel-0.3.1-release'
New-Item -ItemType Directory -Force -Path $releaseDir | Out-Null
$assets = @('kehrnel_core-0.3.1-py3-none-any.whl', 'kehrnel_core-0.3.1.tar.gz')
foreach ($asset in ($assets + @('SHA256SUMS'))) {
    Invoke-WebRequest -Uri "$releaseUrl/$asset" -OutFile (Join-Path $releaseDir $asset)
}
$checksums = Get-Content (Join-Path $releaseDir 'SHA256SUMS')
foreach ($asset in $assets) {
    $pattern = '^[0-9a-fA-F]{64}\s+\*?' + [regex]::Escape($asset) + '$'
    $lines = @($checksums | Where-Object { $_ -match $pattern })
    if ($lines.Count -ne 1) { throw "Missing or duplicate checksum for $asset" }
    $expected = ($lines[0] -split '\s+')[0]
    $actual = (Get-FileHash (Join-Path $releaseDir $asset) -Algorithm SHA256).Hash
    if ($actual -ne $expected) { throw "Checksum mismatch for $asset" }
}
$venvPath = Join-Path $env:USERPROFILE 'kehrnel-0.3.1'
py -3.11 -m venv $venvPath
if ($LASTEXITCODE -ne 0) { throw 'Virtual environment creation failed' }
$python = Join-Path $venvPath 'Scripts\python.exe'
$wheelPath = Join-Path $releaseDir 'kehrnel_core-0.3.1-py3-none-any.whl'
& $python -m pip install "${wheelPath}[api,cli]"
if ($LASTEXITCODE -ne 0) { throw 'Installation failed' }
& $python -c 'import kehrnel; print(kehrnel.__version__)'
```

The version must report `0.3.1`. Stop the old API process and start the new
executable from the **existing service working directory**, retaining the
existing configuration and environment variables:

```powershell
& "$env:USERPROFILE\kehrnel-0.3.1\Scripts\python.exe" -m uvicorn kehrnel.api.app:app --host 127.0.0.1 --port 8082 --env-file .env.local
```

Use the actual configuration filename and existing bind address/port for the
installation. Keep the old virtual environment for rollback. The checks and
configuration requirements below apply on Windows as well.

## Upgrade an existing local API

Stop the existing API process, then run the new executable from the **same
service working directory**, with its existing environment variables and
configuration file. For a local API listening on port 8082:

```sh
"$HOME/kehrnel-0.3.1/bin/python" -m uvicorn kehrnel.api.app:app \
  --host 127.0.0.1 --port 8082 --env-file .env.local
```

Use your actual configuration filename if different. Retain the existing
registry path/backend, MongoDB connections, API keys, environment selection
and data-store selection. The configuration database and each sandbox data
store are separate; installing a wheel does not create or migrate them.
Relative registry and bundle paths depend on the working directory. For a
service manager, change its executable to the new environment and retain its
working directory and configuration.

Verify `GET /health` reports `version: "0.3.1"` using your existing authentication.
Repeat a composition save/read and the patient queries against the intended
data store. Requests with several stores must retain the same
`x-kehrnel-env` and `x-kehrnel-data-store` headers used before the upgrade.
The packaged compatibility examples can also be checked without a database:

```sh
"$HOME/kehrnel-0.3.1/bin/python" -m kehrnel.engine.domains.openehr.testing \
  --structured --output structured-report.json
```

The report states its coverage and known limits; it does not replace testing
the integration's own templates and requests through the API.

To roll back, stop the new process and restart the previous executable with
the same configuration; retain the old environment and registry throughout.

## Release validation

The distribution workflow builds the wheel and source archive, checks their
metadata, and installs the wheel with API dependencies. It exercises API
startup, health/OpenAPI version consistency, simplified ingestion, full RM
result reconstruction, sibling occurrence handling, patient-query contracts and
the STRUCTURED compatibility corpus against disposable MongoDB. These tests run outside the checkout
and assert imports come from the installed environment.

Version is declared in `pyproject.toml`; `kehrnel.__version__`, `/health` and
the API OpenAPI document read the installed package metadata. A release tag
must match that version. Publish a new version when code changes; never
replace an existing release's wheel. Runtime dependency ranges are resolved
at installation time; the wheel is versioned but is not an offline dependency
bundle or a fully locked environment.
