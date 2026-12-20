---
sidebar_position: 1
---

# Installation

Kehrnel requires **Python 3.11 or newer**, Git and a MongoDB deployment reachable
from the runtime. Node.js/npm are needed to build the documentation site. Atlas
Search/vector features require a deployment supporting those features; a local
MongoDB server does not provide Atlas Search.

## Install this checkout

Use the repository's locked dependencies. The FHIR libraries are vendored source
packages, so an unrelated `pip install kehrnel` is not an installation of this checkout.

```bash
git clone https://github.com/mongodb-industry-solutions/kehrnel.git
cd kehrnel
uv sync --all-extras
source .venv/bin/activate
kehrnel --help
```

The `uv` installer is documented at https://docs.astral.sh/uv/getting-started/installation/.
For pip, install the two vendored FHIR packages first, then Kehrnel:

```bash
python3 -m venv .venv
source .venv/bin/activate
python -m pip install -e src/kehrnel/engine/domains/fhir/libs/fhir-data-generation \
  -e src/kehrnel/engine/domains/fhir/libs/fhir-search-to-mql
python -m pip install -e '.[all]'
```

## Start the corresponding runtime

```bash
./startKehrnel --env-file .env.local --build-docs
```

Create the file from your operator-provided settings; it is not a strategy config
and must not be committed. The launcher binds to `127.0.0.1:8080` by default,
prepares dependencies, builds `/guide` and enables reload. Keep it in one terminal
and activate `.venv` in a second terminal for CLI commands. `--no-reload` disables
reload; `--skip-sync` and `--skip-docs` reuse existing dependencies/builds.

**Launcher defaults differ from the direct API:** `startKehrnel` sets authentication
and ingestion-runtime initialization to false only when unset. Explicit values in
`--env-file` override those defaults. Use authenticated settings for a shared
runtime. The direct `kehrnel-api` entrypoint defaults to authentication enabled
and port 8000; it does not build the guide. See [configuration](./configuration).

The launcher prefers a MongoDB activation registry when a registry URI is present;
otherwise it falls back to the file registry. `--local` explicitly redirects
connections to local MongoDB and may start `mongod`; it is not a production flag.

```bash
export KEHRNEL_RUNTIME_URL=http://localhost:8080
kehrnel core health
```

Open `/guide/` for this manual, `/docs` for Swagger and `/redoc` for ReDoc on the
same runtime. Health means the process is responding; it does not certify an
activation's database, bindings or indexes. Continue with [quick start](./quickstart)
and verify setup before ingesting or querying.
