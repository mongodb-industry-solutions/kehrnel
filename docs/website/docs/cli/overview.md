---
sidebar_position: 1
---

# CLI Overview

`{kehrnel}` exposes a unified command model through:

- `kehrnel`

Local runtime note:

- if you start Kehrnel with `./startKehrnel`, use `http://localhost:8080`
- if you start it with `kehrnel-api` or `uvicorn kehrnel.api.app:app`, use your configured API port (default `8000`)

## Command Layers

- `kehrnel auth`  
Authenticate once and persist API key/runtime URL.
- `kehrnel context`  
Set active environment, domain, strategy, data mode, and default source/sink references.
- `kehrnel resource`  
Manage reusable source/sink profiles (file, mongo, and future stores).
- `kehrnel op`  
Discover operation catalog and schemas (`list`, `schema`, `capabilities`).
- `kehrnel run`  
Universal operation executor for runtime and strategy operations.
- `kehrnel core`  
Runtime-kernel operations (health/API server entrypoint, plus environment-scoped runtime operations under `kehrnel core env`).
- `kehrnel common`  
Compatibility pass-through workflows (`transform`, `ingest`, `validate`, `generate`, `map`, `identify`, `bundles`, `validate-pack`) executed under selected context.
- `kehrnel domain`  
Domain-scoped operations (`domain list`, `domain openehr ...`).
- `kehrnel strategy`  
Strategy discovery, selection, and generated Atlas Search index workflows.

## Typical Workflow

```bash
export RUNTIME_URL="${RUNTIME_URL:-http://localhost:8080}"

kehrnel setup --runtime-url "$RUNTIME_URL" --env dev --domain openehr --strategy openehr.rps_dual

kehrnel core env create --env dev --name "Development"
kehrnel core env show --env dev

kehrnel resource add src --type mongo --uri "$MONGODB_URI" --db hc_openEHRCDR --collection samples
kehrnel resource add dst --type mongo --uri "$MONGODB_URI" --db hdl_user_test --collection compositions_rps
kehrnel resource use --source src --sink dst

kehrnel op capabilities --env dev
kehrnel run ensure_dictionaries --env dev --domain openehr
kehrnel strategy build-search-index --env dev --domain openehr --strategy openehr.rps_dual --out .kehrnel/search-index.json

# Compile and execute AQL from a file
kehrnel core env compile-query --env dev --domain openehr --aql query.aql --debug
kehrnel core env query --env dev --domain openehr --aql query.aql

# Or execute a short AQL statement directly
kehrnel core env query \
  --env dev \
  --domain openehr \
  --aql-text "SELECT e/ehr_id/value AS ehr_id FROM EHR e LIMIT 5"
```

`kehrnel op capabilities --env dev` lists both the standard runtime
capabilities and strategy-specific operations. Each row includes a copy-ready
CLI command, so the capability inventory is also an execution guide.

## Getting Help

```bash
kehrnel --help
kehrnel run --help
kehrnel op --help
kehrnel resource --help
kehrnel auth --help
kehrnel common --help
```

## Environment Variables

Most commands respect the following environment variables when applicable:

| Variable | Description |
|----------|-------------|
| `CORE_MONGODB_URL` | MongoDB connection string |
| `CORE_DATABASE_NAME` | Default database name |
| `KEHRNEL_API_KEY` | Runtime API key (fallback when not stored in CLI state) |
| `KEHRNEL_RUNTIME_URL` | Runtime base URL (fallback when not stored in CLI state) |
| `KEHRNEL_API_HOST` | API server bind host |
| `KEHRNEL_API_PORT` | API server bind port |

See [Configuration](/docs/getting-started/configuration) for the complete list.

## Canonical Inventory

For exhaustive command and endpoint inventory generated from `pyproject.toml` and OpenAPI, see:

- [Canonical CLI + API Inventory (generated)](https://github.com/mongodb-industry-solutions/kehrnel/blob/main/docs/cli-api-reference.md)

## Exact request scope and generic API access

`kehrnel run OP --env ENV --slot DOMAIN:VARIANT --data-store STORE --payload request.json`
names a concrete activation and database. `core env activate --variant NAME`
creates a named slot; it does not replace the other slots in that domain.

`kehrnel api request METHOD /path --env ENV --slot SLOT --data-store STORE` covers
registered HTTP endpoints without a dedicated convenience command. Use
`--payload` for JSON, `--body`/`--content-type` for raw uploads, `--query KEY=VALUE`
and `--header if-match=VERSION` for conditional requests.

`kehrnel mcp serve --env ENV --read-only` bridges local stdio clients to the same
HTTP MCP endpoint. See [interface coverage](/docs/runtime/interfaces) and
[MCP permissions](/docs/mcp/overview).
