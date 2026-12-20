---
sidebar_position: 3
---

# Configuration

Configuration has three distinct levels: runtime deployment settings, a shared
strategy activation, and each data store's effective configuration. CLI/MCP request
selection does not edit any of them. Store configuration comes from the activation
or a pinned release; its database belongs to that store.

## Runtime deployment settings

| Setting | Current behavior |
| --- | --- |
| `KEHRNEL_API_HOST`, `KEHRNEL_API_PORT` | Direct API defaults: `0.0.0.0`, `8000`; launcher defaults: `127.0.0.1:8080` |
| `KEHRNEL_API_RELOAD` | Direct API default false; launcher uses `--reload` / `--no-reload` |
| `KEHRNEL_AUTH_ENABLED` | Direct API default true; launcher default false only when unset |
| `KEHRNEL_API_KEYS` | Comma-separated accepted API keys; required for authenticated deployments |
| `KEHRNEL_ADMIN_API_KEYS` | Keys permitted to perform administrative operations |
| `KEHRNEL_API_KEY_ENV_SCOPES` | JSON map of keys to permitted environment IDs (or `"*"`); no implicit multi-tenant default |
| `KEHRNEL_DEFAULT_ENV_ID`, `KEHRNEL_SINGLE_TENANT` | Explicit default-environment behavior for single-tenant deployments |
| `KEHRNEL_CORS_ORIGINS` | Exact permitted origins; direct API default is no cross-origin access. MCP requires exact allowed origins even if HTTP CORS uses `*` |
| `KEHRNEL_REGISTRY_BACKEND` | Direct API default `file`; launcher prefers `mongodb` when its URI is configured |
| `KEHRNEL_REGISTRY_PATH` | File registry path; direct API default `.kehrnel_registry.json` |
| `KEHRNEL_REGISTRY_MONGODB_URI`, `KEHRNEL_REGISTRY_DATABASE` | MongoDB registry connection and database; database default `kehrnel_registry` |
| `CORE_MONGODB_URL`, `CORE_DATABASE_NAME` | Core/job storage and HDL binding resolution; not a substitute for a selected strategy store database |
| `KEHRNEL_BINDINGS_RESOLVER` | Optional `module:function` resolver; built-in `env://NAME` references always work, and HDL resolver auto-detects its required settings |
| `ENV_SECRETS_KEY` | Required by the HDL encrypted binding resolver; base64-encoded 32-byte key, supplied server-side |
| `KEHRNEL_STRATEGY_PATHS` | Additional pack directories; built-in packs are discovered separately |
| `KEHRNEL_ENABLE_STRATEGY_LOAD` | Enables administrative dynamic loading; default true |
| `KEHRNEL_MCP_ALLOW_WRITES` | Default false; enables native MCP write tools, never HDL read-only writes |
| `KEHRNEL_RATE_LIMIT`, `KEHRNEL_RATE_LIMIT_MAX_CLIENTS` | HTTP rate-limit defaults: 60 requests/minute and 5000 tracked clients |
| `KEHRNEL_MAX_QUERY_RESULTS`, `KEHRNEL_MAX_QUERY_TIME_MS` | openEHR AQL repository limits: 1000 rows and 15000 ms by default; individual strategy compilers have additional budgets |
| `KEHRNEL_MAX_UPLOAD_BYTES`, `KEHRNEL_MAX_OPT_BYTES` | Upload defaults: 10 MiB and 5 MiB; MCP has its own smaller budgets |
| `KEHRNEL_ALLOW_LOCAL_FILE_INPUTS` | Default false; controls endpoints accepting server-local input paths |

These values are configuration names, not a request to disclose deployment secrets.
The runtime loads the selected `.env.local` with `./startKehrnel --env-file .env.local`;
use your deployment's secret manager in shared environments.

## Strategy schemas, defaults and indexes

Use the complete shipped JSON documents, not a copied subset of an old schema:

| Strategy | Configuration and operations |
| --- | --- |
| openEHR RPS Dual | [Configuration](/docs/strategies/openehr/rps-dual/configuration), [pack contract](/docs/strategies/openehr/rps-dual/reference) |
| openEHR Analytics | [Guide](/docs/strategies/openehr/analytics), [pack contract](/docs/strategies/openehr/analytics/reference) |
| SNOMED CT | [Configuration](/docs/strategies/snomedct/mongodb/configuration), [pack contract](/docs/strategies/snomedct/mongodb/reference) |
| FHIR Resource Store | [Configuration](/docs/strategies/fhir/resource-store/configuration), [pack contract](/docs/strategies/fhir/resource-store/reference) |

REST exposes the loaded manifest at `GET /strategies/{strategy_id}` and the storage
specification at `GET /strategies/{strategy_id}/spec`. MCP's
`kehrnel_strategy_contract` supplies shipped `schema`, `defaults`, `spec` and exact
operation schemas before activation. Shipped defaults are not the tenant's effective
configuration: inspect the authorized activation/release through the API for that.

Activation uses a server-resolved `bindings_ref`; never put connection credentials
in strategy JSON. The HDL resolver uses references such as
`hdl:env:ENVIRONMENT_KEY:mongo:DATABASE`; other deployments can configure their own
resolver. The built-in `env://NAME` scheme reads the named server variable (a
MongoDB URI or binding JSON); the variable must identify the intended database.
Use the reference issued by that resolver. Plaintext `bindings` require
explicit auth-disabled development and `allow_plaintext_bindings`.

## Request scope and store lifecycle

Send `x-kehrnel-env`, `x-kehrnel-strategy` (for example `openehr:analytics`), and
`x-kehrnel-data-store`. Missing store selection is accepted only for an activation
with one store. With several stores it returns `DATA_STORE_REQUIRED`.

Activation and additional-store setup must finish storage, dictionaries/bootstrap
and verification. Search indexes may still be building. Do not treat a registered
store as ready. Read [store setup and releases](/docs/runtime/context-and-stores)
and [API/CLI/MCP coverage](/docs/runtime/interfaces) before running operations.
