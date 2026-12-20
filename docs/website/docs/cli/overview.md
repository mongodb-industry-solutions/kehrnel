---
sidebar_position: 1
---

# CLI Overview

`kehrnel` is the unified CLI. It calls the corresponding HTTP runtime for scoped
operations. Local compatibility commands are listed separately below.

| Command | Purpose |
| --- | --- |
| `auth`, `context` | Local credentials and default runtime/environment metadata |
| `strategy`, `op` | Discover packs, capabilities and input/output schemas |
| `run` | Standard runtime or declared strategy operation with exact slot/store |
| `api request` | HTTP endpoint without a dedicated CLI alias; JSON/raw bodies and conditional headers |
| `mcp serve` | Newline-delimited stdio bridge to the same `/mcp` server |
| `core env` | Environment lifecycle and named strategy activation |
| `resource` | Local reusable source/sink profiles |
| `common`, `domain openehr` | Local compatibility helpers; do not select an HTTP data store |
| `fhir`, `terminology` | Convenience commands for those HTTP APIs |

```bash
export KEHRNEL_RUNTIME_URL=http://localhost:8080
# Supply KEHRNEL_API_KEY from your credential source, or use auth login.
kehrnel strategy list
kehrnel op schema analytics_query --strategy openehr.analytics
kehrnel run analytics_business_catalog --env tenant --slot openehr:analytics --data-store store-1
```

`run --payload request.json` validates the active strategy's operation payload.
`api request --payload` sends JSON; `--body` sends raw bytes with `--content-type`.
Use `--query KEY=VALUE` and conditional `--header if-match=VERSION` when required.
Neither command bypasses API permissions or data-store readiness.

```bash
kehrnel api request GET /environments/tenant/activations/openehr:analytics/data-stores --env tenant --slot openehr:analytics
kehrnel mcp serve --env tenant --slot openehr:analytics --data-store store-1 --read-only
kehrnel run --help
kehrnel api request --help
kehrnel mcp serve --help
```

The launcher uses port 8080; direct API startup defaults to 8000. Explicit
`--runtime-url` overrides CLI defaults. `KEHRNEL_RUNTIME_URL` and `KEHRNEL_API_KEY`
are supported; a shell variable named `RUNTIME_URL` needs `--runtime-url "$RUNTIME_URL"`.
See [auth/context](./auth-context), [core](./core), [common](./common),
[domain](./domains), [strategy](./strategies) and [MCP](/docs/mcp/overview).
