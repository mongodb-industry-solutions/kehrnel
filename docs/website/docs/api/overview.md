---
sidebar_position: 1
---

# API Overview

Kehrnel's API is the execution surface shared by the CLI and MCP. Every data request
selects an environment, strategy slot and data store; authorization and setup
readiness are enforced by the same handlers.

- `/docs` and `/redoc`: live Swagger/ReDoc on this runtime.
- `/openapi.json`: the public OpenAPI contract.
- `/docs/core`, `/docs/domains/openehr`, `/docs/domains/fhir`: scoped interactive views.
- `kehrnel_api_catalog` via MCP: registered route templates, including runtime
  endpoints intentionally omitted from OpenAPI. Discovery is not execution permission.

[API layers](./layers) separates shared administration from domain and strategy
operations. The four strategy guides provide their complete configuration/operation
contracts; no maturity label is inferred from a route's presence.

## A scoped request

```bash
curl "$KEHRNEL_RUNTIME_URL/environments/tenant/run" \
  -H "X-API-Key: $KEHRNEL_API_KEY" -H 'Content-Type: application/json' \
  -H 'x-kehrnel-env: tenant' -H 'x-kehrnel-strategy: openehr:analytics' \
  -H 'x-kehrnel-data-store: store-1' \
  -d '{"operation":"analytics_business_catalog","domain":"openehr:analytics","payload":{}}'
```

Activation, store setup, releases and administration are documented under
[Core](./core). [Common conventions](./common/mappings) cover credentials, scope,
formats and errors. Read [API/CLI/MCP coverage](/docs/runtime/interfaces) for
uploads, limits and opt-in native MCP write access.
