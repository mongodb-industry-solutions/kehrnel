---
sidebar_position: 2
---

# API, CLI and MCP coverage

Kehrnel has one execution implementation. The CLI calls HTTP; MCP operation tools
also call those HTTP handlers, preserving authentication, environment isolation,
strategy schemas, setup readiness and destructive confirmations.

| Function | HTTP API | CLI | MCP |
| --- | --- | --- | --- |
| Read setup/configuration/strategy documentation | `/guide` | CLI help and MCP stdio bridge | documentation search/read tools, resources and `kehrnel_strategy_contract` |
| Discover packs/operations | `/strategies`, `/{id}`, `/environments/{env}/capabilities` | `strategy list`, `op capabilities`, `op schema` | metadata tools and `kehrnel_api_catalog` |
| Query, compile or call a declared operation | `/environments/{env}/run` | `run OP --slot SLOT --data-store STORE` | `kehrnel_read_operation` for reviewed reads; native `kehrnel_run_operation` otherwise |
| Activate and manage slots/stores/releases | environment activation/data-store/release routes | `core env activate --variant`, `api request` | native `kehrnel_api_request` |
| EHR/composition/template and FHIR/terminology endpoints | `/api/domains/...` and `/api/strategies/...` | domain commands or `api request` | native `kehrnel_api_request` |
| Raw/binary uploads and conditional HTTP requests | endpoint's content type, `If-Match`, etc. | `api request --body --content-type --header` | `bodyBase64`, `contentType`, restricted `requestHeaders` |
| Local MCP clients | `POST /mcp` | `mcp serve` newline-delimited stdio bridge | same tools and authorization |

Generic API access means a CLI alias need not be added for every endpoint. MCP
catalog discovery includes registered routes omitted from OpenAPI; catalog
membership does not grant permission to invoke them. There is no arbitrary URL
fetch or arbitrary header forwarding.

## Example: one analytics operation through all interfaces

Create `request.json` with the documented `analytics_business_catalog` payload,
for example `{}`. Use the exact slot and a verified store:

```bash
kehrnel run analytics_business_catalog --env tenant --slot openehr:analytics \
  --data-store store-1 --payload request.json
```

```bash
curl "$KEHRNEL_URL/environments/tenant/run" \
  -H "X-API-Key: $KEHRNEL_API_KEY" -H 'Content-Type: application/json' \
  -H 'x-kehrnel-env: tenant' -H 'x-kehrnel-strategy: openehr:analytics' \
  -H 'x-kehrnel-data-store: store-1' \
  -d '{"operation":"analytics_business_catalog","domain":"openehr:analytics","payload":{}}'
```

```json
{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"kehrnel_read_operation","arguments":{"slot":"openehr:analytics","dataStore":"store-1","operation":"analytics_business_catalog","payload":{}}}}
```

The API remains authoritative for large exports, long-running jobs and relative
asset paths. MCP has a 1 MiB request cap, 64 KiB result cap and 120-second request
budget; use bounded pages/job status rather than asking an agent for an entire
clinical database. Traversing relative asset paths is intentionally unavailable
through the MCP API bridge. Offline interface tests verify delegation/isolation;
they do not prove a customer's MongoDB or Atlas deployment is healthy.
