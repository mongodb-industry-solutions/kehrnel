# CLI and API reference

The maintained [interface coverage guide](website/docs/runtime/interfaces.md)
explains the common environment/slot/data-store context and exact examples.

- Runtime discovery: `GET /environments/{env}/capabilities` and `/ops`.
- Pack contracts: `GET /strategies/{strategy_id}` and `/strategies/{strategy_id}/spec`.
- HTTP schemas: `/openapi.json`, `/openapi/core.json`, `/openapi/domains/{domain}.json`
  and `/openapi/strategies/{domain}/{strategy}.json`.
- Registered hidden/admin routes: MCP `kehrnel_api_catalog`. OpenAPI alone is not
  a complete inventory because some compatibility/runtime handlers omit schemas.
- CLI: `kehrnel run`, `kehrnel api request`, `kehrnel mcp serve`, and domain commands.
- Scope headers: `x-kehrnel-env`, `x-kehrnel-strategy`, `x-kehrnel-data-store`.
  The older `x-active-env` alias remains accepted.

The removed static endpoint table drifted from the registered API. Discover the
actual running version instead of assuming one historical list is exhaustive.
