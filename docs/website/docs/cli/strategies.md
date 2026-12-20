---
sidebar_position: 6
---

# Strategy CLI Layer

`strategy list` discovers loaded manifests, `strategy use` selects local defaults,
and `strategy current` displays them. None of these activates a database.
`strategy build-search-index` generates a definition from active mappings; generating
a JSON definition is not proof that the corresponding Search index is ready.

```bash
kehrnel strategy list --domain openehr
kehrnel op list --strategy openehr.analytics
kehrnel op schema analytics_query --strategy openehr.analytics
kehrnel op capabilities --env tenant
```

Use the exact strategy ID: `openehr.rps_dual`, `openehr.analytics`,
`snomedct.mongodb`, or `fhir.resource_store`. Activate using `core env activate
--domain DOMAIN --variant NAME --strategy ID --config FILE --bindings-ref REF`.
Use `run --slot DOMAIN:NAME --data-store STORE` for operations afterwards.

The API's loaded manifest is authoritative for that runtime. The maintained guide
also includes a complete generated contract for each of the four strategies;
MCP exposes these via `kehrnel_strategy_contract`, including operation input/output
schemas before activation. See [strategy guides](/docs/strategies/overview).
