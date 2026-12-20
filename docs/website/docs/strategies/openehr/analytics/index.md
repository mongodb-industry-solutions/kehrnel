---
sidebar_position: 1
---

# openEHR Analytics

`openehr.analytics` publishes versioned clinical facts, composition activity and
lineage from canonical or configured RPS source documents. It complements RPS
Dual; it is not a replacement AQL compiler. Keep the analytics **database separate**
from operational compositions. Both strategies can coexist in one environment
using different activation slots.

See [MCP tools and application workflows](./mcp.md) for agent access to this strategy.

## Data and semantics

The pack defines `patients`, `facts`, `activity`, `source_refs`, `rules`,
`projection_state`, `activity_rollups`, `jobs`, `streams`, `issues` and `model_binding`.
Rules bind exact template versions and selected clinical blocks to typed business
variables. Repeated parent identities, qualifiers, units and source provenance
remain explicit. Activity counts compositions, not encounters, visits or facts.
Patient metadata snapshots require explicit timestamps; demographics are not
inferred from compositions.

Canonical openEHR and RPS profiles use the same converter. The IBM legacy adapter
requires its documented ordering/dictionary assumptions. Unknown source identity,
ambiguous repetition or incompatible rules fail instead of guessing a mapping.

## Configure, review, activate

1. Choose the source namespace and exact source profile. Keep source credentials
   server-side and use a read-only operational source binding.
2. Inspect template metadata and propose mappings with `analytics_default_mapping`.
   Validate/preview drafts and the complete immutable rule set. This does not
   approve clinical semantics or publish data.
3. Activate in an analytics slot with its own database. Complete storage,
   bootstrap and verification; inspect `analytics_index_status`.
4. Ingest reviewed documents explicitly with `analytics_ingest`, or run bounded
   processing/backfill jobs. A reprocessing plan does not execute itself.
5. Inspect coverage/issues/job progress, then serve registered business variables.

Source indexes are owned by the source operator. Kehrnel checks/hints required
source indexes and does not create them or rewrite operational compositions.
Destination indexes come from the strategy's plan. Search and optional sharding
must be verified for the actual deployment; unfinished indexes block readiness.

## Query and serve

- `analytics_business_catalog` and `analytics_serving_catalog`: variables, bindings,
  collection routing and native/Search coverage.
- `analytics_workbench_plan` / `analytics_workbench`: bounded row plans and reads.
- `analytics_query`: clinical/population/rollup measures with explicit counting units.
- `analytics_sequence`: bounded two-to-five-step clinical sequences with qualified
  subject/encounter identities and time windows.
- `analytics_timeline`: indexed patient activity/facts with bounded results.
- `analytics_patient_snapshot`: an explicit write, never a read-only MCP tool.

The compiler applies candidate-count/time budgets and requires usable indexes;
a result limit is not a substitute for bounding input work. Search mappings use
approved typed variables, not arbitrary full-document dynamic indexing.

## Interface contract

[Pack contract](./reference.md) lists all 30 declared operations and configuration
fields. [API/CLI/MCP examples](/docs/runtime/interfaces) show the same scope across
interfaces. `analytics_prepare`, ingest, synthetic generation and backfill are
writes. Read-only agent connections can inspect, preview and query but cannot
activate, apply indexes, ingest or delete a store.

## Detailed source guides

- [Rule language](https://github.com/mongodb-industry-solutions/kehrnel/blob/main/docs/openehr-analytics-rule-reference.md)
- [Serving and query budgets](https://github.com/mongodb-industry-solutions/kehrnel/blob/main/docs/openehr-analytics-serving.md)
- [Indexing](https://github.com/mongodb-industry-solutions/kehrnel/blob/main/docs/openehr-analytics-indexing.md)
- [Integration and workers](https://github.com/mongodb-industry-solutions/kehrnel/blob/main/docs/openehr-analytics-integration.md)
- [Source compatibility](https://github.com/mongodb-industry-solutions/kehrnel/blob/main/docs/openehr-analytics-source-compatibility.md)
