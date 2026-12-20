---
sidebar_position: 8
---

# MCP tools and workflows

Inspect approved business variables and bindings, preview mapping drafts, query facts and coverage, and build timelines or sequence views. This strategy serves derived clinical facts; use RPS Dual for operational AQL and compositions.

Use the [general MCP guide](/docs/mcp/overview) for connection, permissions,
documentation resources and shared budgets. This page describes `openehr.analytics`.

## Discover the selected strategy

Select an authorized environment in the connection, then pass the actual
activation `slot` and `dataStore` on every data operation. Example slot `openehr:analytics`
and store `store-1` are placeholders: use `kehrnel_list_activations` and
`kehrnel_describe_strategy` to discover your deployment. Setup must be verified.

`kehrnel_strategy_contract` exposes the shipped schemas, defaults, storage specs
and operation contracts before activation. Compare these with the loaded
manifest; a deployment may override the pack. The [pack reference](./reference.md)
contains the strategy contract.

## Read tools and example

This strategy currently uses `kehrnel_read_operation` with an explicit operation
name and payload. It does not have a separate named MCP tool for every operation.
The reviewed read-only operations in the current adapter are:

- `analytics_business_catalog`
- `analytics_coverage`
- `analytics_default_mapping`
- `analytics_index_status`
- `analytics_jobs`
- `analytics_preview`
- `analytics_preview_draft`
- `analytics_query`
- `analytics_reprocessing_plan`
- `analytics_review_draft`
- `analytics_rules`
- `analytics_sequence`
- `analytics_serving_catalog`
- `analytics_source_coverage`
- `analytics_source_inspection_plan`
- `analytics_timeline`
- `analytics_validate_configuration`
- `analytics_validate_draft`
- `analytics_workbench`
- `analytics_workbench_plan`

Example `tools/call` parameters:

```json
{
  "name": "kehrnel_read_operation",
  "arguments": {
    "slot": "openehr:analytics",
    "dataStore": "store-1",
    "operation": "analytics_business_catalog",
    "payload": {
      "as_of": "2026-12-20T00:00:00Z",
      "limit": 5
    }
  }
}
```

Request the full input schema with:

```json
{
  "name": "kehrnel_strategy_contract",
  "arguments": {
    "strategyId": "openehr.analytics",
    "section": "operation",
    "operation": "analytics_business_catalog"
  }
}
```

## Application workflow

1. Discover rules and serving variables before designing charts or measures.
2. Validate and preview draft mappings; a successful preview does not approve clinical semantics or publish data.
3. Use explicit time scopes, counting units and query budgets for workbench, clinical, timeline and sequence reads.
4. Inspect source coverage and job progress; ingestion, preparation and backfill need authorized write access.

## Writes and permissions

`analytics_prepare`, `analytics_ingest`, `analytics_backfill`, `analytics_process_documents`, `analytics_patient_snapshot` and `synthetic_generate_batch` are outside the reviewed read-only surface. Inspect their operation schemas and prerequisites before using an authorized API client or native write tool.

HDL connections remain read-only. Native write tools additionally require
`KEHRNEL_MCP_ALLOW_WRITES=true`; enabling them does not override API permissions,
strategy validation, store readiness or production-store protections.

The specialized `openehr_explain_workflow` helper belongs to RPS Dual; it is not a
write executor or a helper for this strategy. For this strategy, retrieve its
configuration/operation contracts and maintained guide through the documentation
tools before constructing API calls. Keep credentials in the application backend
and enforce the customer's end-user access policy.
