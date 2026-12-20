---
sidebar_position: 8
---

# MCP tools and workflows

Build resource browsing and Patient-compartment views from the active FHIR release and its real capabilities. Inspect resource/search catalogs rather than assuming that every resource, profile or REST interaction is implemented.

Use the [general MCP guide](/docs/mcp/overview) for connection, permissions,
documentation resources and shared budgets. This page describes `fhir.resource_store`.

## Discover the selected strategy

Select an authorized environment in the connection, then pass the actual
activation `slot` and `dataStore` on every data operation. Example slot `fhir:r4`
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

- `fhir_capabilities`
- `fhir_cohort_catalog`
- `fhir_cohort_plan`
- `fhir_everything`
- `fhir_index_manifest`
- `fhir_list_search_params`
- `fhir_migration_get`
- `fhir_migration_list`
- `fhir_native_query`
- `fhir_reference_integrity`
- `fhir_resource_catalog`
- `fhir_search`
- `fhir_semantic_preview`
- `fhir_stats`
- `fhir_support_matrix`
- `fhir_synthetic_source_list`
- `patient_record_get`
- `patient_record_stats`
- `view_get`
- `view_list`
- `view_query`

Example `tools/call` parameters:

```json
{
  "name": "kehrnel_read_operation",
  "arguments": {
    "slot": "fhir:r4",
    "dataStore": "store-1",
    "operation": "fhir_search",
    "payload": {
      "fhir_search": "Patient?_count=5"
    }
  }
}
```

Request the full input schema with:

```json
{
  "name": "kehrnel_strategy_contract",
  "arguments": {
    "strategyId": "fhir.resource_store",
    "section": "operation",
    "operation": "fhir_search"
  }
}
```

## Application workflow

1. Inspect capabilities, support matrix, resource catalog and available search parameters.
2. Run bounded FHIR searches; use patient-record and compartment reads when supported by the active strategy.
3. Inspect migration/reference-integrity evidence and index manifests before relying on imported data.
4. Use cohort plans and semantic previews as plans; they do not import, materialize or generate resources.

## Writes and permissions

Imports, migration changes, synthetic generation, index changes, denormalization, semantic materialization and view mutations require authorized write access. Use the operation contract and direct API for larger imports or long-running jobs.

HDL connections remain read-only. Native write tools additionally require
`KEHRNEL_MCP_ALLOW_WRITES=true`; enabling them does not override API permissions,
strategy validation, store readiness or production-store protections.

The specialized `openehr_explain_workflow` helper belongs to RPS Dual; it is not a
write executor or a helper for this strategy. For this strategy, retrieve its
configuration/operation contracts and maintained guide through the documentation
tools before constructing API calls. Keep credentials in the application backend
and enforce the customer's end-user access policy.
