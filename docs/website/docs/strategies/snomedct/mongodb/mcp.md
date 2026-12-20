---
sidebar_position: 8
---

# MCP tools and workflows

Build terminology lookup, hierarchy navigation, value-set selection and clinical mention grounding against the selected SNOMED CT release. Use a properly licensed, loaded release and verified indexes; the agent does not obtain terminology content or rights merely by connecting.

Use the [general MCP guide](/docs/mcp/overview) for connection, permissions,
documentation resources and shared budgets. This page describes `snomedct.mongodb`.

## Discover the selected strategy

Select an authorized environment in the connection, then pass the actual
activation `slot` and `dataStore` on every data operation. Example slot `snomedct:terminology`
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

- `snomed_capabilities`
- `snomed_compile_ecl`
- `snomed_concept_ancestors`
- `snomed_concept_children`
- `snomed_concept_descendants`
- `snomed_concept_history`
- `snomed_ecl`
- `snomed_expand_value_set`
- `snomed_ground_note`
- `snomed_hybrid_search`
- `snomed_list_value_sets`
- `snomed_lookup`
- `snomed_parse_ecl`
- `snomed_query_grounded_corpus`
- `snomed_readiness`
- `snomed_relationship_search`
- `snomed_search`
- `snomed_semantic_facets`
- `snomed_subsumes`
- `snomed_suggest`
- `snomed_validate_code`
- `snomed_validate_value_set`

Example `tools/call` parameters:

```json
{
  "name": "kehrnel_read_operation",
  "arguments": {
    "slot": "snomedct:terminology",
    "dataStore": "store-1",
    "operation": "snomed_lookup",
    "payload": {
      "concept_id": "73211009"
    }
  }
}
```

Request the full input schema with:

```json
{
  "name": "kehrnel_strategy_contract",
  "arguments": {
    "strategyId": "snomedct.mongodb",
    "section": "operation",
    "operation": "snomed_lookup"
  }
}
```

## Application workflow

1. Inspect readiness and capabilities before offering search controls.
2. Retrieve concepts by identifier, inspect relationships/hierarchy, and validate codes or value sets.
3. Parse or compile ECL before executing bounded terminology queries.
4. Keep the selected release and grounding evidence visible; a suggested concept is not a clinical approval.

## Writes and permissions

Release ingestion, sidecar rebuilding, index creation, value-set writes and saved grounding reviews require authorized write access. Read `kehrnel_strategy_contract` for the exact operation schema; the presence of a manifest operation does not make it callable through `kehrnel_read_operation`.

HDL connections remain read-only. Native write tools additionally require
`KEHRNEL_MCP_ALLOW_WRITES=true`; enabling them does not override API permissions,
strategy validation, store readiness or production-store protections.

The specialized `openehr_explain_workflow` helper belongs to RPS Dual; it is not a
write executor or a helper for this strategy. For this strategy, retrieve its
configuration/operation contracts and maintained guide through the documentation
tools before constructing API calls. Keep credentials in the application backend
and enforce the customer's end-user access policy.
