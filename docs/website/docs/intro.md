---
sidebar_position: 1
sidebar_label: Introduction
slug: /
---

# Kehrnel: one runtime, multiple strategies

Kehrnel executes versioned healthcare data strategies on MongoDB through the
**HTTP API, CLI and MCP**. Healthcare Data Lab provides the workspace UI; all
three interfaces ultimately use the same runtime and database bindings.

This guide documents four maintained strategy families:

- [openEHR RPS Dual](/docs/strategies/openehr/rps-dual/introduction): canonical compositions, search projections and AQL.
- [openEHR Analytics](/docs/strategies/openehr/analytics): versioned clinical facts, activity, lineage and analytical serving.
- [SNOMED CT](/docs/strategies/snomedct/mongodb): licensed terminology releases, lookup, ECL, search and grounding.
- [FHIR Resource Store](/docs/strategies/fhir/resource-store): native resources, FHIR search, implementation guides, migration and synthetic cohorts.

## Workspace and execution context

A deployment can serve multiple tenants. API keys are restricted to environment
IDs by `KEHRNEL_API_KEY_ENV_SCOPES`; a workspace environment can contain several
active slots in the same domain, such as `openehr:clinical` and `openehr:analytics`.
Each slot owns a strategy configuration and one or more **data stores**, each
with its own database, purpose and optional configuration-release pin.

Every data request selects an environment, slot and store. The headers are
`x-kehrnel-env`, `x-kehrnel-strategy` and `x-kehrnel-data-store`. This request context
is private to the caller; it does not change another user's selection. Activation
changes and configuration-release management are shared administrative actions.

## Activation is more than a registration

Activating a MongoDB-backed strategy creates its initial store and runs storage,
dictionary/bootstrap and verification stages. Additional stores use the same
setup workflow. A store is usable only after required collections and indexes
are verified. Search indexes may build asynchronously: retry verification after
they become queryable. Pending, failed or stale setup blocks data operations.

- [Start here](/docs/getting-started/quickstart)
- [Environment, slots, stores and releases](/docs/runtime/context-and-stores)
- [API, CLI and MCP coverage](/docs/runtime/interfaces)
- [MCP tools and permissions](/docs/mcp/overview)

The RPS Dual demo remains a strategy-specific walkthrough. It is not the entry
point or a claim that Kehrnel supports only one strategy.
