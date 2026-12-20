---
sidebar_position: 1
---

# Maintained strategies

These four strategies are the documentation scope. Manifest maturity describes
the pack contract; successful deployment also requires real database permissions,
licensed inputs where applicable, completed setup and workload validation.

| Strategy | What it provides | Guide |
| --- | --- | --- |
| `openehr.rps_dual` | Full compositions, search projections, AQL and synthetic data | [RPS Dual](/docs/strategies/openehr/rps-dual/introduction) |
| `openehr.analytics` | Versioned facts, composition activity, lineage, rules and clinical analytics | [Analytics](/docs/strategies/openehr/analytics) |
| `snomedct.mongodb` | Licensed terminology release, concept hierarchy, ECL, lexical search and grounding | [SNOMED CT](/docs/strategies/snomedct/mongodb) |
| `fhir.resource_store` | Native FHIR resource documents, search projections, implementation guides and cohorts | [FHIR](/docs/strategies/fhir/resource-store) |

Each guide includes a generated **Pack contract** page listing every declared
operation and configuration field from its current manifest/schema/defaults.
`GET /strategies/{strategy_id}` provides the same live contract; the environment's
`GET /environments/{env}/capabilities` reports its active configuration.

Use named slots to activate two strategies in one domain; use separate stores
for test and production data. Adding a store never means changing another user's
selection. See [context and stores](/docs/runtime/context-and-stores).

`openehr.rps_dual_ibm` is a compatibility profile of RPS Dual for existing legacy
encodings. Review its exact manifest, source mappings and migration constraints
before using it; it is not an interchangeable identity or a new analytical model.
