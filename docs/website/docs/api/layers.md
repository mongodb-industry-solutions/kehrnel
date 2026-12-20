---
sidebar_position: 2
---

# API Layers

| Layer | Responsibility | Entry points |
| --- | --- | --- |
| Core | Strategy discovery, environments, slots, stores, releases and dispatch | `/strategies`, `/environments/{env}/...` |
| Common | Authentication, request scope, response conventions and budgets | [Common conventions](/docs/api/common/mappings) |
| Domain | openEHR records/templates/AQL, FHIR resources/search, SNOMED terminology | `/api/domains/openehr`, `/api/domains/fhir`, `/api/domains/snomedct` |
| Strategy | Exact manifest operations and specialized handlers | `/environments/{env}/run`, strategy-specific API prefixes |

openEHR Analytics is a separate strategy in the openEHR domain. Its facts, rules,
queries and jobs use its declared operations; it is not an additional REST EHR
implementation. Keep its destination database separate from operational compositions.

All layers share environment authorization and per-request slot/store selection.
Use [Core](/docs/api/core), [domain guides](/docs/api/domains/openehr),
[strategy execution](/docs/api/strategies/openehr/rps-dual), and the
[four strategy contracts](/docs/strategies/overview).
