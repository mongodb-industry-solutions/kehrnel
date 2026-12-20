---
sidebar_position: 2
---

# Strategy status

| Strategy | Current manifest maturity | Interpretation |
| --- | --- | --- |
| `openehr.rps_dual` | published | Operational openEHR pack; verify configured query/index engines and supported AQL subset. |
| `openehr.analytics` | published | Rules, bounded processing and serving are implemented; clinical rules, source permissions and index plans must be reviewed. |
| `fhir.resource_store` | published | Resource store with R4/R5/R6 package selection; actual support depends on release, implementation guides and resource/search capabilities. |
| `snomedct.mongodb` | preview | Implemented terminology workflows with explicit limits: licensed input required, ECL subset, and full-release deployment/soak validation remains operator work. |

The generated pack references record exact versions. `published` is not a claim
that a customer's bindings, data, indexes or workload have been production-tested.
Existing stores without a current setup receipt remain blocked until verified.

MCP discovery and reviewed reads are available by default. Native write-capable
MCP tools require explicit enablement; HDL-issued agent connections remain
read-only. HTTP API and CLI operations preserve their existing permissions.

This guide does not certify or expand documentation for other strategy packs.
