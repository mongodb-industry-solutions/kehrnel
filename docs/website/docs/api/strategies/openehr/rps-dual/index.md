---
sidebar_position: 6
---

# Strategy Layer API

The strategy layer exposes strategy-scoped runtime behavior.

## Strategy Prefixes

Primary examples:

- `/api/strategies/openehr/rps_dual/...`
- `/environments/{env_id}/...` activation and synthetic job endpoints

Typical usage:

- activate strategy in environment
- configure strategy
- run strategy operations
- submit/query/cancel synthetic jobs

This layer is where \{kehrnel\}'s multi-strategy design is operationalized.

## Detailed Endpoint Groups

- [Strategy Config & Ingest](/docs/api/endpoints/strategy-config-and-ingest)
- [Strategy Synthetic & Jobs](/docs/api/endpoints/strategy-synthetic-and-jobs)

## Related

- [API Layers](/docs/api/layers)
- [Core Layer API](/docs/api/core)

## All four strategy contracts

Use `POST /environments/{env}/run` with `{operation, domain: slot, payload}` and
explicit environment/slot/store headers. Read each operation's schema before
calling it. RPS Dual, Analytics, SNOMED CT and FHIR Resource Store use the same
dispatch contract; specialized routes remain available through `api request`.

MCP's `kehrnel_strategy_contract` supplies every declared input/output schema and
configuration setting without requiring activation. `kehrnel_describe_strategy`
then describes the actual active slot. Neither metadata call grants write access.
