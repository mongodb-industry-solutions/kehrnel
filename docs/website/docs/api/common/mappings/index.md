---
sidebar_position: 4
---

# Common Layer API

Authenticated requests send `X-API-Key`. Administrator actions additionally require
an administrator key. API-key validation and environment authorization are separate:
a valid key still needs access to the selected environment.

| Header | Meaning |
| --- | --- |
| `x-kehrnel-env` | Authorized environment ID |
| `x-kehrnel-strategy` | Exact active slot, e.g. `openehr:clinical` |
| `x-kehrnel-data-store` | Store belonging to that slot |

Legacy environment aliases such as `x-active-env` remain accepted. Never select the
first store when several exist. Shared activation/configuration changes are explicit
administrative requests; choosing scope does not mutate those settings.

JSON is the default body. Domain routes can require XML, NDJSON or a specific
FHIR content type; preserve raw bodies and conditional headers such as `If-Match`
where their contract requires them. Poll asynchronous job status rather than treating
HTTP acceptance as job completion.

| Status | Typical meaning |
| --- | --- |
| 400 / 422 | Invalid scope, request or schema |
| 401 / 403 | Missing credentials or insufficient permission |
| 404 | Missing route, slot, store or resource |
| 409 | Conflict or operation blocked by runtime state |
| 413 | Input exceeds the endpoint budget |
| 429 | Rate limit |
| 503 | Runtime unavailable |

Inspect the returned error code/message; do not turn an error into empty data.
Pending or stale store setup blocks data operations. A health response does not
replace setup verification. See [configuration](/docs/getting-started/configuration)
and [store lifecycle](/docs/runtime/context-and-stores).
