---
sidebar_position: 6
---

# openEHR REST integration

The 0.3.5 candidate corrects interval-event metadata under abstract `EVENT` OPT
constraints and validates the derived `DV_PROPORTION.is_integral` function without
requiring it in canonical JSON. Both behaviors have independent canonical and
simplified regression cases in the installed-wheel ingestion gate. Existing stored
reads retain the 0.3.4 behavior: admission validation runs on writes, not on GET.
Broader vendor-corpus differences remain tracked in `docs/testing/openehr-ingestion-acceptance.md` in the repository.

Kehrnel exposes openEHR resource URLs under `/openehr/v1`, alongside the existing
`/api/domains/openehr` and `/v1/api/domains/openehr` APIs. Applications can configure
one base URL and use the standard relative resource paths, including
`/ehr/{ehr_id}/composition/{uid_based_id}` and `/query/aql`.

## Configure the base URL and environment once

```dotenv
KEHRNEL_OPENEHR_BASE_PATH=/openehr/v1
KEHRNEL_OPENEHR_SYSTEM_ID=cdr.example.org
KEHRNEL_DEFAULT_ENV_ID=env-dev
```

The base path is a deployment setting, independent of the storage strategy. For
example, `/ehr/rest/openehr/v1` is valid. Existing domain URLs remain available.
Restart the service after changing the base path. Swagger describes the configured
routes. A reverse proxy that strips an additional external prefix can set
`KEHRNEL_ROOT_PATH` to that prefix; `Location` headers include it.

Requests need no environment query parameter when their API key is scoped to
exactly one environment. A single-tenant deployment, one without
`KEHRNEL_API_KEY_ENV_SCOPES` or with `KEHRNEL_SINGLE_TENANT=true`, may also set a
default environment with `KEHRNEL_DEFAULT_ENV_ID`. A multi-tenant deployment never
sends an unnamed request to a shared default environment. The `X-Kehrnel-Env`
header wins, then `X-Active-Env`, then `env_id`; all remain editable in Swagger's
**Try it out**. The legacy `env` query alias is also accepted. Selection always
passes the API-key environment authorization check. No shared mutable
"current environment" is set by a prior request.

When the openEHR activation has several data stores, send `X-Kehrnel-Data-Store`
with the store id, for example `store-2`. An activation with one data store uses it
without the header.

On shared deployments, use a distinct key scoped to each integration's environment.
The environment's active strategy binding determines the physical database and
collections; changing a URL prefix does not change that binding.

## Composition creation, timestamps and identifiers

```bash
curl "$BASE/ehr/$EHR_ID/composition" \
  -H "X-API-Key: $API_KEY" \
  -H 'Content-Type: application/json' \
  -H 'Accept: application/json' \
  -H 'Prefer: return=representation' \
  --data-binary @composition.json
```

`BASE` includes the configured openEHR prefix. Canonical JSON, FLAT and STRUCTURED
compositions use the same resource URLs. The simplified-format media types are
`application/openehr.wt.flat+json` and
`application/openehr.wt.structured+json`. Upload the corresponding OPT first.
For simplified input, supply its identifier in the standard `openehr-template-id`
header; the existing `templateId` query parameter also works. See [composition formats](/docs/api/endpoints/openehr-composition-directory).

Canonical clinical timestamps such as `2026-10-14T09:20:10.904016839Z` and
`2026-12-17T00:00:00+05:30` are preserved, including their supplied precision and
offset. At ingestion, complete timestamps with an offset become **BSON Date** values
in canonical storage and RPS projections, normalized to UTC milliseconds. Internal
metadata retains the submitted ISO string, including any finer precision, for
export. The API returns ISO 8601 strings and never exposes that storage metadata.
The server assigns a separate audit commit timestamp at millisecond precision.

Complete `DV_DATE` values use a UTC-midnight storage anchor and export as dates.
Partial dates, local datetimes without an offset, time-only values and durations
retain their original meaning: Kehrnel does not invent a day, timezone or calendar
anchor. Date-looking free text remains text. Timestamp comparisons operate at
MongoDB millisecond precision; exact composition round trips preserve the finer
submitted precision.

For newly projected compositions, AQL selection of `c/context/start_time/value`
returns the original timestamp text, including its offset and precision, when
the RPS temporal marker is present. `SELECT DISTINCT` retains the BSON date for
instant-based grouping. Older projections also fall back to the BSON date;
rebuild them from canonical compositions to restore the original text.

When an activation has multiple data stores, `x-kehrnel-data-store` selects both
the database and that store's effective configuration release. AQL and composition
ingestion use its path separator, collections and dictionaries. Pinning a release
does not rewrite existing RPS documents; project them with the pinned separator.

Version identifiers have three parts: `object_id::creating_system_id::version`.
For example, `uuid::cdr.example.org::1`. A value such as `default` belongs in the
middle component; the final `1` is the first version. Configure a stable system ID
for the deployment. Existing stored identifiers are not rewritten or treated as
equivalent when their system components differ.

On the standard surface, `Prefer: return=minimal` is the default. Creation returns
`201` and identity headers; `return=representation` returns the resource, and
`return=identifier` requests its identifier. Update a composition using its base
object ID and a quoted full version UID in `If-Match`. The legacy full-version
update URL is also accepted. Delete uses a full version UID; `If-Match` is optional
and must agree with that UID when supplied. A stale update returns `412`.

Composition writes automatically create contributions, as they did before the
standard facade. The separate `POST /ehr/{ehr_id}/contribution` accepts a canonical
batch of up to 100 COMPOSITION, EHR_STATUS and FOLDER versions and commits it
atomically. It records individual version audits and a contribution-level audit.

## Query response formats

`POST /query/aql` accepts JSON with `q`, `query_parameters`, `fetch` and `offset`.
`GET /query/aql` accepts equivalent query parameters. The standard response uses
`meta`, `q`, `columns` and row arrays in column order.

```json
{"q":"SELECT c/uid/value AS compositionId FROM EHR e CONTAINS COMPOSITION c WHERE c/uid/value MATCHES {'example::cdr.example.org::1'}"}
```

The compatibility extension `POST /query` accepts the same JSON and returns object
rows in `resultSet`, with `aql`, `executedAql` and `meta.href`. `GET /query?aql=...`
is also available. Missing selected values are represented as `null`. This envelope
is separate from the standard openEHR result-set representation.

`MATCHES` preserves individual UID strings and uses an indexed membership candidate
filter where applicable. IDs must match the values stored in the target environment;
IDs from another provider are not aliases. A selected archetype absent from the
environment's dictionary yields an empty path result rather than invalidating
the entire query. See the [AQL support matrix](/docs/strategies/openehr/rps-dual/aql-support).

## EHR REST coverage

The following relative paths cover the 33 EHR API operations in the published
[ITS-REST EHR specification](https://specifications.openehr.org/releases/ITS-REST/latest/ehr.html).
The integration suite executes every operation against a MongoDB replica set and
validates successful JSON responses against a pinned, unmodified copy of the
published schema. See the [JSON support and validation matrix](/docs/api/domains/openehr/ehr-json-support)
for operation details, behavioral checks and deployment requirements.

| Resource | Supported operations |
| --- | --- |
| EHR | Create with assigned or supplied ID; retrieve by ID or subject |
| EHR_STATUS | Read current, historical and versioned status; update; revision history |
| COMPOSITION | Create, read, update, delete; read at time; version metadata and history |
| DIRECTORY | Create, read, update and delete the root folder; read historical versions |
| CONTRIBUTION | Read audit records; commit a batch atomically |
| ITEM_TAG | List EHR tags; get or replace object/version tags; delete tags by key |

Stored-query execution also has GET and POST routes at
`/query/{qualified_query_name}` and `/query/{qualified_query_name}/{version}`.
Omit the version for the latest released `major.minor.patch`, or provide a major
or major/minor prefix. Existing unversioned stored-query names remain supported.

### JSON profile and validation

Canonical JSON is supported across all six EHR resource groups. Compositions also
support FLAT and STRUCTURED. XML is intentionally outside this profile: requests
using XML receive `415`, and XML-only response negotiation receives `406`.

Composition writes validate the canonical JSON structure and the registered OPT,
including required fields, types, occurrences, cardinality, fixed names and value
constraints. Unknown templates or invalid compositions return `422` before
clinical documents are committed. Validation applies to contribution commits too.
Malformed JSON and nonfinite numbers are rejected.

In FLAT and STRUCTURED forms, optional empty measurement placeholders are omitted.
An event with a supplied timestamp retains its time and the template's empty data
container when the OPT permits empty data. Required measurements still produce a
validation error; conversion never invents clinical values.

Party `|id` values in UUID form become `PARTY_REF` references with
`HIER_OBJECT_ID` and a default party type of `PARTY`, matching the UUID format
in the published REST JSON schema. Other IDs (including OIDs, internet IDs and
extended IDs) become `PARTY_IDENTIFIED.identifiers` entries: `|id` maps to
`DV_IDENTIFIER.id`, `|id_namespace` to `issuer` (default `local`), and `|id_scheme`
to `type`. Additional `_identifier` entries are retained. An explicit party
reference `|type` requires a UUID object ID; it is rejected for a business
ID rather than silently discarded. Simplified exports may use `|raw` to preserve
the complete canonical party representation.

The `openehr-item-tag` and `openehr-version-item-tag` headers set object and version
tags atomically with composition or EHR_STATUS writes. An empty header clears that
scope's tags. Resource reads return the corresponding headers. ITEM_TAG endpoints
remain available for separate tag management.

Contribution commits retain signatures and attestations and expose them through
VERSION reads. Signatures are retained as supplied; this does not assert that a
signature has been cryptographically verified. Imported-version replication is a
separate RM concern, outside the EHR REST `UPDATE_VERSION` request contract.

An EHR marked `is_modifiable=false` rejects clinical content writes. EHR_STATUS
can still be updated, including reopening the EHR, as required by the RM.
Optimistic concurrency prevents stale versions from overwriting newer versions.
Logical deletions retain revision history; retrieving a deleted current
composition or directory returns `204` on the standard REST surface.

## Validate an existing environment

Check the environment database, saved domain strategy link and active Kehrnel
binding together. They must refer to the intended clinical dataset. The Data Lab
configuration database is separate from the clinical target database.

The configured reversed-path separator must agree with stored RPS documents. If a
collection contains historical encodings, do not flip the global separator to fix
a handful of records: first inventory them and prepare a backed-up migration to
one encoding. Validate both known composition IDs and representative metadata
projections after any binding or encoding change.
