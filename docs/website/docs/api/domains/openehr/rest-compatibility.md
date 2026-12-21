---
sidebar_position: 6
---

# openEHR REST integration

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
`application/openehr.wt.structured+json`. Supply `templateId` for simplified input
and upload the corresponding OPT first. See [composition formats](/docs/api/endpoints/openehr-composition-directory).

Canonical clinical timestamps such as `2026-10-14T09:20:10.904016839Z` and
`2026-12-17T00:00:00+05:30` are preserved, including their supplied precision and
offset. The server assigns a separate audit commit timestamp. MongoDB date values
used for query comparisons have millisecond precision; these are not a replacement
for the original clinical timestamp in the canonical composition.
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
An automated inventory check compares every method and relative path. Route
coverage is distinct from support for every optional representation or RM constraint.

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

### Current limits

- JSON is the supported canonical transport. XML is not implemented. Simplified
  FLAT/STRUCTURED representations apply to compositions.
- ITEM_TAG resource endpoints are supported; inline item-tag request/response
  headers are not yet implemented. Use the tag endpoints explicitly.
- Contribution signatures, attestations and imported-version replication are not
  implemented. Unsupported commit fields are rejected, rather than discarded.
- Input checks do not constitute complete Reference Model or OPT constraint
  validation. Endpoint coverage is not a claim of formal openEHR certification.
- Full clinical timestamp strings survive canonical round trips; date arithmetic
  and ordering use MongoDB's millisecond date precision.

## Validate an existing environment

Check the environment database, saved domain strategy link and active Kehrnel
binding together. They must refer to the intended clinical dataset. The Data Lab
configuration database is separate from the clinical target database.

The configured reversed-path separator must agree with stored RPS documents. If a
collection contains historical encodings, do not flip the global separator to fix
a handful of records: first inventory them and prepare a backed-up migration to
one encoding. Validate both known composition IDs and representative metadata
projections after any binding or encoding change.
