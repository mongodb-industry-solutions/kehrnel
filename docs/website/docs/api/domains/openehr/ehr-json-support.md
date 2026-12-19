---
sidebar_position: 7
---

# EHR API JSON support and validation

Kehrnel supports the 33 operations in the [openEHR EHR REST API](https://specifications.openehr.org/releases/ITS-REST/latest/ehr.html)
using canonical JSON. Compositions additionally support FLAT and STRUCTURED.
Applications configure a base URL and use the standard relative paths below.
See [REST integration](/docs/api/domains/openehr/rest-compatibility) for configuration,
media types, identifiers and examples.

The automated contract suite uses the official EHR OpenAPI validation document
retrieved on 18 December 2026. A local, unmodified snapshot makes validation
repeatable and avoids fetching external schema references during requests.
Every operation below is executed against a real MongoDB replica set; its successful
status and JSON response shape are checked against that snapshot.

| Method | Relative path | Specification operation |
| --- | --- | --- |
| `POST` | `/ehr` | ehr_create |
| `GET` | `/ehr` | ehr_get_by_subject |
| `PUT` | `/ehr/{ehr_id}` | ehr_create_with_id |
| `GET` | `/ehr/{ehr_id}` | ehr_get_by_id |
| `GET` | `/ehr/{ehr_id}/ehr_status/{version_uid}` | ehr_status_get_by_version_id |
| `GET` | `/ehr/{ehr_id}/ehr_status` | ehr_status_get_at_time |
| `PUT` | `/ehr/{ehr_id}/ehr_status` | ehr_status_update |
| `GET` | `/ehr/{ehr_id}/versioned_ehr_status` | versioned_ehr_status_get |
| `GET` | `/ehr/{ehr_id}/versioned_ehr_status/revision_history` | versioned_ehr_status_revision_history |
| `GET` | `/ehr/{ehr_id}/versioned_ehr_status/version` | versioned_ehr_status_version_get_at_time |
| `GET` | `/ehr/{ehr_id}/versioned_ehr_status/version/{version_uid}` | versioned_ehr_status_version_get_by_id |
| `POST` | `/ehr/{ehr_id}/composition` | composition_create |
| `GET` | `/ehr/{ehr_id}/composition/{uid_based_id}` | composition_get |
| `PUT` | `/ehr/{ehr_id}/composition/{uid_based_id}` | composition_update |
| `DELETE` | `/ehr/{ehr_id}/composition/{uid_based_id}` | composition_delete |
| `GET` | `/ehr/{ehr_id}/versioned_composition/{versioned_object_uid}` | versioned_composition_get |
| `GET` | `/ehr/{ehr_id}/versioned_composition/{versioned_object_uid}/revision_history` | versioned_composition_revision_history |
| `GET` | `/ehr/{ehr_id}/versioned_composition/{versioned_object_uid}/version` | versioned_composition_version_get_at_time |
| `GET` | `/ehr/{ehr_id}/versioned_composition/{versioned_object_uid}/version/{version_uid}` | versioned_composition_version_get_by_id |
| `POST` | `/ehr/{ehr_id}/directory` | directory_create |
| `PUT` | `/ehr/{ehr_id}/directory` | directory_update |
| `DELETE` | `/ehr/{ehr_id}/directory` | directory_delete |
| `GET` | `/ehr/{ehr_id}/directory` | directory_get_at_time |
| `GET` | `/ehr/{ehr_id}/directory/{version_uid}` | directory_get_by_version_id |
| `POST` | `/ehr/{ehr_id}/contribution` | contribution_create |
| `GET` | `/ehr/{ehr_id}/contribution/{contribution_uid}` | contribution_get |
| `GET` | `/ehr/{ehr_id}/tags` | ehr_tags_get |
| `GET` | `/ehr/{ehr_id}/composition/{uid_based_id}/tags` | composition_tags_get |
| `PUT` | `/ehr/{ehr_id}/composition/{uid_based_id}/tags` | composition_tags_update |
| `DELETE` | `/ehr/{ehr_id}/composition/{uid_based_id}/tags/{key}` | composition_tags_delete |
| `GET` | `/ehr/{ehr_id}/ehr_status/{uid_based_id}/tags` | ehr_status_tags_get |
| `PUT` | `/ehr/{ehr_id}/ehr_status/{uid_based_id}/tags` | ehr_status_tags_update |
| `DELETE` | `/ehr/{ehr_id}/ehr_status/{uid_based_id}/tags/{key}` | ehr_status_tags_delete |

## Behavioral coverage

| Area | Verified behavior |
| --- | --- |
| Compositions | Canonical JSON, STRUCTURED and FLAT; template header; required RM fields; registered OPT; template value constraints; identity assignment |
| Canonical RM types | Omitted discriminators on unambiguous objects such as HISTORY; concrete POINT_EVENT and INTERVAL_EVENT instances under abstract EVENT constraints |
| Timestamps | BSON dates at ingest; UTC milliseconds internally; original clinical offset and precision on export; no private storage fields on the wire |
| Writes | Atomic composition, projection, contribution and inline-tag changes; stale and concurrent updates rejected |
| Versions | Current, historical, revision and tombstone reads; numeric version ordering even when commit timestamps tie |
| EHR state | Inactive EHRs reject content writes; status-only changes can reopen the EHR |
| EHR identity | Unique EHR identifiers and subject ID/namespace pairs, including concurrent creation |
| Directories | Creation, updates, subfolders, historical reads and deletion history |
| Contributions | Atomic multi-resource commits, individual audits, signature and attestation round trips |
| Tags | Object/version scopes; replacement and removal; inline request and response headers |
| HTTP | Configurable prefix, Location and ETag, Prefer, media negotiation, editable environment selection in Swagger |
| AQL integration | UID MATCHES with version identifiers under the default ObjectId policy; timestamp projections follow the configured shortcut storage policy |
| Migration | Bounded shadow-copy conversion; source retained; BSON verification and faithful JSON export before cutover |

These checks provide executable compatibility evidence. They do not amount to a
formal openEHR certification or an exhaustive proof of every RM invariant and
possible OPT. Keep application-specific templates and queries in acceptance tests.
The published `ORIGINAL_VERSION` schema requires `data` even for deletion versions;
Kehrnel follows the RM deletion semantics and omits data on a tombstone.

XML is not supported. FLAT and STRUCTURED apply to compositions; the other resource
groups use canonical JSON. The service retains opaque signature values without
claiming cryptographic verification. Imported-version replication is not an
`UPDATE_VERSION` operation in this EHR REST profile.

A local comparison with EHRbase 2.40.0 checks synthetic composition creation,
retrieval, updates, stale-version rejection and AQL metadata results. Composition
responses preserve submitted clinical content. AQL scalar timestamps use UTC
millisecond instants, while canonical composition reads restore the original offset
and finer precision. Response comparisons account for this temporal representation
and provider-assigned identifiers. The integration regression runs the normal
Kehrnel API assembly with a disposable RPS activation.

## Upgrade and existing data

Transactions require a replica set or sharded MongoDB deployment. Writes enforce
unique EHR IDs and subject ID/namespace pairs. Audit existing collections for
duplicates before enabling the new writer; conflicting existing identities must
be resolved explicitly, without discarding clinical records.

New ingestion converts complete temporal RM values to BSON Date. Existing records
remain readable in their old representation. For a storage backfill, use the same
bounded shadow-copy mechanism as [path migration](/docs/strategies/openehr/rps-dual/path-migration),
with `kehrnel.engine.domains.openehr.temporal.to_bson` as the transform for canonical,
EHR and contribution collections. It preserves identifiers and non-temporal fields.
For RPS documents, use the configured key and value mappings when inspecting types;
do not apply canonical field assumptions to abbreviated nodes.

Select each environment and its source/target collections explicitly. Preserve a
backup, pause writers for final verification, compare exported JSON and test reads
before changing the binding. Deployment does not automatically rewrite existing
collections or activate a prepared shadow.

## Repeat the checks

Set `OPENEHR_REST_TEST_MONGO_URI` to a **disposable local** replica set and run:

```bash
pytest tests/integration/test_openehr_rest_integration.py \
  tests/integration/test_openehr_ehr_operation_contracts.py \
  tests/integration/test_openehr_json_conformance_integration.py \
  tests/integration/test_openehr_reference_roundtrip.py \
  tests/integration/test_rps_path_migration_integration.py \
  tests/unit/test_openehr_json_conformance.py \
  tests/unit/test_openehr_opt_constraints.py
```

The openEHR release workflow runs these checks alongside format, AQL and strategy
regressions. Fixtures use generic synthetic data and unique temporary databases.
