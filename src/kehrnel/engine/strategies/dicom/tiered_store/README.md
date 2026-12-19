# dicom.tiered_store

MongoDB persistence for DICOM metadata: a study catalog, a flat series catalog,
one document per SOP instance, optional per-modality research projections, and
the reads behind the DICOMweb domain API. Pixel data is not stored; original
objects can be referenced through `binaryRef` in the artifact store.

Version 0.5.0. Domain `dicom`. Storage adapter `mongodb`; artifact adapter
`filesystem`, `s3` or `azure-blob` for header bundles.

## Where the code lives

| Concern | Location |
| --- | --- |
| DICOM standard: PS3.18 JSON reading, SOP class families, data elements, synthetic headers | `engine/domains/dicom/` |
| DICOMweb (QIDO-RS, WADO-RS) HTTP API | `api/domains/dicom/` (`/api/domains/dicom/dicomweb`) |
| This pack: collections, envelopes, rule profiles, indexes, query compiler | `engine/strategies/dicom/tiered_store/` |
| Strategy HTTP API (ingest, query, rules, metadata, synthetic) | `api/strategies/dicom/tiered_store/` (`/api/strategies/dicom/tiered_store`) |
| CLI | `kehrnel dicom capabilities/search/metadata` (DICOMweb); `kehrnel dicom ingest/synthetic/rules/summaries` (strategy API); `kehrnel run <op> --domain dicom --payload file.json` (any operation) |

Anything defined by the DICOM standard belongs to the domain. This pack holds
only the MongoDB design.

## Configuration

`config.database` is required, as for every MongoDB-backed pack. The other
keys default from `defaults.json` and are validated by `schema.json`.

| Key | Default | Meaning |
| --- | --- | --- |
| `database` | — | Database that holds this activation's collections |
| `tenant_id`, `allowed_centers` | `demo`, `[DEMO_A, DEMO_B]` | Scope applied to every read and write |
| `collections` | `dicom_studies`, `dicom_series`, `dicom_instances`, `dicom_research` | Collection names |
| `headers.mode` | `inline` | `inline` keeps headers in MongoDB; `bundle` writes immutable BSON bundles to the artifact store and keeps a verified `headerRef` |
| `ingest.max_documents`, `ingest.max_bytes` | 500, 12 MiB | Batch bounds |
| `query.default_limit`, `query.max_limit` | 100, 500 | Viewer query paging |
| `projections` | disabled | Promoted tags and modalities for the research sidecar |

`config.database` is the activation's first data store (`store-1`). Its
configuration database (the factory, `<database>_factory` by default) keeps
the configuration releases. A release of this pack carries the portable
configuration, the plan (collections, indexes, Search definition) and, from
`compile_release`, the projection version, the packaged rule profiles and the
metadata field selection. A data store pinned to a release runs that
configuration. See `docs/strategy-factory-and-targets.md`.

## Data model

- **Studies**: `_id` is the StudyInstanceUID. Source fields are kept (`dm`, `pi`, `dt`, `de`, `se[]`); the `_kehrnel` envelope adds tenant, center, patient key, ISO `day`, normalized description, modalities and `seriesFacets`.
- **Series**: `_id` is the SeriesInstanceUID, the source object in `source`, routing in `_kehrnel`. The series center is kept separately from the study center.
- **Instances**: `_id` is the SOPInstanceUID; the envelope carries study/series ownership, SOP class, typed InstanceNumber, source revision, and either the inline header or a bundle locator.
- **Research**: one document per eligible instance with typed `attrs` (tag + value) for the promoted tags; predicates use `$elemMatch`.

A UID cannot move to another parent: re-importing a series under a different study fails with `DICOM_UID_SCOPE_CONFLICT` (409). Re-import the old study without the series first (this removes it with its instances and research rows), then import it under the new study.

[`docs/dicom-tiered-store-strategy.md`](../../../../../../docs/dicom-tiered-store-strategy.md) explains the design decisions and index plan.

## Projections by modality

`rule-profiles.json` holds eleven profiles: `imaging-core` (all images), `ct`,
`mr`, `mg`, `us`, `pt`, `nm`, `sm`, `sr`, `seg` and `rt`. A profile selects
typed header paths for its SOP class family and decides where each value goes:
the study summary, a series summary or the research collection. Preview with
`dicom_rule_preview`, compile queries with `dicom_rule_compile_query`, create
the derived indexes with `dicom_rule_apply_indexes`, and plan a historical
rebuild with `dicom_rule_plan_backfill`.

## Operations

| Group | Operations |
| --- | --- |
| Ingest | `dicom_ingest`, `dicom_rule_receive`, `dicom_rule_process`, `dicom_rebuild_projections`, `dicom_refresh_series_summary` |
| Query | `dicom_query`, `dicom_query_catalog`, `dicom_get_header`, `dicom_get_headers`, `dicom_rule_query` |
| Rules | `dicom_rule_catalog`, `dicom_rule_demo`, `dicom_rule_preview`, `dicom_rule_compile_query`, `dicom_rule_apply_indexes`, `dicom_rule_plan_backfill` |
| Metadata | `dicom_metadata_catalog`, `_preview`, `_source`, `_publish`, `_search_plan`, `_apply_search`, `_query`, `_rebuild_series`, `_rules` |
| Synthetic and samples | `dicom_generate_synthetic`, `dicom_sample_catalog`, `dicom_sample_import`, `dicom_sample_status`, `dicom_sample_query` |
| DICOMweb backing reads | `dicomweb_search`, `dicomweb_metadata`, `dicomweb_binaries` |
| Discovery | `dicom_capabilities` |

## Synthetic data

`dicom_generate_synthetic` (`POST /api/strategies/dicom/tiered_store/synthetic`)
produces deterministic linked studies, series and instances for CT, MR, PT, MG,
US, CR, DX, OT and SR. Headers come from the domain generator, so each modality
carries its own SOP class and modality-specific attributes (for example PET
radiopharmaceutical data or mammography laterality and view). No patient data
and no pixels are generated.

## DICOMweb

The domain API serves the read-only profile: QIDO-RS search at study, series
and instance level, WADO-RS metadata, and WADO-RS objects and frames when the
original object is retained. STOW-RS returns 405; use the strategy ingest
route. See `docs/website/docs/api/domains/dicom/index.md`.

## Tests

```
pytest tests/unit/test_dicom_*.py tests/contract/test_dicom_*.py tests/contract/test_dicomweb_domain_api.py
KEHRNEL_DICOM_TEST_MONGODB_URI=mongodb://127.0.0.1:27017 pytest tests/integration/test_dicom_*.py
```

The integration tests refuse any host other than localhost and drop the
database they create.
