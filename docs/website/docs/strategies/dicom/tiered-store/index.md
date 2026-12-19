---
sidebar_position: 1
---

# DICOM Tiered Store Strategy

`dicom.tiered_store` (version 0.5.0) stores DICOM metadata in MongoDB in three tiers: a study catalog for viewer lists, a flat series catalog, and one document per SOP instance. Optional research projections promote selected typed attributes per modality. Detailed headers stay in MongoDB (`inline`) or in immutable, digest-verified BSON bundles in an artifact store (`bundle`).

## Activation

```json
{
  "domain": "dicom",
  "strategy_id": "dicom.tiered_store",
  "version": "0.5.0",
  "config": {
    "database": "imaging_lab",
    "tenant_id": "demo",
    "allowed_centers": ["DEMO_A", "DEMO_B"],
    "headers": {"mode": "inline"}
  },
  "bindings": {"db": {"provider": "mongodb", "uri": "...", "database": "imaging_lab"}}
}
```

`config.database` is required. Every read and write is scoped to `tenant_id` and `allowed_centers`.

## Collections

| Collection (default name) | `_id` | Holds |
| --- | --- | --- |
| `dicom_studies` | StudyInstanceUID | Source study fields and embedded series descriptors; `_kehrnel` adds patient key, ISO day, normalized description, modalities and per-series facets |
| `dicom_series` | SeriesInstanceUID | Source series object; series center kept apart from the study center |
| `dicom_instances` | SOPInstanceUID | Ownership, SOP class, typed InstanceNumber, source revision, header or bundle locator |
| `dicom_research` | generated | Typed promoted attributes for eligible instances (`attrs` with tag and value) |

## Projections by modality

Rule profiles decide, per SOP class family, which header values are extracted and where they go (study summary, series summary or research collection):

| Profile | Applies to |
| --- | --- |
| `imaging-core` | All image families |
| `ct`, `mr`, `mg`, `us`, `pt`, `nm`, `sm`, `sr` | That modality |
| `seg` | Segmentation objects |
| `rt` | RTPLAN, RTSTRUCT, RTDOSE, RTIMAGE |

Typical flow: `POST /rules/preview` on sample headers, `POST /rules/compile` to see the MongoDB query a filter becomes, `POST /rules/indexes` to create the derived indexes, and `POST /rules/backfill-plan` to plan a bounded rebuild of existing series.

## Ingest

- `POST /ingest`: bounded batches of studies, series and instances (500 documents by default). Instance-only batches never rewrite studies or series.
- `POST /ingest/receive` then `POST /ingest/process`: durable reception batch, then publication of an immutable generation with the active rules.
- `POST /ingest/series-summary/refresh`: index-backed instance counts per series.
- A study re-import is authoritative: series it no longer lists are removed with their instances and research rows (`removedSeries`). A UID cannot move to another parent; that fails with 409 `DICOM_UID_SCOPE_CONFLICT`. Remove the series from the old study first, then import it under the new one.

## Query

- `POST /query`: patient/date, modality/period, description (exact or one-day prefix) and series/instance listings, with continuation cursors.
- `GET /query/catalog`: the fields, limits and examples available for this activation.
- `GET /query/headers/{sop_uid}` and `POST /query/headers`: original headers, from MongoDB or a verified bundle.
- DICOMweb: [QIDO-RS and WADO-RS](/docs/api/domains/dicom/) read the same collections.

## Synthetic data

`POST /synthetic` with `{"instances": 3, "modalities": ["CT", "MR", "PT"]}` returns linked studies, series and instances. Each modality gets its own SOP class and attributes (PET radiopharmaceutical data, mammography laterality and view, and so on). Nothing is written until you send the result to `/ingest`.

## Further reading

- Pack README: `src/kehrnel/engine/strategies/dicom/tiered_store/README.md`
- Design decisions and index plan: `docs/dicom-tiered-store-strategy.md`
