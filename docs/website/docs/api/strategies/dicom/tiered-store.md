---
sidebar_position: 1
---

# Strategy API: DICOM Tiered Store

`/api/strategies/dicom/tiered_store` exposes the `dicom.tiered_store` operations over HTTP. Every route needs `x-active-env` naming an environment whose DICOM activation is `dicom.tiered_store`. A missing environment returns 400; any other activation returns 409. Payloads are validated against the operation's `input_schema` in the manifest, and the same schemas are the request bodies in the OpenAPI description at `/openapi/strategies/dicom/tiered_store.json`.

| Area | Route | Operation |
| --- | --- | --- |
| Discovery | `GET /capabilities` | `dicom_capabilities` |
| Ingest | `POST /ingest` | `dicom_ingest` |
| | `POST /ingest/receive` | `dicom_rule_receive` |
| | `POST /ingest/process` | `dicom_rule_process` |
| | `POST /ingest/projections/rebuild` | `dicom_rebuild_projections` |
| | `POST /ingest/series-summary/refresh` | `dicom_refresh_series_summary` |
| Query | `POST /query` | `dicom_query` |
| | `GET /query/catalog` | `dicom_query_catalog` |
| | `GET /query/headers/{sop_uid}` | `dicom_get_header` |
| | `POST /query/headers` | `dicom_get_headers` |
| Rules | `GET /rules/catalog` | `dicom_rule_catalog` |
| | `POST /rules/preview` | `dicom_rule_preview` |
| | `POST /rules/compile` | `dicom_rule_compile_query` |
| | `POST /rules/query` | `dicom_rule_query` |
| | `POST /rules/indexes` | `dicom_rule_apply_indexes` |
| | `POST /rules/backfill-plan` | `dicom_rule_plan_backfill` |
| Metadata | `GET /metadata/catalog`, `GET /metadata/rules` | `dicom_metadata_catalog`, `dicom_metadata_rules` |
| | `POST /metadata/preview`, `/source`, `/publish`, `/search-plan`, `/apply-search`, `/query`, `/rebuild-series` | `dicom_metadata_preview`, `_source`, `_publish`, `_search_plan`, `_apply_search`, `_query`, `_rebuild_series` |
| Synthetic | `POST /synthetic` | `dicom_generate_synthetic` |
| | `GET /synthetic/samples`, `POST /synthetic/samples/import` | `dicom_sample_catalog`, `dicom_sample_import` |

Ingest synthetic data, then read it through DICOMweb:

```bash
H='x-active-env: imaging-dev'
curl -s -H "$H" -H 'content-type: application/json' \
  -d '{"instances": 3, "modalities": ["CT", "MG"]}' \
  http://localhost:8000/api/strategies/dicom/tiered_store/synthetic > batch.json
# send batch.json's studies, then its instances, to /ingest
curl -H "$H" -H 'accept: application/dicom+json' \
  http://localhost:8000/api/domains/dicom/dicomweb/studies
```

The CLI wraps the same routes:

```bash
kehrnel dicom synthetic --modality CT --modality MG --out batch.json --env imaging-dev
kehrnel dicom ingest batch.json --env imaging-dev
kehrnel dicom rules preview profile.json --env imaging-dev
kehrnel dicom summaries query request.json --env imaging-dev
```
