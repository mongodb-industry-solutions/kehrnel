---
sidebar_position: 3
---

# DICOM Domain

The DICOM domain covers imaging metadata: studies, series and SOP instances described in DICOM JSON (PS3.18 Annex F). Pixel data is not stored by \{kehrnel\}; strategies keep metadata and, optionally, references to the original objects.

## What the domain owns

Anything defined by the DICOM standard lives in `src/kehrnel/engine/domains/dicom/`, independent of how a strategy stores it:

| Module | Content |
| --- | --- |
| `json_model.py` | DICOM JSON readers: elements, values, sequences, path reads with `*` wildcards, typed values by VR |
| `sop_classes.py` | SOP class UID → family (CT, MR, PT, MG, US, SR, PR, …) |
| `data_elements.json` | Data element dictionary used by strategies: keyword, tag, VR, unit, applicable families |
| `synthetic.py` | Per-modality synthetic headers (CT, MR, PT, MG, US, CR, DX, OT, SR) with correct SOP classes |

## Interfaces

- [DICOMweb domain API](/docs/api/domains/dicom/): QIDO-RS search and WADO-RS retrieval at `/api/domains/dicom/dicomweb`
- [Tiered Store strategy](/docs/strategies/dicom/tiered-store/): `dicom.tiered_store`, the MongoDB persistence model
- [Strategy API](/docs/api/strategies/dicom/tiered-store): ingest, query, rules, metadata and synthetic data
- CLI: `kehrnel dicom capabilities | search | metadata` (DICOMweb) and `kehrnel dicom ingest | synthetic | rules | summaries` (strategy API)
