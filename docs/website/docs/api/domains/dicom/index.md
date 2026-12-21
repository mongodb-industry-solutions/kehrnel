---
sidebar_position: 5
---

# Domain API: DICOMweb

`/api/domains/dicom/dicomweb` serves a read-only DICOMweb profile (DICOM PS3.18) from the active DICOM strategy of an environment. The environment comes from the `x-active-env` header or the `env_id` query parameter. The routes are also mounted under `/v1`.

## Services

| Service | Method and path | Media type |
| --- | --- | --- |
| QIDO-RS | `GET /studies`, `/series`, `/instances` | `application/dicom+json` |
| QIDO-RS | `GET /studies/{study}/series`, `/studies/{study}/instances`, `/studies/{study}/series/{series}/instances` | `application/dicom+json` |
| WADO-RS metadata | `GET /studies/{study}/metadata`, `.../series/{series}/metadata`, `.../instances/{instance}/metadata` | `application/dicom+json` |
| WADO-RS objects | `GET /studies/{study}`, `.../series/{series}`, `.../instances/{instance}` | `multipart/related; type="application/dicom"` |
| WADO-RS frames | `GET .../instances/{instance}/frames/{frames}` | `multipart/related; type="application/octet-stream"` |
| Description | `GET /capabilities`, `GET /openapi.json` | `application/json` |
| STOW-RS | `POST /studies`, `POST /studies/{study}` | Returns 405; ingest through the strategy API |

## Query attributes

Attributes can be given by keyword or tag.

| Keyword | Tag | Matching |
| --- | --- | --- |
| PatientID | 00100020 | Exact, within the authorized centers |
| StudyDate | 00080020 | `YYYYMMDD` or range `YYYYMMDD-YYYYMMDD`; either end may be open |
| Modality | 00080060 | Exact |
| ModalitiesInStudy | 00080061 | Study level; matches when any series has it |
| StudyInstanceUID, SeriesInstanceUID, SOPInstanceUID, SOPClassUID | 0020000D, 0020000E, 00080018, 00080016 | Exact, or a backslash-separated list of up to 100 UIDs (`2.25.1\2.25.2`) |
| StudyDescription, SeriesDescription | 00081030, 0008103E | Case-insensitive; `*` and `?` wildcards |
| InstanceNumber | 00200013 | Exact integer |

Controls: `limit` (default 25, maximum 100), `offset` (maximum 10000), `includefield` (keywords, tags or `all`). `includefield=all` returns the retained header at instance level and every attribute the catalog holds at study and series level. Fuzzy matching and PatientName are not supported; unknown attributes return 400.

## Limits and behaviour

- Metadata and object requests cover at most 100 instances and 16 MiB; larger requests return 413.
- Objects and frames require the strategy to retain the original object (`binaryRef`). Metadata-only stores return 404 with a message saying so.
- Frames: uncompressed, byte-aligned monochrome or RGB pixel data.

## Example

```bash
curl -H 'x-active-env: imaging-dev' -H 'accept: application/dicom+json' \
  'http://localhost:8000/api/domains/dicom/dicomweb/studies?StudyDate=20260301-20260331&ModalitiesInStudy=MR&includefield=StudyDescription'
```

The same from the CLI:

```bash
kehrnel dicom search studies --env imaging-dev -q StudyDate=20260301-20260331 -q ModalitiesInStudy=MR
kehrnel dicom metadata 2.25.1 --series 2.25.1.1 --env imaging-dev
```
