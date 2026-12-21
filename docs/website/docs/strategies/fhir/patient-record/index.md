---
sidebar_position: 1
slug: /strategies/fhir/patient-record
---

# FHIR Patient Record Strategy

The **FHIR Patient Record** strategy (`fhir.patient_record`) stores native **FHIR R4, R5 and R6** resources in MongoDB with a **patient-centric read model**: every patient has a record document holding that patient's complete FHIR graph, grouped by resource type. `Patient/$everything`, patient timelines and patient-facing apps are served by one indexed lookup instead of one query per resource type.

It is built on the same contract as the [FHIR Resource Store](../resource-store/index.md): validation, search projections, FHIR Search (fhir-mql), imports, migrations, terminology, profile packs, synthetic generation, cohort blueprints and recipes behave identically. The patient record documents are added on top.

## Storage model

| Collection | Content |
|---|---|
| One collection per resource type (`Patient`, `Observation`, …) | Canonical resources with search and compartment projections; the system of record and the source of FHIR Search. |
| `patient_records` (configurable) | One document per patient and bucket: `_id` `"<patientId>:<bucket>"`, `patient_id`, `bucket`, `resources` (`{ResourceType: [resources]}`), `counts`, `resource_total`, `updated_at`. Index `(patient_id, bucket)`. |

A resource belongs to the record of every patient in its **Patient compartment**. A `Patient` resource belongs only to its own record (a linked patient is not owned by the other record). Resources in no patient compartment (`Organization`, `Practitioner`, `Location`, `Medication`, …) stay in their shared collections.

When a patient's graph grows beyond **`patient_record.bucket_size`** resources (default 1000) it is split into several bucket documents; reads merge the buckets back.

## Keeping records current

Records are rebuilt automatically after every write:

| Write | Rebuild scope |
|---|---|
| `fhir_import_resources` (Resource, Bundle, NDJSON, resources) | Only the patients the payload references (all patients when it uses `urn:uuid` references) |
| `fhir_migration_import_chunk` | Patients in the chunk |
| `synthetic_generate_batch` (recipes, counts, cohorts, Data Lab and own-data clones) | All patients |
| `fhir_map_tabular` with `persist: true` (CSV, HL7 v2, C-CDA) | All patients |

Set `patient_record.auto_rebuild` to `false` to defer rebuilding and run `patient_record_rebuild` explicitly.

## Operations

All Resource Store operations are available. Patient record operations:

| Operation | Purpose |
|---|---|
| `fhir_everything` | `Patient/$everything`: the patient's record plus the shared resources it references (searchset Bundle, patient first). Unknown patient → 404. |
| `patient_record_get` | The record of one patient, all buckets merged. |
| `patient_record_rebuild` | Rebuild all records, or `patient_ids`. Idempotent. |
| `patient_record_stats` | Patients, buckets, resources, largest bucket, average resources per patient. |

Capabilities report `strategy: { id: "fhir.patient_record", storage_model: "patient-record", features: [...] }` so clients can adapt.

## Configuration

Patient record settings (in addition to every Resource Store setting):

| Setting | Default | Description |
|---|---|---|
| `patient_record.collection` | `patient_records` | Collection holding the record documents. |
| `patient_record.bucket_size` | `1000` (10–50000) | Maximum resources per record document. |
| `patient_record.auto_rebuild` | `true` | Rebuild affected records after imports, migration chunks and generation. |

## When to use it

- Patient apps, care-team views, Patient Journey and `$everything` workloads.
- Mixed workloads that also need full FHIR Search across patients (served by the resource-type collections).

Writes cost more than in the Resource Store because affected records are rebuilt; generation jobs rebuild all records. For write-heavy bulk loads, disable `auto_rebuild` and rebuild once at the end.

## Verification

The strategy was verified on R4, R5 and R6 with: record = patient compartment for every type and patient, no resource in two records, `$everything` = record + shared only, every write path keeping records in sync, bucket splitting, all configuration settings, the scenario suite and full search coverage (every resource type, search parameter and compartment).
