---
sidebar_position: 1
slug: /strategies/fhir/analytics-views
---

# FHIR Analytics Views Strategy

The **FHIR Analytics Views** strategy (`fhir.analytics_views`) stores native **FHIR R4, R5 and R6** resources in MongoDB and flattens them into **analytics view collections** defined by SQL-on-FHIR style ViewDefinitions. Cohort counts, value distributions and dashboards run as MongoDB aggregations over flat rows instead of deep queries over nested FHIR documents.

FHIR resources remain the source of truth with the full [FHIR Resource Store](../resource-store/index.md) contract (validation, FHIR Search, imports, migrations, terminology, profile packs, synthetic generation).

## Bundled views

| View | Resource | Rows |
|---|---|---|
| `patient_demographics` | Patient | id, gender, birth_date, family, given, city, state, deceased |
| `observation_values` | Observation | id, patient, encounter, status, category, code, code_system, display, value, unit, value_code, effective |
| `observation_components` | Observation (with components) | one row per component: panel code, component code/display, value, unit |
| `condition_problems` | Condition | id, patient, code, code_system, display, clinical/verification status, onset |
| `encounters` | Encounter | id, patient, status, class, type, start, end, service_provider |
| `medication_requests` | MedicationRequest | id, patient, status, intent, medication_code, medication_reference, medication_display, authored_on |

Bundled views use `a | b` alternatives so they work on R4 and R5/R6 element names (for example `class.coding.code.first() | class.code`, `actualPeriod.start | period.start`).

## ViewDefinition subset

```json
{
  "name": "female_patients",
  "resource": "Patient",
  "where": [{ "path": "gender = 'female'" }],
  "select": [
    { "column": [{ "name": "id", "path": "id" }, { "name": "birth_date", "path": "birthDate", "type": "date" }] },
    { "forEachOrNull": "telecom", "column": [{ "name": "telecom", "path": "value" }] }
  ]
}
```

Supported FHIRPath: dotted navigation over arrays, `a | b` (first non-empty), `first()`, `last()`, `count()`, `exists()`, `join('sep')`, `getReferenceKey([Type])`, `where(field = 'value')`, and `path = 'literal'` / `path != 'literal'` in `where`. `select` supports `column`, `forEach` and `forEachOrNull`. Column `type` casts to `decimal`, `integer`, `boolean`, `string`, `code`, `date` or `dateTime`. Names are lowercase identifiers; other FHIRPath functions are refused.

## Operations

| Operation | Purpose |
|---|---|
| `view_list` | Views (bundled and custom) with columns, row counts and refresh time. |
| `view_get` | One view definition. |
| `view_upsert` | Create or replace a custom view and materialize it. |
| `view_delete` | Delete a view and its rows. Deleting a bundled view hides it; deleting a custom view that replaced a bundled one restores the bundled view. |
| `view_materialize` | Rebuild all views or a list of views. |
| `view_query` | `filters` (`eq`, `ne`, `gt`, `ge`, `lt`, `le`, `in`), `group_by`, `aggregates` (`count`, `sum`, `avg`, `min`, `max`), `sort`, `limit` (max 10000). |

Views are refreshed automatically after imports, migration chunks, synthetic generation and persisted CSV / HL7 v2 / C-CDA mappings (only views over the written resource types). Capabilities report `strategy: { id: "fhir.analytics_views", storage_model: "analytics-views", ... }`.

## Configuration

| Setting | Default | Description |
|---|---|---|
| `analytics.view_collection_prefix` | `view_` | Prefix of the view row collections. |
| `analytics.auto_materialize` | `true` | Refresh views after writes. |
| `analytics.bundled_views` | `true` | Offer the bundled views. |

All Resource Store settings apply as well.

## In the Data Lab

The **Analytics Views** screen (FHIR workspace) lists the views, builds queries (filters, group-by, aggregates), shows results, rebuilds views, and creates or deletes custom views with confirmation.

## Verification

Verified on R4, R5 and R6: one row per source resource (one per component), row values matching their sources, every write path refreshing views, configuration, the full query API checked against hand-computed aggregates, custom-view features, the scenario suite and full search coverage.
