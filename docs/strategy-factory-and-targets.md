# Strategy factory, configuration releases and targets

Status: **proposal for review**. Nothing below is implemented yet. It applies to every MongoDB-backed strategy: `openehr.rps_dual`, `openehr.rps_dual_ibm`, `openehr.analytics`, `fhir.*`, `dicom.tiered_store`, `snomedct`, `cdisc.sdr`.

## Problem

Today one activation has one database (`config.database`), and that database holds two different things:

- **configuration**: dictionaries, mappings, rules, view definitions, Search definitions, publications;
- **data**: records, projections, sidecars, inventories, inboxes and runs.

Healthcare Data Lab also keeps part of the configuration in its own environment core database. A "sandbox" is only a UI view over the same activation. So:

- a sandbox cannot be reset without touching configuration;
- two sandboxes cannot run different rule versions;
- nothing records which configuration produced a given dataset;
- the dictionaries HDL edits are not the ones Kehrnel reads.

openEHR already solved most of this for Tieto. `POST /strategies/{id}/deployment-config/compile` produces an immutable `kehrnel.deployment-configuration/v1` package: config, dictionaries and Search definition inline, digests, no credentials. An external writer applies that package to its own target database and keeps the previous package until the new one is validated ([deployment-configuration.md](deployment-configuration.md)). This proposal generalizes that model to every strategy and to Healthcare Data Lab sandboxes.

## Model

```
strategy activation  (same shape for every strategy)
│
├── factory              database: <config.database>
│     authoring state: rules, mappings, dictionaries (authority), view definitions,
│     index/Search plans, validation reports
│     └── configuration releases   immutable, content-addressed, versioned
│
└── targets[]            sandbox-a · sandbox-b · production · …
      each: own database, pinned configuration release, own Search indexes
      holds: data + derived projections + a read-only copy of the pinned release
```

1. **Factory database.** One per activation. It is the only place where configuration is authored, and it is the authority for dictionaries. It holds no clinical or imaging records.
2. **Configuration release.** An immutable document in the factory: `_kehrnel_config_releases`, keyed by content digest. It contains everything a target needs to ingest and query: resolved config, dictionary snapshot, rules and mappings, collection and index requirements, Search definitions, plus manifest and package digests. It generalizes `kehrnel.deployment-configuration/v1`. We call it a *configuration release* because in FHIR code "release" already means R4/R5/R6.
3. **Target.** A database pinned to exactly one configuration release. Its data collections are produced by that release. It also holds a read-only materialized copy of the release, as `_kehrnel_release` plus dictionary collections such as `_codes`/`_shortcuts`, because encoded data and its dictionary must live together:
   - query pipelines use `$lookup` within one database;
   - storage adapters read dictionaries and records through the same connection.

   Targets never author configuration.
4. **Promotion** means pinning a target to a newer release, then rebuilding its derived projections. Raw records are not moved. The previous release stays readable until the rebuild is validated, the same rule Tieto already follows.

### Why separate databases rather than one combined database

- **Resetting a sandbox** means dropping one database. There is no risk to configuration or to other sandboxes.
- **Size, retention, access and backup** differ between a disposable sandbox, a customer evaluation and production.
- **Provenance:** a target can always answer "which configuration produced this data" by its pinned release digest.
- **Prior attempt:** the DICOM process lab tried one database with prefixed collection sets per variant (`lab_instances_*`, `lab_series_*`). Its own documentation had to explain the confusion that caused.

**Single-database mode** (factory and one target sharing a database) is useful for local demos. If kept, it must be explicit: factory collections prefixed `_kehrnel_factory_`, at most one target, no promotion. **Open decision D1.**

## Activation contract

Every MongoDB-backed manifest declares `adapters.storage: ["mongodb"]`. Every activation then requires `config.database`; this is now enforced by `StrategyRuntime._strategy_database`. That database becomes the **factory**. Targets are new:

```json
{
  "strategy_id": "dicom.tiered_store",
  "config": { "database": "acme_dicom_factory" },
  "targets": [
    { "id": "sandbox-ct-rules", "kind": "sandbox",    "database": "acme_dicom_sbx_ct", "release": "sha256:…" },
    { "id": "production",       "kind": "production", "database": "acme_dicom",        "release": "sha256:…" }
  ]
}
```

- Target databases must differ from the factory database, from each other, and from the HDL environment core database. Dispatch already rejects the core database; the same check extends to targets.
- Operations that touch data take a `target` (default: the only target, else required). Authoring operations run against the factory only.
- The existing activation-slot mechanism (`activation.py`, `runtime.py`; see `tests/contract/resource_store/test_multi_activation_slots.py`) already isolates a database per slot. Targets can reuse it: a target is a slot whose config is the pinned release, not editable config. **Open decision D2:** reuse slots, or add an explicit `targets[]` record on the activation.

Kehrnel's own state (activation registry, filesystem bundle store) is unchanged.

## Per-strategy placement

Placement is configuration → factory, data → target. Inventory from the current code:

| Strategy | Moves to factory (authoring + releases) | Stays in each target | Notes |
|---|---|---|---|
| `openehr.rps_dual` | `_codes`, `_shortcuts` (authority), Search definition, slim-search mappings | `compositions_rps`, `compositions_search` + `search_nodes_index`, read-only `_codes`/`_shortcuts` copy | Codes must not be allocated independently per target; see D3 |
| `openehr.rps_dual_ibm` | same as `rps_dual`; IBM dictionaries `ArchetypeCodes`/`CodedValues` | `compositions_rps_ibm`, `compositions_search_ibm` | Manifest declares **no storage adapter**, so the database rule is skipped. Add `adapters.storage` and `database` |
| `openehr.analytics` | `rule_revisions`, `model_binding` (already release-like: draft → reviewed → effective) | `analytics_facts`, `_activity`, `_patients`, `_source_refs`, rollups, `_projection_state`, `_jobs`, `_issues`, `_streams` | Keep the guard that source and target databases differ. The source binding reads another environment's target, not its factory |
| `fhir.resource_store`, `fhir.patient_record`, `fhir.analytics_views` | `_kehrnel_fhir_view_definitions`; Search parameter and IG selections (pinned into the release) | `{prefix}{ResourceType}`, `patient_records`, `view_*`, `fhir_semantic_chunks`, `_kehrnel_fhir_migration_runs` | `patient_record` treats every non-`_` collection as a resource type, so target-side config collections must start with `_` |
| `dicom.tiered_store` | `*_metadata_rules`, `research_profiles`, `research_generations` (publication) | `dicom_studies`, `_series`, `_instances`, `_research`, `_inbox`, `_rule_inventory`, `_rule_snapshots`, research series/samples; Search indexes `dicom_studies_metadata`, `dicom_rules_*`; header bundles in the artifact store | A ready generation becomes "target pinned to release X". The generation pointer described in `docs/dicom-rule-playground.md` becomes the release pin |
| `snomedct` | Release selection (`release.id`), value-set definitions | `snomed_concepts`, `snomed_terms`, `snomed_value_sets` (materialized), `snomed_grounding_reviews` | Reference content is large; one target per SNOMED release is normal |
| `cdisc.sdr` | `standards`, `transformations`, `validation_waivers` | `studies`, `snapshots`, `datasets`, `records`, `entities`, `materializations`, `validation_runs`, `validation_findings`, `artifacts` | `records` ↔ `snapshots` `$lookup` stays inside the target |

## Healthcare Data Lab changes

- **Environment link.** A strategy link carries `factoryDatabase` plus `targets[]`, replacing `targetDatabase`. The CatSalut rule that an explicit stored database wins (`src/lib/kehrnel/runtimeContext.js:86-121`) maps the existing database to the first target.
- **Sandbox.** The Sandbox view selects a target, defaulting to the environment's sandbox target. "Reset sandbox" drops and recreates that target from its pinned release.
- **Configuration editing** (analytics mappings, dictionaries, rules) writes through Kehrnel to the factory. Remove the current copies:
  - `user-data-models.analyticsTemplate` in the HDL core database;
  - the dictionaries API that copies `_codes`/`_shortcuts` into the environment database (`src/app/api/dictionaries/route.js`). Kehrnel never reads that copy.
- **Promotion between environments** copies release pins, not database names (`src/lib/environments/promotion.js` currently copies `domainDatabases` and `targetDatabase` verbatim).
- **Synthetic data** writes only to a named target. `src/lib/synthetic-data/kehrnelRuntime.js` currently overwrites several database paths with one value.

## Migration

The principles are the same for every strategy:

- non-destructive and resumable;
- data collections are never moved;
- the existing database is adopted in place as the first target.

1. **Inventory.** For each activation, record the database it actually writes today. Use the explicit link `targetDatabase`, else `config.database`, else the binding or URI database. That last case covers every `rps_dual_ibm` activation.
2. **Create the factory.** A new database `<name>_factory`, or a name supplied by the tenant. Copy, do not move, the configuration collections from the table above into it.
3. **Compile release v1** from the copied configuration. The dictionary snapshot must be byte-identical to what the existing data was encoded with. This is the Tieto rule that codes are never re-allocated.
4. **Adopt the existing database as a target** pinned to v1. Write `_kehrnel_release` there. Leave the original configuration collections in place, read-only, until step 6.
5. **Verify.** For a fixed query set per strategy (AQL, FHIR Search, DICOM metadata queries, analytics measures), results before and after must match. Search index definitions must match the release.
6. **Archive.** Only after verification, archive the old in-target configuration collections to the backup location, then remove them using an exact allowlist.
7. **Activations missing `config.database`:**
   - `rps_dual_ibm`: set the factory explicitly and adopt the current database as the target.
   - Legacy HDL links: replace the runtime injection in `runtimeContext.js` with a stored factory and target pair once migrated.

Downtime: none for reads. Writes pause per activation during steps 2–4, which are bounded by the size of the configuration, not of the data.

## Hazards to design for

- **Dictionaries co-located with records.** openEHR `codes_service`/`shortcuts_service` read through the same storage adapter as the records. The target therefore needs its read-only copy, and Kehrnel needs a factory adapter for authoring.
- **Search indexes are per target.** `search_nodes_index`, `dicom_studies_metadata`, `dicom_rules_*` and analytics `business_facts` must be created from the release in each target. Search readiness is per target.
- **Cross-collection `$lookup`** must stay within a target: openEHR search → compositions, and CDISC records → snapshots.
- **Analytics source reads** another environment's target dictionaries (`source_environment.py`), never its factory.
- **Fixed collection-name rules:** DICOM suffix collisions are refused, and the analytics prefix must be alphanumeric. Target collection names come from the release, not from the target.

## Open decisions

- **D1.** Keep single-database mode for demos, or always require a separate factory?
- **D2.** Implement targets on top of activation slots, or as a new explicit `targets[]` record?
- **D3. Where are new dictionary codes allocated when a target ingests unseen content?**
  - Option A: in the factory, pushed as a new release.
  - Option B: reserved code ranges per target.

  The openEHR `rps_dual` encoder currently allocates on ingest. Recommendation: A for production, and for sandboxes allow allocation in the sandbox, marking the target "diverged" until it is republished.
- **D4.** Is production also a target of the HDL environment's factory, or a separate environment with its own factory? Tieto today uses the latter: HDL publishes and an external writer applies.

## Delivery order

1. Shared runtime: factory and target resolution, the release document and compiler interface, `target` on data operations. Use DICOM as the first full implementation, since it already has immutable rules and generations.
2. openEHR `rps_dual` and `rps_dual_ibm`: generalize the Tieto compiler into the shared release compiler, and migrate CatSalut with "adopt in place".
3. openEHR analytics: move `rule_revisions`/`model_binding` to the factory.
4. FHIR, SNOMED, CDISC.
5. Healthcare Data Lab: target picker in Sandbox, reset, promotion by release pin, removal of the core-database configuration copies.
