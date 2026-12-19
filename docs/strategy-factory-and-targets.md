# Strategy factory, configuration releases and targets

Status: **proposal, D1–D4 decided on 2026-12-19**. What Healthcare Data Lab calls a sandbox today becomes a *data store*. It applies to every MongoDB-backed strategy: `openehr.rps_dual`, `openehr.rps_dual_ibm`, `openehr.analytics`, `fhir.*`, `dicom.tiered_store`, `snomedct`, `cdisc.sdr`.

Implemented so far: data store records and their selection (see "Implementation status" at the end). The factory database and configuration releases are not implemented yet.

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

## Decisions (2026-12-19)

- **Environment → strategies → data stores.** An environment does not declare its domains. The domains it serves follow from the strategies activated in it. Strategies are activated from the strategy browser; a strategy's configuration comes from a configuration file (for example FHIR R4 or R5), so the same strategy can be activated twice in one environment with different configurations, side by side. This uses the existing activation slots (`<domain>:<variant>`, `engine/core/activation.py`). We do not call the browser entries "templates".
- **One factory per activated strategy.** It holds that strategy's configuration.
- **Name: data store.** A data store is used for testing or for production data, so it is not called a sandbox. ("Store" alone would clash with strategy names such as `fhir.resource_store` and `dicom.tiered_store`.)
- **Purpose: `test` or `production`.** Every data store records its purpose. Test stores can be dropped and recreated in one step, and synthetic data can be generated into them. Production stores need a typed confirmation to drop, and synthetic generation into them is refused.
- **Data stores belong to the strategy.** The first data store is created at activation. More data stores can be created from the strategy view or from an existing data store. A data store can be dropped completely and recreated, for example after a configuration change.
- **D1, database names.** There is no single-database mode. Defaults always propose different database names for the factory and each data store. If the user deliberately gives them the same name, that is accepted without an error; collection names must therefore never collide between factory and data store.
- **D2, data stores.** Data stores are records of the strategy activation (`dataStores[]`), not separate activations. Activation slots stay for "several strategies of one domain in one environment".
- **D3, dictionary codes.** Dictionaries (`_codes`, `_shortcuts` and similar) belong to the data store. Codes are allocated in the data store on ingest, so each data store's encoded data and dictionary always live together. The factory holds no dictionary authority; a configuration release may carry a seed dictionary.
- **D4, production.** Production is a separate environment with its own activation of the strategy, its own configuration and its own data stores. Promotion copies a configuration release from one environment's strategy to another's; data never moves. This is how Tieto works today.
- **Work follows the selection.** Healthcare Data Lab's left panel selects domain, strategy and data store (default one of each). Factory actions (synthetic data, ingest, rules, queries) run against that selection without asking for an environment or database again.

## Model

```
strategy activation  (same shape for every strategy)
│
├── factory              database: factory_database (default <name>_factory)
│     authoring state: rules, mappings, dictionaries (authority), view definitions,
│     index/Search plans, validation reports
│     └── configuration releases   immutable, content-addressed, versioned
│
└── dataStores[]         store-1 (created at activation) · store-2 · …
      each: own database, pinned configuration release, own Search indexes
      holds: data + derived projections + its own dictionaries + a copy of the pinned release
```

1. **Factory database.** One per activated strategy. It is the only place where configuration is authored. It holds no clinical or imaging records and no dictionaries (D3).
2. **Configuration release.** An immutable document in the factory: `_kehrnel_config_releases`, keyed by content digest. It contains everything a target needs to ingest and query: resolved config, dictionary snapshot, rules and mappings, collection and index requirements, Search definitions, plus manifest and package digests. It generalizes `kehrnel.deployment-configuration/v1`. We call it a *configuration release* because in FHIR code "release" already means R4/R5/R6.
3. **Data store** (called *target* in the rest of this document). A database pinned to exactly one configuration release. Its data collections are produced by that release. It holds a copy of the release as `_kehrnel_release`, and it owns its dictionary collections such as `_codes`/`_shortcuts` (D3), because encoded data and its dictionary must live together:
   - query pipelines use `$lookup` within one database;
   - storage adapters read dictionaries and records through the same connection.

   Targets never author configuration.
4. **Promotion** means pinning a target to a newer release, then rebuilding its derived projections. Raw records are not moved. The previous release stays readable until the rebuild is validated, the same rule Tieto already follows.

### Why separate databases rather than one combined database

- **Resetting a data store** means dropping one database. There is no risk to configuration or to other data stores.
- **Size, retention, access and backup** differ between a disposable test store, a customer evaluation and production.
- **Provenance:** a target can always answer "which configuration produced this data" by its pinned release digest.
- **Prior attempt:** the DICOM process lab tried one database with prefixed collection sets per variant (`lab_instances_*`, `lab_series_*`). Its own documentation had to explain the confusion that caused.

There is no single-database mode (D1). If a user gives the factory and a data store the same database name, it is accepted; factory collections carry the `_kehrnel_factory_` prefix so they never collide with data store collections.

## Activation contract

Every MongoDB-backed manifest declares `adapters.storage: ["mongodb"]`. Every activation then requires `config.database`; this is enforced by `StrategyRuntime._strategy_database`. That database is `store-1`, so existing data stays where it is. The **factory** is a separate database recorded as `factory_database`:

```json
{
  "strategy_id": "dicom.tiered_store",
  "config": { "database": "acme_dicom_store_1" },
  "factory_database": "acme_dicom_factory",
  "dataStores": [
    { "id": "store-1",        "purpose": "test", "database": "acme_dicom_store_1",  "release": "sha256:…" },
    { "id": "store-ct-rules", "purpose": "test", "database": "acme_dicom_store_ct", "release": "sha256:…" }
  ]
}
```

- Activation creates the factory and `store-1`. Defaults propose distinct names (`<name>_factory`, `<name>_store_1`); the same name is accepted (D1). Data stores must never use the HDL environment core database; dispatch already rejects it.
- Operations that touch data take a `dataStore` (default: the only data store, else required). Healthcare Data Lab always sends the data store selected in the left panel. Authoring operations run against the factory only.
- Data store lifecycle operations: create (from the strategy, or copied from a data store's pinned release), drop and recreate, re-pin to a newer release.
- Several strategies of one domain in one environment (for example FHIR R4 and R5) remain separate activations in slots (`activation.py`, `tests/contract/resource_store/test_multi_activation_slots.py`), each with its own factory and data stores (D2).

Kehrnel's own state (activation registry, filesystem bundle store) is unchanged.

## Per-strategy placement

Placement is configuration → factory, data → target. Inventory from the current code:

| Strategy | Moves to factory (authoring + releases) | Stays in each target | Notes |
|---|---|---|---|
| `openehr.rps_dual` | Search definition, slim-search mappings, optional seed dictionary | `compositions_rps`, `compositions_search` + `search_nodes_index`, `_codes`/`_shortcuts` | Codes are allocated per data store (D3); never re-allocated within one |
| `openehr.rps_dual_ibm` | same as `rps_dual`; IBM dictionaries `ArchetypeCodes`/`CodedValues` | `compositions_rps_ibm`, `compositions_search_ibm` | Manifest declares **no storage adapter**, so the database rule is skipped. Add `adapters.storage` and `database` |
| `openehr.analytics` | `rule_revisions`, `model_binding` (already release-like: draft → reviewed → effective) | `analytics_facts`, `_activity`, `_patients`, `_source_refs`, rollups, `_projection_state`, `_jobs`, `_issues`, `_streams` | Keep the guard that source and target databases differ. The source binding reads another environment's target, not its factory |
| `fhir.resource_store`, `fhir.patient_record`, `fhir.analytics_views` | `_kehrnel_fhir_view_definitions`; Search parameter and IG selections (pinned into the release) | `{prefix}{ResourceType}`, `patient_records`, `view_*`, `fhir_semantic_chunks`, `_kehrnel_fhir_migration_runs` | `patient_record` treats every non-`_` collection as a resource type, so target-side config collections must start with `_` |
| `dicom.tiered_store` | `*_metadata_rules`, `research_profiles`, `research_generations` (publication) | `dicom_studies`, `_series`, `_instances`, `_research`, `_inbox`, `_rule_inventory`, `_rule_snapshots`, research series/samples; Search indexes `dicom_studies_metadata`, `dicom_rules_*`; header bundles in the artifact store | A ready generation becomes "target pinned to release X". The generation pointer described in `docs/dicom-rule-playground.md` becomes the release pin |
| `snomedct` | Release selection (`release.id`), value-set definitions | `snomed_concepts`, `snomed_terms`, `snomed_value_sets` (materialized), `snomed_grounding_reviews` | Reference content is large; one target per SNOMED release is normal |
| `cdisc.sdr` | `standards`, `transformations`, `validation_waivers` | `studies`, `snapshots`, `datasets`, `records`, `entities`, `materializations`, `validation_runs`, `validation_findings`, `artifacts` | `records` ↔ `snapshots` `$lookup` stays inside the target |

## Healthcare Data Lab changes

- **Left panel: domain, strategy, data store.** Three selectors, defaulting to the only one of each. A domain shows only when a strategy for it is activated; the strategy selector appears when more than one strategy of that domain is active (for example FHIR R4 and R5); the data store selector lists the selected strategy's data stores. Everything in the workspace (factory, synthetic data, rules, queries, data store views) works on this selection. The synthetic-data dialog must stop asking for an environment.
- **Strategy view.** Shows the factory and its data stores as separate databases, with a tab or selector per data store, plus "New data store" and "Drop and recreate".
- **Environment link.** A strategy link carries `factoryDatabase` plus `dataStores[]`, replacing `targetDatabase`. The CatSalut rule that an explicit stored database wins (`src/lib/kehrnel/runtimeContext.js:86-121`) maps the existing database to `store-1`.
- **Configuration editing** (analytics mappings, dictionaries, rules) writes through Kehrnel to the factory. Remove the current copies:
  - `user-data-models.analyticsTemplate` in the HDL core database;
  - the dictionaries API that copies `_codes`/`_shortcuts` into the environment database (`src/app/api/dictionaries/route.js`). Kehrnel never reads that copy; dictionaries are read from the selected data store (D3).
- **Promotion between environments** copies release pins, not database names (`src/lib/environments/promotion.js` currently copies `domainDatabases` and `targetDatabase` verbatim).
- **Synthetic data** writes to the selected data store only. `src/lib/synthetic-data/kehrnelRuntime.js` currently overwrites several database paths with one value.

## Migration

The principles are the same for every strategy:

- non-destructive and resumable;
- data collections are never moved;
- the existing database is adopted in place as the first target.

1. **Inventory.** For each activation, record the database it actually writes today. Use the explicit link `targetDatabase`, else `config.database`, else the binding or URI database. That last case covers every `rps_dual_ibm` activation.
2. **Create the factory.** A new database `<name>_factory`, or a name supplied by the tenant. Copy, do not move, the configuration collections from the table above into it. Dictionaries stay where they are: they belong to the adopted data store (D3).
3. **Compile release v1** from the copied configuration. Existing dictionaries are never re-allocated (the Tieto rule).
4. **Adopt the existing database as a data store** pinned to v1. Its purpose is `production` unless the owner marks it `test`, so an adopted database can never be dropped in one step. Write `_kehrnel_release` there. Leave the original configuration collections in place, read-only, until step 6.
5. **Verify.** For a fixed query set per strategy (AQL, FHIR Search, DICOM metadata queries, analytics measures), results before and after must match. Search index definitions must match the release.
6. **Archive.** Only after verification, archive the old in-target configuration collections to the backup location, then remove them using an exact allowlist.
7. **Activations missing `config.database`:**
   - `rps_dual_ibm`: set the factory explicitly and adopt the current database as the target.
   - Legacy HDL links: replace the runtime injection in `runtimeContext.js` with a stored factory and target pair once migrated.

Downtime: none for reads. Writes pause per activation during steps 2–4, which are bounded by the size of the configuration, not of the data.

## Hazards to design for

- **Dictionaries co-located with records.** openEHR `codes_service`/`shortcuts_service` read through the same storage adapter as the records, which is why dictionaries belong to the data store (D3). Kehrnel needs a separate factory adapter for authoring.
- **Search indexes are per target.** `search_nodes_index`, `dicom_studies_metadata`, `dicom_rules_*` and analytics `business_facts` must be created from the release in each target. Search readiness is per target.
- **Cross-collection `$lookup`** must stay within a target: openEHR search → compositions, and CDISC records → snapshots.
- **Analytics source reads** another environment's target dictionaries (`source_environment.py`), never its factory.
- **Fixed collection-name rules:** DICOM suffix collisions are refused, and the analytics prefix must be alphanumeric. Target collection names come from the release, not from the target.

## Open decisions

All four are decided (see Decisions).

## Delivery order

1. Shared runtime: factory and target resolution, the release document and compiler interface, `target` on data operations. Use DICOM as the first full implementation, since it already has immutable rules and generations.
2. openEHR `rps_dual` and `rps_dual_ibm`: generalize the Tieto compiler into the shared release compiler, and migrate CatSalut with "adopt in place".
3. openEHR analytics: move `rule_revisions`/`model_binding` to the factory.
4. FHIR, SNOMED, CDISC.
5. Healthcare Data Lab: domain/strategy/data store selectors in the left panel, data store tabs and lifecycle in the strategy view, promotion by release pin, removal of the core-database configuration copies.
6. FHIR: fold `fhir.patient_record` and `fhir.analytics_views` back into one FHIR strategy whose variants are configuration files, and drop the environment-level `domain`/`supporting_domains`/`domains` fields. Needs agreement with Desh.

## Implementation status

Data store records, without the factory or configuration releases:

- `EnvironmentActivation.data_stores` holds `{id, purpose, database, release, release_kind, created_at, adopted}`. `factory_database` exists and stays empty until the configuration-release runtime fills it. Kehrnel's own JSON uses snake_case; the activation request also accepts `dataStores`.
- A new activation gets `store-1`, purpose `test`, on `config.database`. An activation from before data stores adopts its database as `store-1`, purpose `production`, on first use.
- Until releases exist, `release` is `sha256:<activation config hash>` with `release_kind: "activation-config"`. Re-activation moves stores on that placeholder to the new configuration digest; stores pinned to a real release keep their pin.
- Every operation runs against one data store: the payload's `data_store`, else the `x-kehrnel-data-store` header, else the only store, else `400 DATA_STORE_REQUIRED`. When `x-kehrnel-strategy` is also sent, the header applies to that slot only, so a FHIR request that also reads SNOMED CT uses SNOMED CT's default store. The strategy sees the store's database as `config.database`, so dictionaries stay with the store, and each store has its own dictionary cache.
- Synthetic operations (manifest kind `synthetic`, or `synthetic_generate*`) are refused on production stores with `409 DATA_STORE_PRODUCTION_SYNTHETIC_REFUSED`.
- Lifecycle, under `/environments/{env}/activations/{slot}/data-stores`: list, create (`{database, purpose?, id?, copy_release_from?}`), `PATCH /{id}` to change the purpose, `POST /{id}/recreate`, `DELETE /{id}`. Production stores need the store id as `confirm` to drop, recreate or become `test`. The last store can be recreated but not removed. A store never uses the core database named by `CORE_DATABASE_NAME`.
- Code: `engine/core/data_stores.py`, `StrategyRuntime` data store methods, `api/core/admin/routes.py`. Tests: `tests/unit/test_data_stores.py`, `tests/unit/test_data_store_runtime.py`.

Factory and configuration releases (shared runtime, DICOM first):

- Activation records `factory_database`: the request's `factory_database`/`factoryDatabase`, else the previous activation's, else `<config.database>_factory` (a trailing `_store_N` is dropped first). The same name as a data store is accepted (D1); the core database is refused. Older activations get the derived name on first use.
- `POST /environments/{env}/activations/{slot}/releases` (`{note?}`) compiles the activation into a release in the factory's `_kehrnel_config_releases`: `{contract: "kehrnel.config-release/v1", strategy {id, version, manifestDigest, packageDigest}, config, plan, contributions}`. `config` is the activation configuration without `database`/`database_name`, and credentials are refused. `plan` is the strategy's `plan()` artifacts. `contributions` come from the strategy's optional `compile_release(ctx)` hook, which runs with the factory as its database. The digest (`_id`) covers only that content, so the same configuration has the same digest in every environment. `version` counts 1, 2, … per factory with `parent` pointing at the previous release. Compiling an unchanged configuration returns the existing release. `GET …/releases` lists summaries with `pinnedBy`, and `GET …/releases/{digest}` returns the full document. A stored release whose content no longer matches its digest is refused (`409 RELEASE_TAMPERED`).
- `POST …/data-stores/{id}/pin` (`{release, confirm?}`) pins a store: `release` becomes the digest, `release_kind` becomes `configuration-release`, and `release_version` and `pinned_at` are recorded. Production stores need the store id as `confirm`. The store keeps a copy of the release in `_kehrnel_release` (`_id` = digest) and a `{_id: "pin", release, previous, version}` pointer. Records are not moved or rewritten; rebuild derived projections after a pin.
- Dispatch on a pinned store runs with the release's configuration pointed at the store's database, and `ctx.meta["release"]` carries the release summary. Stores still on `activation-config` keep following the activation. If the factory is unavailable, the store's own copy is used. A recreated store gets its copy back on the next operation. `copy_release_from` on create copies the pin.
- DICOM contributes `projectionVersion`, the packaged `ruleProfiles`, the `metadataProfile` selection and `metadataRegistryDigest`. Tests: `tests/unit/test_config_releases.py` and `tests/integration/test_dicom_config_release_mongo.py`.

Still open:

- Pinning does not yet apply the release's collections and indexes to a new store. Call `apply` with that `data_store` after creating it.
- DICOM authoring state still lives in the data store. Reading the code shows that `*_metadata_rules` and the rule-playground `profiles` are configuration and belong in the factory. Rule-playground `generations` are produced from one store's inventory and describe that store's data, so they should stay in the store, unlike the placement table above suggests. Moving the rules also changes how summary `ruleRef`s resolve, because today they point at a collection in the same database.
- openEHR `rps_dual` should compile its release from the existing `kehrnel.deployment-configuration/v1` compiler (delivery step 2).
