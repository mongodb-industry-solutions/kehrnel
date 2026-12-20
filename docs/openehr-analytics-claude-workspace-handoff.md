# Claude handoff: openEHR analytics in the shared Developer Workspace

Updated 19 November 2026. This brief supersedes the earlier proposal for a standalone
`/workspace/analytics-setup` screen and its prohibition on Workspace data exploration.
Codex owns the Kehrnel strategy, clinical rules, backend contracts and integration
review. Claude owns the HDL interface. This is an implementation brief, not a claim
that the proposed screens or release services already exist.

## Product intent and boundaries

Integrate `openehr.analytics` into **the same Developer Workspace sections used by
`openehr.rps_dual_ibm`**. Reuse navigation, environment selection, OPT catalog,
activation, Data Factory, Query Studio and environment comparison. Each shared screen
chooses the appropriate editor and actions for the selected strategy binding. The
openEHR domain alone cannot select behavior: both strategies belong to it.

There are two complementary experiences:

- **Developer Workspace:** connect real data, configure and activate the strategy,
  upload OPTs, define fact rules and patient metadata, generate or ingest data,
  inspect actual output, and maintain configuration and processing.
- **Application Gallery:** `/providers/applications/openehr-analytics-lab`, backed by
  `/Users/francesc.mateu/Documents/GitHub/openehr-analytics-lab`. This remains the
  customer-facing art-of-possible experience: explanatory journeys, dashboard design,
  rich query examples, terminology and temporal demonstrations.

A developer Data Workbench belongs in Query Studio. It may reuse the gallery's
interaction patterns and reusable components, but must query the selected Workspace
namespace through its authenticated services. Do not embed a localhost-only lab,
substitute its demo database, or implement a second transformation engine in JavaScript.
SQL and SQL-to-MQL translation are outside this work.

## Existing navigation and where this work belongs

The names below were verified in the main HDL checkout on 19 November. Entries marked
**new** are proposed additions inside existing screens, not existing route contracts.
Paths are relative to the HealthcareDataLab repository.

| Existing place / route | Analytics behavior | Existing implementation anchor |
|---|---|---|
| Account menu → **Environments**, `/workspace/environments` | Connection references, target binding, developer keys, configuration comparison and transfer | `src/components/views/settings/EnvironmentSettings.jsx` |
| **Data Strategy Studio → Strategy Studio**, `/workspace/strategies-browse` | Discover `openehr.analytics`, configure its binding, inspect plan and activate through the existing lifecycle | `src/components/views/strategyStudio/StrategyManager.jsx` |
| **Data Models → Data Model Catalog**, `/workspace/templates` | Same OPT upload/catalog and structural previews; strategy-specific **Analytics** editor on each template | `src/components/views/dataModelManagement/{DataModelManagement,OpenEHRTemplateList,AnalyticsTab}.jsx` |
| **Data Model Catalog → Patient envelope** (**new internal tab**) | Define the shared patient metadata contract, its source bindings and preview | Extend the catalog shell; link to it from strategy setup and Data Factory |
| **Data Factory → Synthetic Data**, `/workspace/synthetic` | Reuse the source-choice/generation/import workflow, with analytics-specific setup | `src/components/views/syntheticData/{SyntheticDataWorkflow,KehrnelSyntheticWizard,CompositionDataImport}.jsx` |
| **Data Factory → Mapping Studio**, `/workspace/mapping` | Existing external-document-to-canonical mapping when needed upstream; link to template fact rules rather than duplicate them | `src/components/views/mappingStudio/MappingStudio.jsx` |
| **Data Factory → Jobs History**, `/workspace/history` | Ingestion, generation and historical-processing status, held records and replay evidence | `src/components/views/dataFactory/DataHistoryView.jsx` |
| **Query Studio → Query Lab**, `/workspace/lab` | **Data Workbench** for analytics: documents, rows, filters, aggregation, MQL and indexes | `src/components/views/lab/{LabView,LabManager}.jsx` |
| **Query Studio → Library / Query Builder**, `/workspace/queries`, `/workspace/builder` | Saved analytical MQL and its editor for analytics; existing AQL behavior for RPS | `src/components/views/main/Main.jsx`, `src/components/views/{AQLQueryManagement/AQLQueryManagement,queryBuilder/QueryBuilder}.jsx` |
| **API & Sandbox → API / Sandbox**, `/workspace/api-docs`, `/workspace/sandbox` | Explain and exercise environment-scoped integration downloads; link the HTML integration handbook | Existing API and Sandbox views; developer keys remain in Environments |

Navigation is assembled from `src/config/navigation.js` and
`src/lib/domains/openehr/plugin.js`. Routes enter through
`src/app/workspace/[[...slug]]/page.js`, `src/components/AppContainer.jsx` and
`src/components/views/main/Main.jsx`. Keep existing view IDs and links. For analytics,
Query Lab can display the title **Data Workbench** without adding a parallel top-level
workspace. Within Data Factory, expose **Generate synthetic data** and **Ingest existing
data** as source modes. Do not silently run an ingestion job from a screen labelled as
synthetic generation. A strategy-specific child label such as **Generate & ingest** is
acceptable while retaining the existing route and RPS labels.

Important existing assumptions to remove selectively: the openEHR plugin currently
has AQL-specific `queryToApiPayload` and an AQL prompt fragment. `Main.jsx` mounts
AQLQueryManagement and QueryBuilder for every openEHR environment. Add a capability/
selected-strategy dispatch at these boundaries; do not change all openEHR to MQL or
claim analytics supports full AQL `CONTAINS`.

## 1. Connect and enable through Environments and Strategy Studio

- Reuse the environment selector, sealed connection storage, strategy browser,
  activation plan/apply and activation history. A setup checklist may deep-link to
  unfinished steps in other menus; it must not duplicate those editors.
- Display the selected target environment and analytics strategy binding. Separately
  select the read-only source connection, database, collection and source format.
  Canonical compositions and supported IBM RPS data are different adapters to the
  same converter. Do not claim arbitrary strategy databases are automatically readable.
- For IBM, show the dictionary collections and pinned dictionary identity/digest.
  Decoder behavior is a source-profile contract, not an editable clinical rule.
- Explicitly select the accessible environment supplying the OPT catalog. A new
  analytics environment may have none. Do not silently switch the active environment
  or fuzzy-match a source template to a similarly named OPT.
- Show target database, collection names and native index plan before activation.
  Search deployment/readiness is separate; this pack's preparation provisions native
  indexes and does not imply that Search is ready.
- Creating/selecting a draft binding permits rule authoring before activation. Save,
  validate, approve and activate are distinct actions with server-evidenced states.

CatSalut was enabled for both `openehr.rps_dual_ibm` and `openehr.analytics` on
18 November (team ID `69e89bdf1a78f483a4aaa8e7`). The local Kehrnel catalog on port
8080 listed analytics. No environment activation was changed. Recheck current state
before presenting it. `Informational-DEV` and `TestJuan` already have IBM RPS bindings;
use a separate analytics target environment/database. Merely browsing analytics must
never replace the existing CDR/AQL activation.

## 2. Feed OPTs and configure each template in Data Model Catalog

Keep the shared OPT upload, catalog, Structure, Tree View, WebTemplate and OPT preview.
Within each template, the **Analytics** tab selects an editor by strategy:

- **RPS Dual:** keep its existing field-selection configuration and behavior.
- **openEHR Analytics:** proposed clinical fact blocks, fields, conversions and lifecycle.

Do not reinterpret or overwrite RPS `analyticsTemplate.fields` as fact rules. Keep
clinical rule drafts/revisions separate, tied to target binding, exact template identity,
OPT digest and business registry. Reuse one OPT catalog, not one upload per strategy.

Recommended analytics editor:

1. **Fact blocks:** highlight server-proposed blocks in the same readable template
   preview. Show what one resulting fact represents. Only valid blocks are selectable;
   source ancestors remain visible for orientation without arbitrary fact checkboxes.
2. **Fields inside the selected block:** start with all clinical values the compiler can
   safely identify; allow deselection. Show stable business key, readable name, type,
   units, required dependencies and supported conversion. Paths are inspectable details.
3. **Context:** distinguish block data, selected protocol/state qualifiers, time and
   subject from composition-level metadata in activity. Preview the actual storage
   boundary so users see what is kept once and what is stored on each fact.
4. **Validity and retention:** explicit effective time and retention. Default retain;
   supported expiry deletes facts on clinical/committed time. It is not archival and
   does not delete activity or automatically change old records.
5. **Preview:** bounded source examples → facts, activity and source reference from
   the candidate rule. Highlight errors/exclusions. Validate, Preview, Save draft and
   Approve release are separate. Edits, OPT changes and environment switches invalidate
   prior preview evidence. Do not persist clinical samples in configuration history.

Clinical boundaries come from Kehrnel: OBSERVATION usually one EVENT;
EVALUATION/ACTION/ADMIN_ENTRY one entry; INSTRUCTION one ACTIVITY; repeated clinical
CLUSTER only when the compiler proposes a narrower correlated block. Protocol belongs
to CARE_ENTRY, not COMPOSITION. Protect subject identity, time and required interpretation
fields. Unresolved repeats or subjects are review issues, never inferred away by the UI.
Archetype version/name similarity is not sufficient to merge business meanings.

## 3. Configure the Patient envelope in Data Models

Add **Patient envelope** inside Data Model Catalog for the analytics strategy. This is
one environment-level, versioned definition shared by templates, not a form repeated
for every composition. Setup and Data Factory link to the same definition.

Start with editable presets for demographics, recorded conditions and population/
chronicity tags. Let the developer choose fields, readable business names, supported
types, source paths in a patient source, and reviewed transformations. An advanced JSON
preview/export shows the same definition; a hard-coded JSON document is not the editor.
Specify the owner identifier linked to the EHR, snapshot/effective-time semantics,
source system and metadata refresh policy. Keep current population tags distinct from
historical clinical evidence. Birth date and a dated age snapshot are not interchangeable.

Preview one actual patient document and label generated examples synthetic. The patient
collection stores this shared metadata; choosing it in a workbench does not mean copying
the envelope into every fact. Related-subject identity on a fact must remain distinct
where needed, for example mother versus fetus.

**Backend gap:** `MongoProjectionStore.upsert_patient` exists, but a complete validated,
versioned patient-source mapping and refresh contract is not implemented. Codex must
supply that contract and release representation; Claude should not invent a second
mapping language or silently derive chronic conditions from text. Synthetic population
settings are separate from real-source mapping, but both target this same contract.

## 4. Generate or ingest through Data Factory

Reuse the existing factory shell, template selection, preview and job history. Choose
an explicit mode and display source, target, selected templates and pinned rule release:

- **Generate synthetic data:** select templates, patient population/count and generation
  settings. Generate canonical samples, then use the same Kehrnel conversion/projection
  functions used for real compositions. Do not fabricate final fact documents in the UI.
- **Ingest existing data:** select canonical/IBM source profile, reviewed exact-template
  scope, bounded preview, and initial-load scope. Show missing OPTs/rules before execution.
  File import can be one source; existing database ingestion needs its own controls.
- **Incoming events:** display the configured external worker/stream and its checkpoint
  or lag only when reported. Do not label a one-off batch as continuous synchronization.

Mapping Studio's current YAML for external documents is an upstream transformation to
canonical content. Clinical fact boundaries still live in each template's Analytics tab.
Do not build competing fact-rule editors in both menus.

Library functions (`Converter.convert`, `run_backfill`, `process_events` and the Mongo
projection store) perform conversion/writes. The existing generic factory UI does not
prove that its server can run this analytics pipeline: implement and validate its
strategy adapter and external-worker dispatch first. Browsing a page never starts a job.
Large loads run in external workers, not a browser loop or one Next.js request. Display
real job progress in Jobs History; hold and explain records that cannot be mapped safely.

## 5. Inspect results through Query Studio

For the selected analytics binding, Query Lab provides **Data Workbench** using actual
target collection names returned by the server, not the gallery's generation naming:

- Collection selector, with **Documents** as default and **Table rows** as an alternative.
  Both are server-paginated with visible loading/error states and useful full-height space.
- Facts can be scoped by clinical family. Avoid a global union of thousands of template
  columns. Preserve small nested JSON objects as readable cells; flatten only for display.
- List only fields applicable to the selected collection/family. Separate **Fields from
  facts**, **Fields from patients**, and, if supported, **Fields from activity**. Related
  fields are resolved when needed, clearly attributed, and not implied to be stored on
  the fact. The stored-document view always shows the physical document.
- Filters, supported aggregations and visible/copyable **executed MQL**. No SQL tab.
  Label previewed versus executed queries accurately. Use bounded queries and existing
  guardrails; do not run full scans to populate a dropdown or counts automatically.
- Sibling **Indexes** tab for native/Search definitions and actual readiness, loaded
  separately from document reads. No index requests on every document-page fetch.
- Saved MQL in Library. The analytics Query Builder can reuse the same workbench query
  editor/configuration rather than becoming a separate second builder.

The gallery remains the richer dashboard and demonstration surface. Reuse presentation
patterns/components where practical; do not port its in-memory runtime or unscoped APIs.
An authenticated, read-only, bounded collection/query service still needs integration
where it is not provided by the analytics pack. Do not point an analytics UI at the RPS
AQL query route and report it as an operational MQL workbench.

## 6. Maintain through existing settings, rules and Jobs History

- Keep rule epoch, rule schema version, effective time and digest distinct from release
  ID, activation revision, patient-profile revision and worker checkpoint.
- A prospective rule change applies from its effective boundary; it does not rescan
  history. Historical processing is a separate explicit plan: exact template, pinned
  rule, committed-time window, reason and execution decision. Jobs History owns progress.
- In **Environments → Configuration comparison**, compare/copy selected rules and
  patient-profile definitions between accessible environments. Copy into drafts and
  validate against destination OPTs. Preserve credentials, database, namespace, stream
  checkpoints and runtime bindings; do not copy operational progress.
- In **Environments → Integration API Keys**, reuse environment-scoped developer keys.
  They read approved releases, artifacts and differences from a retained baseline.
  They cannot approve, activate or submit ingestion jobs.
- In **API & Sandbox**, explain manifest/bundle/history/delta retrieval and link the
  standalone HTML integration handbook and reusable Python examples. Daily polling must
  consume a coherent approved release, never an unfinished editor draft. Retain exact
  immutable artifacts so a worker can fetch/replay the release it has pinned.
- Distinguish approved, activated, ingestion running, caught up and Search ready.
  A reprocessing plan is not a submitted job; approval does not prove history is updated.

## Repository/version context and delivery order

Main UI checkout: `/Users/francesc.mateu/Documents/GitHub/HealthcareDataLab`.
Backend strategy/library: `/Users/francesc.mateu/Documents/GitHub/kehrnel`.
Gallery: `/Users/francesc.mateu/Documents/GitHub/openehr-analytics-lab`.

The screenshots include developer keys and configuration comparison. Those implementations
were verified in the `hdl-integration` worktree at
`e461f78c0cc3d87a7c052603df13a803616eb056`, including
`src/components/views/settings/{IntegrationKeysPanel,ConfigurationComparisonPanel}.jsx`
and `src/app/api/integrations/v1/`. The main checkout reviewed on 19 November does not
contain that full API tree. Resolve this baseline difference before implementing another
key manager or configuration-export service. Do not overwrite unrelated main-checkout work.

Implement in this order: strategy/environment dispatch → template Analytics editor →
patient-profile contract/editor → factory integration and status → operational workbench →
release/delta/maintenance completion. Release persistence/approval is a prerequisite for
real factory execution, not an optional final polish. Agree backend contracts with Codex
before making UI actions executable. An explanatory setup checklist can link these shared
screens; it is not another configuration store.

## Kehrnel API available now

Existing generic strategy discovery, environment activation, plan/apply and activation
history remain the authoritative runtime APIs. Do not build a parallel activation API.

The new route supports authoring **before activation**, without creating adapters or
implicitly switching a live strategy:

```text
POST /v1/environments/{envId}/authoring/openehr.analytics/{op}
X-API-Key: <server-side administrative runtime credential>
{
  "config": { ... current/retained analytics configuration ... },
  "payload": { ... operation input ... }
}
```

The root-path alias also works. Authentication requires an administrative runtime
key authorized for that environment. The HDL server calls this route after checking
session, environment access and write/review permissions. Runtime keys never go to
the browser. Requests are bounded to 25 MiB. Validation returns 422; scoped access
failure returns 403. No operation on this route writes source or target data.

| Operation | Input | Output / purpose |
|---|---|---|
| `analytics_default_mapping` | `opt_xml`, `effective_at`, optional `epoch`, `aliases` | Exact OPT proposal; full clinical field/block inventory and review issues |
| `analytics_validate_draft` | Same plus `edits`, optional `proposal_revision` | Freshly compiled `rule`, `proposal`, `rules_revision`, `review`; validates against retained rules in `config.rules` |
| `analytics_preview_draft` | Same plus one source `document`, `accepted_at`; complete source config | Candidate rule plus `preview.activity`, `preview.facts`, `preview.source_ref`, `preview.state`; candidate is explicitly pinned even before its future effective date |
| `analytics_validate_configuration` | `payload.config` containing the complete candidate config | Validated config digest and target/native-index `plan`; no apply |
| `analytics_reprocessing_plan` | `job_id`, exact `template`, `rule_revision`, `accepted_at`, `committed_from`, `committed_until`, optional `batch_size` 1–128 | Immutable job specification, digest and source filter; `submitted:false`, execution by external worker |

Active-strategy operations use the existing route:
`POST /v1/environments/{envId}/extensions/openehr.analytics/{op}` with the payload
directly. In HDL the existing proxy wraps it as `{payload: {...}}`.

| Active operation | Behavior |
|---|---|
| `analytics_rules` | Read currently configured immutable revisions |
| `analytics_coverage` | Up to 100 held `needs_rules` records; `after`, exact `template`, `limit` |
| `analytics_jobs` | Up to 100 worker job records; `after`, `template`, `status`, `limit` |
| `analytics_preview` | Preview using the active configuration, suitable for operational diagnosis |
| `analytics_ingest` | Publish one composition; worker integration, not a configuration preview button |

Do not use the existing proxy's automatic runtime-recovery activation to implement
pre-activation authoring. The new stateless authoring route deliberately avoids it.

## Edits contract

```json
{
  "exclude_field_ids": [],
  "disabled_anchors": [],
  "variables": {},
  "groups": {},
  "retention": {"mode": "retain"}
}
```

`variables` maps an existing business key to `label`, `type`, `unit` and/or
`conversion_rules`. Example for a curator-approved pressure conversion:

```json
{
  "type": "quantity",
  "unit": "mm[Hg]",
  "conversion_rules": {
    "unit_conversions": {"kPa": {"scale": 7.50061683, "offset": 0}}
  }
}
```

Do not infer clinically valid conversions merely because the arithmetic is valid.
Arbitrary calculations, clinical classification and narrative numeric extraction
are not supported operators. See the rule reference for strict decimal parsing.

`groups` maps an exact proposed anchor to selected settings: `subject`,
`subject_mode`, `subject_key`, `time`, `time_key`, `required_fields`,
`allow_composition_time`. The compiler protects required identity/time bindings.
The UI cannot change anchors, source paths, ENTRY type or grouping correlation.
An unresolved repeat/subject problem must remain a review item, not a guessed fix.

The compiler obtains shared aliases from retained rules. Explicit aliases map semantic
identities to business keys; no merging by display label. Unknown edit keys are rejected.
The full retained rule set is validated for semantic, unit, type and epoch consistency.

## HDL control-plane work still to implement

Kehrnel compiles and processes rules. HDL owns drafting, approval and delivery metadata.
The existing RPS `analyticsTemplate.fields` property is **not** this fact-rule language.
Keep its behavior unchanged.

The earlier UI spike proposes a single environment-scoped
`/api/environments/{envId}/analytics-workspace` endpoint. **It does not exist yet.**
The standalone-screen direction is superseded by the shared-menu structure above.
Its proposed endpoints are not contracts; reuse existing services and agree missing
clinical services with Codex before wiring production actions.

Required server guarantees:

1. Session authentication and exact environment access; paused environments respected.
   Restricted approval/copy permissions according to existing team roles.
2. Store drafts separately, with optimistic revision checks (409 on stale edits).
   Authoritative rules come from Kehrnel, never trusted browser-generated paths.
3. Approve immutable compiled releases with actor, reason, predecessor digest,
   template/OPT digests and explicit effective time. Retain exact artifacts, including
   prior revisions; avoid embedding every template's history in one growing document.
4. Extend the existing developer read API with the clinical release adapter. Current
   RPS export adapters do not implement approved analytics releases. Preserve finite
   decimal conversions; do not apply RPS's integer-only portable validator.
5. Compare exact source/destination revisions. Copy selected rules to drafts, validate
   against destination OPTs/registry, and keep destination bindings. Approval and
   runtime activation remain separate, explicit actions.
6. Treat historical requests, worker acknowledgements and scheduler execution as
   separate control-plane work. The external Python worker already supports bounded,
   resumable backfills; a GUI request still needs durable dispatch/acknowledgement.

These capabilities must be reported truthfully in the UI, with unavailable actions
disabled and explained until implemented. Do not turn mock data into apparent readiness.

## Integration and review

Use one writer per checkout. The clean HDL integration base used for the UI spike was
`e461f78c0cc3d87a7c052603df13a803616eb056`; the main `public-site-builder` checkout has
other work and different code. Re-read current files before integrating. Apply the
repository guard/checkpoint instructions and preserve other edits.

The stopped Claude spike contains four unintegrated files in the isolated checkout:
`src/components/views/analyticsSetup/{shared,SetupSection}.jsx` and
`src/lib/analyticsWorkspace/{client,model}.js`. They are only a starting point, not a
working screen or the required navigation structure. The proposed client endpoints and any capability labels must be
checked against the implemented server contract. No routes/navigation were integrated.

Review acceptance with Codex: selecting analytics leaves RPS unchanged; wrong-tenant
access fails; missing/ambiguous OPTs are explicit; invalid fact boundaries are rejected;
preview reflects the last edit; stale saves fail; copied rules preserve target bindings;
published, activated and caught-up states differ; prospective release makes no historical
scan; retries preserve revision identity; no credentials or clinical samples enter the
configuration history. Also check patient-profile versioning, factory modes using the same
converter, bounded document/table/MQL inspection, and that analytics queries never route
through the AQL-only adapter. Browser-check desktop/mobile and existing RPS flows.

Related guides: [HDL delivery](openehr-analytics-hdl-delivery.md),
[integration API](openehr-analytics-integration-api.md),
[rule language](openehr-analytics-rule-reference.md),
[maintenance](openehr-analytics-maintenance.md).
