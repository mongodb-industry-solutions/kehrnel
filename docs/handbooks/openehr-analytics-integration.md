# openEHR analytics integration handoff

Healthcare Data Lab · Kehrnel · Python integration

## 01 — Start here

This handbook explains how to integrate the `openehr.analytics` strategy with Healthcare Data Lab and an operational openEHR source. Use Kehrnel's existing functions for decoding, clinical grouping, conversions, projections and destination publication. Write the surrounding extraction and orchestration code; do not implement a second clinical transformation engine.

**Review baseline: 20 November 2026.** The Python library and HDL configuration lifecycle have been verified together on synthetic data. The HDL editor, draft, approval and developer-key export are implemented on `codex/hdl-analytics-integration` (reviewed commit `99d66613`). They are not present in the older primary HDL checkout examined in this review. The corrected Strategy Studio page alone does not deploy those services. Deploy a matching reviewed HDL build and Kehrnel package, then pass the environment acceptance steps below. Customer activation is still blocked until the environment connection has privileges on the proposed analytics database. This document is a development handoff, not a production acceptance certificate.

| Available in the library | Integration still required | Deployment qualification |
|---|---|---|
| Canonical and IBM conversion; exact rule compilation; typed conversions; facts, activity and traceability | Deploy the tested library and connect the operational source and separate destination | Authoritative source conventions, exact OPT coverage and clinical reconciliation |
| Transactional output replacement; bounded backfills; finite event-batch processing | Durable source capture, partition scheduling, quarantine/replay and worker acknowledgements | Indexes, sharding, Search readiness, throughput, fan-out, recovery and cost |
| HDL draft/review/release editor and approved-only configuration export; historical job planning | Serving application connection to the destination and governed patient feed | Billion-composition operation with the real workload |

Begin with the downloadable synthetic example kit. Then configure a separate analytics destination and a small, reviewed source scope. Keep the operational RPS/AQL environment in place. The gallery analytics application is the demonstration experience; Developer Workspace is for setup, ingestion, inspection and maintenance in the selected environment.

## 02 — Architecture and ownership

The initial scan and incoming events converge on the **same converter and writer**. Only their input delivery and checkpointing differ.

| Layer | Responsibility |
|---|---|
| Operational CDR | Authoritative versioned compositions, dictionary contents, source ordering and deletion semantics |
| Clinical configuration in HDL | Exact OPTs, selected blocks and fields, business meaning, subject/time policy, conversions and retention approval |
| Kehrnel Python library | Decode, validate, select the immutable rule, project documents, and publish a composition's output atomically |
| Integration service | Capture, extraction, disjoint job scheduling, pinned configuration distribution, retries, quarantine and reconciliation |
| Destination operations | Transactions, indexes, sharding, capacity, backups, serving readiness and retention operations |

A fact is one instance of a reviewed clinical block, not one scalar and not necessarily one archetype. The current output model holds the latest projected state of a composition. It does not retain every earlier composition version as another activity document.

Patient demographics and population tags come from a separate governed feed. The composition converter does not infer these attributes or automatically copy them into every fact.

## 03 — Reuse these functions

These are the integration entry points. Conversion rules run inside the projector; callers do not need to call low-level arithmetic or walk archetype paths themselves.

| Function or class | Import under `kehrnel.engine.domains.openehr.analytics` | When to use it |
|---|---|---|
| `RuleRevision.compile(value)` | Package root | Validate and identify one immutable template-rule revision |
| `RuleSet.compile(values)` | Package root | Compile retained rules once; check cross-template meaning, types, units and epochs |
| `compile_draft(payload, prior_rules)` | `authoring` | Apply allowed editor choices to a fresh exact-OPT proposal; preserve server-defined boundaries |
| `propose_from_opt(xml, epoch=..., effective_at=..., aliases=...)` | `default_mapping` | Generate broad clinical coverage for review; reuse a shared semantic alias registry |
| `finalize_proposal(proposal, exclude_field_ids=...)` | `default_mapping` | Finalize a simple reviewed selection; unresolved selected fields are rejected |
| `connect(environment, settings=config)` | `connections` | Open separately credentialed source and target clients and a destination store |
| `create_converter(environment, source, rules, source_profile)` | `connections` | Construct the correct canonical/IBM converter and load or reuse pinned dictionaries |
| `Converter.convert(document, accepted_at=..., rule_revision=..., deleted=...)` | Package root | Pure conversion of one version; returns a `Projection`, without database I/O |
| `Projection.documents()` | Returned object | Inspect `facts`, `activity`, `source_ref` and `state` in a preview |
| `MongoProjectionStore.prepare(rules)` | Package root | Create destination native indexes and register immutable rules, before workers start |
| `store.write(projection)` | Returned store | Transactionally replace one composition's output and update receipts/counters |
| `store.write_bounded(projections)` | Returned store | Publish bounded output batches using the same writer; no independent bulk-insert implementation |
| `Backfill(...)`, `run_backfill(source, store, converter, job, ...)` | Package root | Execute a bounded, pinned, resumable initial or historical partition |
| `process_events(events, store, converter, stream_id=...)` | `stream` | Process a finite ordered batch and acknowledge tokens after publication |
| `mongo_events(changes)` | `stream` | Adapt exact MongoDB change-stream post-images to the event contract |
| `store.upsert_patient(document)` | Returned store | Apply a separately sourced patient snapshot with an explicit BSON `snapshot.as_of` |

**Construct once per worker:** Mongo clients, pinned decoder and compiled rule set. **Call once per composition:** `converter.convert()`. Reuse these objects across a bounded partition or event batch. Do not make an HTTP request per composition in a billion-record baseline load.

## 04 — Install and run the synthetic walkthrough

Use Python 3.11 or later. Install the delivered, tested `kehrnel-core` wheel with the `mongo` extra. Preserve its SHA-256 digest, code revision and strategy manifest digest. A development package version such as `0.1.0` alone does not identify the interpreter precisely. Use the delivery manifest and SHA-256 inventory as the build identity; the strategy version is separate from the Python wheel version.

The following wheel filename is an example; use the filename and dependency constraints in your approved delivery:

```sh
python -m venv .venv
source .venv/bin/activate
python -m pip install -c constraints-python312-tested.txt '/path/to/delivery/kehrnel_core-0.1.0+analytics.20261120-py3-none-any.whl[mongo]'
python integration_walkthrough.py
```

The synthetic kit contains the walkthrough, an approved-for-example configuration and canonical composition, a worker integration example, this module's public operation schemas, and a file-integrity manifest. It does not contain a wheel, credentials or real patient records. Extract the kit into one directory before running it.

The walkthrough checks that systolic/diastolic pairs remain together, an identical retry is unchanged, a future rule removes a deselected field, historical execution pins the requested rule, TTL expiry is present, and 20 kPa converts to approximately 150.0123 mm[Hg]. It rejects an unsupported formula. It performs **zero database writes**.

## 05 — Separate connections from rules

Create a separate analytics environment and database; the proposed target name is `openehr_analytics`. Strategy Studio exposes the target database and stable source identifier before activation. After activation these identities are read-only; fact selection, conversions and retention belong in each template's Analytics tab. Internal counter partitions and transaction budgets remain integration settings.

HDL activation uses the selected environment's MongoDB connection. Its preflight requires `readWrite` and `dbAdmin` scoped to the analytics database; it does not need cluster-wide admin. Configure the tenant database permissions for the OPT catalog and configuration records as well. A developer API key does not grant MongoDB access. A permissions rejection happens before runtime activation; it must not be interpreted as initialized storage.

External workers can use distinct source and destination credentials even though HDL activation uses the environment connection. Source credentials are read-only. The destination needs reads, writes, collection creation and index creation on its analytics database, with replica-set or sharded transaction support. A successful ping does not prove these permissions.

Resolve secrets locally in each Python worker. Keep passwords and connection strings out of job payloads, and create Mongo clients and cursors inside the worker. This is an example secret-file shape, not a connection to a supplied system:

```text
ANALYTICS_SOURCE_URI=<resolve source read credential>
ANALYTICS_SOURCE_DATABASE=operational_cdr
ANALYTICS_SOURCE_COLLECTION=Compositions
ANALYTICS_TARGET_URI=<resolve destination credential>
ANALYTICS_TARGET_DATABASE=openehr_analytics
ANALYTICS_SOURCE_NAMESPACE=production-cdr
ANALYTICS_COLLECTION_PREFIX=analytics_
```

`ANALYTICS_SOURCE_NAMESPACE` is a stable logical source identity. It must match `config.source_namespace`. Destination prefix, counter partitions and transaction limits come from the reviewed configuration. Keep them consistent with the deployment inputs. The connection helper rejects a conflicting target database, source namespace or explicit collection prefix before constructing clients. It requires separate source and destination database names, even when those databases are on different clusters. An existing environment API key is not automatically a key for a newly created analytics environment.

Use `read_environment(path)` for the simple `ANALYTICS_*` file format, or construct the equivalent dictionary through the deployment secret provider. No secret belongs in an OPT, rule, approved release, browser request or general log.

## 06 — Source formats and dictionaries

Public strategy documentation describes canonical openEHR and cooperation with official source strategies such as RPS Dual. Organization-specific adapters are configured integrations, not public strategy dependencies. The private adapter profiles below apply only when that source is authorized and configured. Both supported source formats use the same downstream clinical projection logic. The IBM adapter reconstructs the canonical tree in memory; it does not write a second canonical database.

| Format/profile | Interpretation |
|---|---|
| `canonical` | Configure envelope field names and the canonical composition field; defaults include `canonicalJSON`, `template_name`, `composition_version` and `composition_date` |
| `rps_dual_full_chain_v1` | IBM/RPS nodes with aligned full ancestor-instance chains and explicit dictionary/shortcut snapshots |
| `ctti_ibm_legacy_v1` | Legacy `/` reversed paths, local scalar `li`, contiguous depth-first preorder, `ArchetypeCodes` and `CodedValues` rows, and packaged key shortcuts |

Choose the profile that actually matches the source. Do not guess code prefixes in the integration script, sort `cn`, flatten arrays before conversion, or repair parent relationships. Unknown codes, ambiguous parents and invalid ordering fail validation. The confirmed copied-composition metadata convention has a narrow, exact-OPT-bound policy: an OBSERVATION can retain copied COMPOSITION archetype_details when its own archetype_node_id and unique OPT path identify the expected observation, and the copied details match the composition exactly. The source is never repaired; evidence is retained in source_refs. Other contradictions remain rejected. This is an analytics compatibility policy, not a statement that the source is conformant openEHR.

Pin dictionaries once for a job/release. `pin-config` resolves a portable snapshot; it exports reference data, not credentials. Loading current dictionaries afresh on each retry can change the decoder digest and invalidate resume checks.

```sh
python -m kehrnel.engine.domains.openehr.analytics.cli \
  --env /secure/analytics.env --config approved-config.json \
  pin-config --output pinned-config.json
```

Use a new output filename; pinned outputs are not overwritten. Source extraction must preserve BSON IDs and versions. A string representation of a UUID is not the same BSON type as the source UUID.

## 07 — Configure facts from exact templates

Inventory source template names independently of the current rule list. Match the exact template/version and OPT digest, with an explicit approved source-UUID crosswalk if needed. A similar template label is not an automatic match.

| openEHR entry | Normal proposed fact block | Interpretation to retain |
|---|---|---|
| OBSERVATION | One recorded EVENT; a validated repeated CLUSTER may be finer | Time, subject, paired values and selected qualifiers; interval-event width/statistical meaning |
| EVALUATION | One ENTRY or validated repeated clinical block | Statement meaning, subject, status where selected and explicit time policy |
| ACTION | One ACTION instance or validated block | Performed action time and relevant instruction-state/careflow information |
| INSTRUCTION | One ACTIVITY instance where present | Planned details/timing; not evidence of performed care |
| ADMIN_ENTRY | One ENTRY or validated repeated block | Administrative meaning, identity and appropriate time |

The proposer may retain an INSTRUCTION entry-level block where the OPT has no ACTIVITY anchor; review what that block actually represents. A CLUSTER is a container, not a sixth ENTRY type. Protocol belongs to CARE_ENTRY. Parallel state and data histories are not paired automatically.

Start with all clinical ELEMENT definitions in the exact OPT. Field selection is inside proposed blocks; a checkbox must not turn any arbitrary node into a fact. Related subjects require a single protected identity binding. EHR-owner fallback is allowed only when the source subject passes the runtime guard. Do not invent fetus/newborn identifiers from labels.

```python
from pathlib import Path
from kehrnel.engine.domains.openehr.analytics.authoring import compile_draft

draft = compile_draft(
    {
        "opt_xml": Path("exact-template.opt").read_text(),
        "epoch": 2,
        "effective_at": "2027-01-01T00:00:00Z",
        "edits": {
            "exclude_field_ids": [],
            "disabled_anchors": [],
            "variables": {},
            "groups": {},
            "retention": {"mode": "retain"},
        },
    },
    prior_rules=approved_configuration["rules"],
)
candidate_rule = draft["rule"]
# Compilation is not clinical approval or publication.
```

`variables` changes labels/types/units/conversions for existing keys; `groups` changes supported subject/time/required-field policies for existing anchors. Unknown paths and arbitrary boundaries are rejected. Include retained rules so the compiler can preserve semantic aliases and reject incompatible key meanings, units or epochs. Unresolved selected fields must be resolved or explicitly excluded.

## 08 — Conversions, nulls and retention

Conversions are declared in rules and executed by `Converter.convert()`. They are not a separate dataframe-cleaning step. The supported unit formula is `target = source × scale + offset`, with positive finite scale and exact source/target units. Clinical dimensional correctness still requires curator approval.

In the editor's `variables` map, apply the following to an existing quantity key:

```json
{
  "type": "quantity",
  "unit": "mm[Hg]",
  "conversion_rules": {
    "unit_conversions": {
      "kPa": {"scale": 7.50061683, "offset": 0}
    }
  }
}
```

The compiler places the conversion under each applicable field binding's `conversions`; the canonical unit belongs to the business variable. Do not copy this pressure conversion to laboratory analytes or infer molar/mass conversions globally. Unlisted units are rejected.

Strict decimal parsing is an optional supported operator for a `DV_TEXT` source variant:

```json
{
  "text_numeric_conversion": {
    "kind": "strict_decimal",
    "decimal_separator": ",",
    "source_unit": "mm[Hg]",
    "on_non_numeric": "preserve"
  }
}
```

This accepts a complete numeric string such as `120,5`, not a narrative. With `preserve`, no number is fabricated; quality evidence is retained and the original text remains in the source. It does not promise another raw-text copy in the typed fact. `reject` rejects nonnumeric input. Required-field policies still apply.

Absent optional values are omitted. Explicit source null flavours remain evidence. Empty `quality` objects are omitted. General expressions, BMI, risk scores, inferred diagnoses and automatic terminology classification are not ingestion operators; do not add executable formulas to configuration.

```json
{"mode": "delete_facts", "clock": "clinical_time", "days": 1825}
```

Retention defaults to `{"mode":"retain"}`. The other allowed clock is `committed_time`; duration is 1–36500 elapsed days. 1825 days is not calendar-aware five years. TTL deletes facts asynchronously; it does not archive them, delete activity, decrement composition counts or modify the CDR. A retention change affects existing output only after explicit reprocessing.

## 09 — Preview and publish one composition

`create_converter()` selects the configured decoder and field mapping. Use the same call for canonical and IBM sources. A pinned IBM configuration prevents per-record dictionary reads.

```python
import json
from pathlib import Path
from kehrnel.engine.domains.openehr.analytics.connections import (
    read_environment, connect, create_converter,
)

config = json.loads(Path("pinned-config.json").read_text())
environment = read_environment("/secure/analytics.env")
source_client, target_client, source, store = connect(environment, settings=config)
try:
    converter = create_converter(
        environment, source, config["rules"], config["source"]
    )
    # source_document is one exact versioned source image, preserving BSON types.
    projection = converter.convert(
        source_document, accepted_at=stable_captured_event_time
    )
    preview = projection.documents()  # no I/O in conversion
    # Only the publishing path executes this line:
    receipt = store.write(projection)
finally:
    source_client.close()
    target_client.close()
```

The destination must have been prepared once before launching workers. Do not replace `store.write()` with independent inserts into facts/activity: its transaction, source-version checks, replacement semantics and rollup deltas are essential.

For a preview with no database connection, use the synthetic walkthrough or construct `Converter(RuleSet.compile(config["rules"]), source_namespace=...)` for canonical input. For an edited future rule, use `analytics_preview_draft` or explicitly pin the reviewed `rule_revision`; the ordinary active-rule preview does not demonstrate unsaved edits.

## 10 — Collections and counting

Collection names use the configured prefix, normally `analytics_`.

| Collection | What is stored |
|---|---|
| `facts` | One selected block instance; nested clinical variables, small query context and compact references |
| `activity` | One current composition, including owner/provider/template/time and selected composition metadata |
| `source_refs` | Shared source, rule and decoder provenance per composition |
| `patients` | Independently supplied patient snapshots |
| `rule_revisions` | Immutable exact-template definitions, business variables and interpretation rules |
| `projection_state` | Last source/rule version, status and output-count receipt |
| `activity_rollups` | Daily composition-count deltas by provider/template and fixed counter partition |
| `jobs` / `streams` | Backfill specifications/checkpoints/leases; incremental stream acknowledgements |
| `issues` | Processing diagnostics; not a complete quarantine-and-replay service |
| `model_binding` | Source namespace and immutable counter partition policy |

Shared paths live in the rule catalog. Patient demographics are not duplicated into every fact. Object-valued business fields remain objects; the model is not a growing universal table with one column per template field.

Activity counts compositions, not admissions, visits or measurements. Several compositions may describe one encounter. Encounter counts need reviewed identifiers and a separate definition. Receipt `fact_count` records generated output, not the live number of facts after TTL.

Native compound and TTL indexes are prepared by this package. Atlas Search, full-text query serving, vectors, dashboards and the gallery's search features are not automatically provisioned or connected to this destination. They require a separately qualified serving integration. Do not promise that an index demonstrated against gallery data exists on a newly activated target.

Patient snapshots are current snapshots, not a historical patient dimension. For an EHR owner, `patients._id` must exactly match the converter's `context.patient_id` (including its canonicalized source identifier); a display label is not an identity. The source namespace is fixed for this destination. A related subject can differ from the EHR owner. Do not attach the owner's demographics to a newborn measurement without an explicit subject policy.

```python
from datetime import datetime, timezone

store.upsert_patient({
    "_id": "synthetic-ehr-owner-001",  # exact identity also used by the composition feed
    "demographics": {"birth_date": datetime(1980, 5, 1, tzinfo=timezone.utc)},
    "conditions": [],
    "population": {"tags": ["synthetic-example"]},
    "snapshot": {"as_of": datetime(2026, 11, 20, tzinfo=timezone.utc)},
})
```

The helper replaces a newer snapshot, ignores stale input and rejects conflicting content at the same snapshot time. The organization owns the fields, provenance, clinical interpretation and removal policy. Historical demographic/condition queries need an explicit historical feed or dated evidence; the current snapshot alone cannot answer them.

Daily counters default to 64 deterministic partitions; sum `metrics.compositions` across them for the day. This distributes counter writes and is not MongoDB sharding. An existing target rejects a changed counter-partition policy; changing it requires a new target and rebuild.

## 11 — Initial load and historical partitions

1. Verify the exact templates, rules, source profile and pinned dictionaries for the approved scope.
2. Prepare the destination and verify native indexes and transaction support.
3. Start durable change capture before scanning; record boundary T0 and retain exact versioned post-images.
4. Plan disjoint exact-template and half-open BSON `_id` ranges, optionally bounded by source committed time.
5. Run bounded workers with stable job IDs, pinned rule/config/decoder identities and a stable accepted time.
6. Replay captured changes, including UUID inserts behind the scan cursor, and reconcile before cutover.

```python
from datetime import datetime, timezone
from kehrnel.engine.domains.openehr.analytics import Backfill, run_backfill

job = Backfill(
    job_id="template-A-window-001",  # retain this ID for retries
    template=exact_template_id,
    rule_revision=approved_rule_revision,
    accepted_at=stable_job_accepted_time,
    source_namespace=converter.namespace,
    committed_from=datetime(2026, 1, 1, tzinfo=timezone.utc),
    committed_until=datetime(2026, 2, 1, tzinfo=timezone.utc),
    batch_size=64,
)
result = run_backfill(source, store, converter, job, max_batches=10)
```

The variables in this example come from the approved job plan. The window is half-open. `max_batches` is a worker-yield boundary; rerun the same job to resume. For concurrent jobs in one time window also use disjoint `lower_id`/`upper_id` BSON bounds. Preserve UUID types through Extended JSON or native BSON values.

```sh
python -m kehrnel.engine.domains.openehr.analytics.cli \
  --env /secure/analytics.env --config pinned-config.json plan
python -m kehrnel.engine.domains.openehr.analytics.cli \
  --env /secure/analytics.env --config pinned-config.json prepare
python -m kehrnel.engine.domains.openehr.analytics.cli \
  --env /secure/analytics.env --config pinned-config.json \
  backfill --job partition-job.json --max-batches 10
```

The source operator owns source indexes. A template/ID scan normally needs a compound index on the configured template field and composition ID. Validate actual plans with `explain`; adding a time filter does not guarantee that index supports every ordering efficiently. Never run an unbounded full-source aggregation to discover workload shape during setup.

Call `process_partition()` from `python_worker.py` in each Python worker. Pass immutable configuration and dictionary job specifications; read source records incrementally within the worker. The same functions can run in a script, scheduled process or service. Choose scheduling and concurrency independently of the clinical transformation. The library batches output by count and BSON bytes; a composition too large for the configured limits stops for review, rather than publishing partial output.

## 12 — Incoming events and deletions

```python
from kehrnel.engine.domains.openehr.analytics.stream import process_events

result = process_events(
    [{
        "token": durable_token,
        "document": exact_versioned_document,
        "accepted_at": stable_event_time,
        "deleted": False,
    }],
    store, converter,
    stream_id="compositions-partition-0001",
)
```

Route all versions of a composition to one ordered partition. Keep the stream ID stable across restarts. Resume after the acknowledged token in the destination stream state. Pass finite batches: an unbounded blocking iterator can outlive a lease while waiting for another event.

For MongoDB source capture, use exact post-images with `full_document="required"` and source-operator-enabled update post-images. `mongo_events()` uses `clusterTime` as the stable accepted time. Do not substitute `updateLookup`, which can return a later document version. A resume token alone is not durable event storage and can expire with source history.

Hard deletes require a separately defined versioned tombstone with the required envelope fields and a newer ordered source version. A delete event's `_id` alone is insufficient. Invalidations and expired history require explicit reconciliation/rebaseline.

Publication and stream acknowledgement are separate steps. A crash after the destination transaction but before token acknowledgement causes a replay; the writer recognizes unchanged output. This is replay-safe publication, not a distributed exactly-once transaction across source, transport and destination.

## 13 — Change rules without losing history

| Identity | Meaning |
|---|---|
| Source version | A new/corrected composition version |
| Exact template + OPT digest | Source structure used by a rule |
| Rule epoch + digest | Immutable transformation revision for one template |
| Rule-set/configuration digest | The rules loaded by a converter/job |
| Decoder digest | Encoding profile and pinned dictionaries |
| `schema_version` | Output contract; current interpreter supports version 1 |
| Wheel/manifest digest | Exact interpreter code delivered |

**Forward-only:** add a higher epoch with a later `effective_at`, retaining earlier rules for replay. Rule choice uses the source event's stable `accepted_at`, not polling time, retry time or observation date. A later correction to an old clinical record can therefore use the new rule.

**Historical:** pin the approved revision in a new immutable backfill plan for exact templates and explicit bounds. Activation alone does not scan history. Current date selectors use source committed time; clinical-date selection is a separate implementation requirement. Reprocessing replaces earlier output, including removal of deselected fields or facts.

**New template/version:** require its exact OPT and review rule coverage. Structurally valid unmapped input produces activity with `needs_rules`; invalid source metadata still fails. Do not replace a missing rule with a similarly named template.

**Meaning/type/unit change:** validate all retained rules. A new business key and query migration may be required; incompatible meanings cannot share a key merely because the displayed label is unchanged.

**Rollback:** publish old logic at a new higher epoch and explicitly reprocess. Restoring an old activation does not undo data. The writer prevents older rule epochs overwriting newer output.

**Source/rule race:** when a newer source version arrives with an older rule than one already applied by a backfill, the writer rejects opposing advancement. The supervisor must retain the event, obtain the appropriate newer rule/source image and reconcile; the helper does not resolve this race automatically.

## 14 — Healthcare Data Lab API integration

Use an environment-scoped developer key for configuration reads. Create it through Environment Settings and verify its environment with `GET /me`. It is neither a MongoDB credential nor a Kehrnel administrative key.

```http
Authorization: Bearer <HDL integration API key>
```

Example base URL: `https://data-lab.mongodb-industry-solutions.com/api/integrations/v1`. Verify these routes on the agreed deployed build; their presence in source control does not establish availability at that host. OpenAPI version 1.5.0 describes the analytics release contract separately from RPS configuration exports. All analytics configuration routes below use `/strategies/openehr.analytics/configuration`.

| Request | Result |
|---|---|
| `GET /me`, `GET /strategies` | Confirm the key environment and linked strategy |
| `GET /templates?configuredOnly=false` | Exact OPT inventory; this is not the fact-rule bundle |
| `GET /strategies/openehr.analytics/configuration?view=manifest` | Approved release summaries, sequence, bundle digest; supports ETag |
| `GET /strategies/openehr.analytics/configuration?view=bundle` | `hdl.analytics.release-bundle/v1`: all approved compiled rules, including older and scheduled epochs |
| `GET /strategies/openehr.analytics/configuration?view=history&unitId=template:<id>` | Immutable per-template releases, `limit` 1–200 and `afterSequence`; follow `nextSequence` |
| `GET /strategies/openehr.analytics/configuration?view=history&unitId=template:<id>&atRevision=<revision>` | One retained release selected by release ID or rule revision |
| `POST /strategies/openehr.analytics/configuration/delta` | Supply `{ "previous": <last successfully applied full bundle> }`; receive changes and the complete current bundle |

URL-encode identifiers. Analytics bundles do not accept `includeDictionaries`: decoder dictionaries are pinned separately from the source. Legacy `/templates/{id}/analytics` field selection is not a complete fact rule. Only approved releases appear in this API; saving a draft never changes its bundle. `latestReleases` means latest approval, not currently effective rule. Preserve all `bundle.rules` and let Kehrnel select by the event's stable accepted time.

The downloadable kit includes `approved_configuration.py`. It downloads through HTTPS without following redirects, checks the expected environment, contract and each immutable rule digest with Kehrnel, and merges the rules into a deployment configuration supplied by the integrator. It records the SHA-256 of the exact response bytes. That transport receipt is distinct from HDL's canonical bundle digest; the example does not reinterpret HDL's JavaScript canonicalisation or claim that a digest is an approval signature. HTTPS and the scoped API key authenticate the source. Keep the raw response for the next delta request.

```sh
export HDL_INTEGRATION_KEY='<resolve from your secret store>'
python approved_configuration.py \
  --base-url https://data-lab.mongodb-industry-solutions.com/api/integrations/v1 \
  --environment-id '<analytics-environment-id>' \
  --deployment deployment-config.json \
  --output candidate-config.json --bundle downloaded-bundle.json
```

Both output filenames must be new. They contain configuration, not connection credentials. Validate the complete candidate, pin IBM dictionaries, prepare the target and install the converter at a worker boundary. The helper does not activate, acknowledge deployment or start processing. Do not replace your applied baseline merely because a download succeeded.

Daily polling is acceptable only with a scheduled future activation boundary and freshness policy. Download, verify, retain, compile and register a complete approved candidate. Swap converters at batch boundaries, keep old versions for replay, and acknowledge loaded/active separately. Polling the same release must not launch another backfill.

| Response | Action |
|---|---|
| 304 | Keep cached content; check revision headers |
| 401 / 403 | Resolve key expiry, revocation or scope; no administrative-key bypass |
| 404 / 409 | Distinguish missing asset, exact-template ambiguity and revision race |
| 422 | Review unsupported export or incompatible configuration |
| 423 | Honor the environment pause |
| 429 / 503 | Respect `Retry-After` and bounded backoff; enforce the agreed freshness boundary |

Read keys cannot save drafts, approve releases, activate strategies, start jobs or acknowledge workers. These need separately authorized user/operational services. Current-only exports are not sufficient to reproduce historical compiled execution: retain approved OPTs, rules, dictionaries and code artifacts.

## 15 — Rule-authoring and operational APIs

HDL's server can call the implemented stateless Kehrnel authoring route before activation:

```http
POST /v1/environments/{envId}/authoring/openehr.analytics/{op}
X-API-Key: <server-side authorized administrative key>
Content-Type: application/json
```

```json
{
  "config": {"rules": []},
  "payload": {
    "opt_xml": "<exact OPT XML supplied by the server>",
    "epoch": 1,
    "effective_at": "2027-01-01T00:00:00Z",
    "edits": {"retention": {"mode": "retain"}}
  }
}
```

This example shape applies to `analytics_validate_draft`; use complete retained rules in practice and complete source/deployment configuration for preview. The route authenticates administrative and environment access, bounds requests to 25 MiB, and performs no source or destination writes. Unsupported draft input returns 422. The root-path alias also exists.

| Operation | Purpose |
|---|---|
| `analytics_default_mapping` | Exact-OPT proposal; optional shared aliases; no approval |
| `analytics_validate_draft` | Compile permitted edits against the fresh proposal and retained rules; optional `proposal_revision` detects stale proposals |
| `analytics_preview_draft` | Above plus one `document` and `accepted_at`; previews the exact candidate rule, including future revisions |
| `analytics_review_draft` | Validate the four supplied review topics against the exact draft and sample preview; return a review receipt |
| `analytics_validate_configuration` | `payload.config` holds the complete configuration; returns its digest and destination/native-index plan without applying it |
| `analytics_reprocessing_plan` | Exact template, pinned revision, stable job ID/accepted time and committed-time bounds; returns `submitted:false` |

An active strategy uses `POST /v1/environments/{envId}/extensions/openehr.analytics/{op}` with the operation payload directly. The existing HDL operation proxy wraps it as `{ "payload": {...} }`.

| Active operation | Use |
|---|---|
| `analytics_rules` | Read configured immutable rules |
| `analytics_coverage` | Bounded `needs_rules` page; `after`, `template`, `limit` up to 100 |
| `analytics_jobs` | Bounded worker-status page; optional template/status filters |
| `analytics_preview` | Inspect output from the active configuration |
| `analytics_ingest` | Publish one source version; not an editor-preview action |

Use ordinary Kehrnel discovery, activation and plan/apply APIs for runtime management. Do not auto-activate a different strategy to make a rule preview work. Native-index creation and Search readiness are separate; a saved activation record alone does not prove initialization succeeded.

## 16 — Developer Workspace scope

Developer Workspace reuses the existing openEHR menus, with strategy-specific behavior. Select the analytics binding explicitly; the openEHR domain alone cannot distinguish it from RPS Dual. An optional setup checklist links these shared screens.

| Existing location | Analytics responsibility |
|---|---|
| Environments and Data Strategy Studio | Source/target connections, OPT-catalog binding, strategy configuration, validation and activation plan |
| Data Models → Data Model Catalog → template Analytics tab | Same OPT catalog and previews; proposed fact blocks, fields, conversions, protected time/subject dependencies, retention and candidate preview |
| Data Models → Business variables | Business names, typed value shapes, feeding templates, explicit reuse and approval by exact rule revision |
| Environments → Integration API Keys | Existing scoped read keys; approved release bundles, history and retained-baseline deltas |
| API & Sandbox | Integration API documentation, Python examples and this handbook |

The editor loads the saved draft automatically. Choose blocks/fields and conversions, set the effective UTC time, validate, preview one pasted/uploaded canonical composition, record the four review topics, save the reviewed draft, and approve it with a reason. Review checks one sample's coverage; it is not formal conformance certification. Samples are request-scoped and not stored with the draft. Editing invalidates evidence. Reloading an unchanged reviewed draft restores the ability to approve without retaining the sample; the server re-compiles and verifies the stored evidence before publication.

`GET /api/environments/{envId}/analytics/templates/{dataModelId}/draft` loads the current draft. `PUT` to that route uses an `expectedRevision` for optimistic concurrency and returns 409 on a stale save. `POST .../release` accepts only the saved `draftRevision` and an approval `reason`. These routes use the signed-in developer session, not the read-only integration key. Only the environment owner or team admin approves. An approved revision is immutable; Start new revision keeps the selected fields while requiring a new preview/review. Approval, effective time, runtime installation and historical replay remain separate.

The platform stores `analytics_rule_drafts`, `analytics_rule_reviews`, `analytics_rule_releases` and `analytics_rule_release_heads` in the tenant database. These hold configuration and review evidence, not patient samples. Release publication requires MongoDB transactions. An unsupported standalone deployment fails explicitly.

The agreed workspace scope stops here. The gallery remains the data explorer, query and dashboard demonstration. Patient upsert exists in the Python library; a generic patient-feed designer, source sample browser, new workbench, production worker console and cross-environment rule promotion UI are not included in this handoff. Integrators configure the governed patient feed and use the batch/event functions described here. Configuration differences are available through the approved-release delta API; copying a rule to another environment must still preserve that environment's own connection and require its own review.

**Current configuration-delivery boundary:** HDL stores releases separately, but the current manifest, bundle, history and delta handlers load the retained release snapshot. The bundle contains every approved epoch; delta requires the previous full bundle and its POST body is limited to 25 MiB. The example downloader has a 64 MiB response cap. History's paged response does not yet make the backing snapshot read bounded. This is suitable for a measured pilot configuration set, not a demonstrated 3,000-template distribution service. Measure bundle size and generation time before widening coverage. Per-template immutable downloads, server-side filtered history and incremental assembly are a separate improvement; they are not implemented by the present full-bundle API.

## 17 — Failure handling and observability

Current worker helpers stop on conversion errors. A production supervisor must add durable quarantine and controlled replay before it can continue unattended. Never catch an exception, log it and acknowledge the event as completed.

Keep a durable failure record with source namespace, composition/version, fingerprint, exact template, rule/decoder revision, stream token or job position, and a secure replay reference. Avoid copying clinical payloads into general logs. Define whether a previous projection remains visible and how stale output is identified.

| Situation | Required response |
|---|---|
| Missing OPT/rules | Keep a visible coverage gap; no guessed template substitution |
| Contradictory source metadata or unknown code | Hold evidence and resolve the source convention; no silent repair |
| Repeated/related-subject ambiguity | Review fact block/identity rules and preview the resolved cases |
| Identical retry | Reuse the same version, event time, rule and token; the writer prevents duplicate output |
| Changed content at the same source version | Reject and investigate; do not overwrite by arrival order |
| Lost lease or crash after write | Resume from acknowledged state; replay the potentially published record |
| Expired capture history | Reconcile/rebaseline; do not claim gap-free ingestion |
| Missed rule release | Pause affected processing before its activation boundary under the agreed policy |
| Source/rule race | Retain and reconcile under an appropriate newer rule; no discard |
| TTL removed needed facts | Rebuild under an approved rule if authoritative source remains available |

Monitor captured versus acknowledged positions, capture-retention horizon, approved/loaded/active releases, per-template coverage, rejected records, zero-fact outcomes, transaction size/duration, write failures, leases, counter contention, destination growth and native/Search readiness. A rejected composition is not a successful zero-fact composition.

## 18 — Acceptance and remaining work

Before unattended ingestion, demonstrate all of the following with approved fixtures and a bounded real-source scope:

- Exact OPT coverage and semantic review of all supported source templates, including unsupported cases explicitly held.
- Initial scan plus replay, a late UUID insert behind the cursor, correction, identical retry, crash recovery and a versioned deletion.
- BP pairing and repeated-container correlation; related subjects; event/interval time and selected protocol interpretation.
- Conversion correctness, unlisted units, null flavours, missing protected fields and retention expiry.
- Exact rule-time boundary, delayed events, missed polling, new template version, rollback and dictionary revision changes.
- Source/rule race resolution, durable quarantine and replay, backup restoration and reconciliation.
- Activity-count agreement with a defined composition-count source scope; clinical values checked, not merely worker success counts.
- Environment access, developer-key restrictions, stale draft rejection and no credential leakage in releases/logs.

**Configuration implementation verified, deployment still required:** draft loading/saving, conflict handling, sample preview and review, approval with a reason, immutable release history, approved-only configuration delivery and its changes. These tests apply to the integration branch and the delivered runtime. The older primary HDL checkout lacks the editor/release/API routes. The delivery folder supplies a tested wheel, SHA-256 inventory and synthetic examples. Deploy the matching code and pass the tenant/API-key rehearsal before customer use.

**Integration and pilot work:** durable source capture, worker deployment/acknowledgements, quarantine and replay, patient-feed wiring, authoritative source reconciliation, source mapping gaps, recovery exercises, security deployment review and large-volume testing. These are explicit implementation/deployment responsibilities; a successful local test does not certify billion-composition scale.

**Work required by the integration deployment:** durable capture/spool, partition scheduler, quarantine/replay supervision, secrets, operational monitoring, cutover and reconciliation.

**Volume validation follows correctness:** measure real composition distributions, fact fan-out, BSON sizes, source/target throughput, skew, sharding, transaction behavior, Search partition/index growth, retention and cost. Do not infer savings or a universal row-count limit from synthetic data. The strategy is a foundation for the pilot, not a claim of validated billion-record throughput.

Keep the wheel, source/configuration manifests, exact OPT and dictionary artifacts, preview evidence, approvals, input boundaries, checkpoints and reconciliation reports together under agreed access and retention controls.


## 19 — First integration rehearsal

Run this sequence first with the synthetic kit, then repeat it on a small approved real-source scope. Each gate has observable evidence; do not use the final green UI state as the only acceptance test.

| Step | Action and owner | Evidence before continuing |
|---|---|---|
| 1. Freeze the builds | Platform owner deploys the HDL integration build and the delivered Kehrnel package | Build revisions, wheel SHA-256, current manifest and available OpenAPI routes recorded |
| 2. Connect and activate | Platform owner creates the analytics environment, supplies authorized connectivity and reviews its target/source identity | Explicit analytics binding, initialized native indexes and no permission error; operational RPS environment remains in place |
| 3. Feed exact OPTs | Curator uploads the exact template/version to that environment's Data Model Catalog | Template identity and source digest; missing/ambiguous templates listed rather than substituted |
| 4. Author one rule | Curator selects proposed fact blocks and their fields, retains protected subject/time fields, declares supported conversions/retention | Validate succeeds; exceptions and exclusions explained; no arbitrary node promoted to a fact |
| 5. Preview and review | Curator uploads one authorized canonical sample, checks facts/activity/source reference and acknowledges the required review topics | Exact draft/sample review receipt; any later edit invalidates it. This does not validate a private source decoder |
| 6. Save and approve | Curator saves the reviewed draft; owner/admin approves with a reason | Immutable release ID, epoch, effective time and rule digest; a stale save/review is rejected |
| 7. Download and prepare | Integrator verifies `/me`, downloads the approved bundle, merges it into the deployment configuration and pins the source profile | All approved epochs retained; namespace/target agree; complete candidate compiles; target native indexes prepared |
| 8. Convert one source record | Integrator uses the real source adapter and existing converter/writer | Values, repeated instances, clinical subject/time, activity and source reference reconciled against the authoritative source; an identical retry changes no counts |
| 9. Rehearse the initial load | Integrator starts capture, runs one bounded template partition and replays the captured interval | Stable job/cursor, no missing late insert/correction, no duplicate facts or composition count |
| 10. Rehearse maintenance | Curator releases epoch 2; integrator installs it and tests an explicit historical job separately | Old and scheduled rules coexist; delayed events choose correctly; field removal and rollback/replay reconcile |

Use `deployment.example.json` as a canonical deployment skeleton, not as approved clinical rules. `approved_configuration.py` replaces its empty rule list with verified approved rules. Put connection credentials in the separate worker secret configuration. `python_worker.py` provides functions for a batch of job specifications and for a single composition; call them from your Python process or service.

**Stop conditions:** missing routes, no target privileges, no approved rule, incompatible OPT, uncovered clinical structures, unsupported source ordering, changed dictionary digest on resume, or a failed correctness reconciliation. Resolve the relevant prerequisite; do not bypass the compiler or publish partial facts.

## 20 — Deployment checklist and handoff boundaries

The receiving team should be able to answer the following without reading this conversation.

| Deliverable | Supplied by this handoff | Team action |
|---|---|---|
| Clinical transformation | Existing Python decoder, rule compiler, converter, transactional writer and native-index plan | Install the exact reviewed wheel; call these functions rather than reimplementing the clinical transformation |
| Authoring and approval | HDL integration-branch editor, persistent drafts, stored review evidence and immutable approval | Deploy the matching HDL build, configure roles and rehearse in the actual tenant |
| Machine configuration reads | Environment-key manifest, full bundle, history and baseline delta | Create the correct environment key; retain downloaded versus successfully installed baselines separately |
| Batch and events | Bounded backfill and finite ordered event-batch helpers | Supply capture/spool, partition schedule, freshness gates, secrets, monitoring and durable quarantine/replay |
| Patients | Version-ordered snapshot upsert | Define and wire the demographic/condition/tag feed and exact patient identity policy |
| Query serving | Analytical collections and native indexes | Connect the desired workbench/dashboard and provision any Search/vector services separately |
| Validation | Synthetic unit and local replica-set rehearsals with recorded results | Reconcile a real approved scope, exercise recovery, then measure volume and cost |

The release bundle is not a full deployment package: it supplies rules, not connection secrets, a pinned private dictionary, a worker deployment, Search indexes or an installed-state acknowledgement. Store an installation receipt in the integration platform with environment, approved bundle digest, wheel digest, complete configuration digest, decoder digest, loaded template scope, activation time and worker identity. HDL deliberately returns `appliedState: unknown`; there is no supplied worker-acknowledgement API to call.

The source adapter and rule mappings must be requalified independently. A canonical UI preview can prove clinical grouping for that sample while the private decoder has never been exercised. Retention is asynchronous fact deletion, not archival. Full source history, historical patient dimensions, causal inference, AQL compilation, unbounded cross-patient scans and billion-composition throughput are not certified by this handoff.

**Recommended stopping point:** complete the real-tenant deployment and the bounded correctness rehearsal, then pilot volume. Do not add a second analytics demo or a production operations console to Developer Workspace to complete this integration.
