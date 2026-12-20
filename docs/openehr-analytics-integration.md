# openEHR analytics: integration and operating guide

**Status, 20 November 2026:** use the handbook as the authoritative end-to-end procedure. The configuration workflow exists in the HDL integration branch; the older primary checkout does not have its routes. Local verification is separate from deployment acceptance.

**Distributable edition:** [Open the standalone HTML handbook](handbooks/openehr-analytics-integration.html). It includes the callable Python function reference, authoring APIs, lifecycle instructions and a downloadable synthetic example kit.


**Review date: 18 November 2026. Status: the ingestion library is implemented; the
complete autonomous service and Healthcare Data Lab release workflow are not.**
This guide distinguishes callable functionality from work still to deliver. It is
based on the current Kehrnel and Healthcare Data Lab checkouts, not a certification
of their deployed versions. No customer publication or configuration activation was
performed for this review.

Related documents:

- [Existing HDL developer API and clinical-strategy extension](openehr-analytics-integration-api.md)
- [Maintenance and release runbook](openehr-analytics-maintenance.md)
- [Rule language and clinical configuration](openehr-analytics-rule-reference.md)
- [Healthcare Data Lab implementation plan](openehr-analytics-hdl-delivery.md)
- [Strategy lifecycle and connection reference](openehr-analytics-strategy.md)
- [Default field proposals](openehr-analytics-defaults.md)

## 1. Responsibilities and architecture

| Component / owner | Responsibility |
|---|---|
| IBM / source operator | Authoritative versioned compositions, dictionary definitions, ordering guarantees, source indexes, change capture and deletion semantics; resolve contradictory source metadata |
| Clinical/data curator in HDL | Exact OPTs, business names, fact boundaries, subject/time policies, conversions, retention and approval of historical scope |
| Kehrnel library | Decode, validate, apply an immutable configuration, produce facts/activity/traceability and atomically replace a composition's outputs |
| Python integration service | Source extraction and durable capture, worker scheduling, pinned configuration distribution, retries, quarantine, reconciliation and operations |
| HDL application | Authoring, draft/review/approval and approved configuration delivery are implemented in the integration branch; deploy that build. Worker supervision remains external |
| Analytics destination operator | Replica-set/sharded transaction support, capacity, sharding and serving indexes, backups and retention operations |

```mermaid
flowchart LR
  OPT[Exact OPTs in Healthcare Data Lab] --> Rules[Reviewed immutable template rules]
  Rules --> Release[Approved configuration release]
  Release --> Worker[The integration team Python workers using Kehrnel]
  CDR[IBM operational CDR] --> Batch[Partitioned initial scan]
  CDR --> Capture[Durable capture of new versions]
  Batch --> Worker
  Capture --> Worker
  Worker --> Output[Facts + activity + source references + receipts]
  Worker --> Counts[Composition-count rollups]
  Patient[Separate patient metadata feed] --> Patients[Patient snapshots]
  Output --> Query[Analytics workbench and dashboards]
  Patients --> Query
```

The release service, capture supervisor and exception management in this diagram
are required integration components, not services already supplied by this pack.
The operational `openehr.rps_dual_ibm` activation remains unchanged. Activate
`openehr.analytics` in a separate environment and analytics database. The current
model holds the latest projected state of each composition, not all its historical
versions. Activity counts compositions; it does not equate compositions with admissions.

## 2. What exists now

| Capability | Current status / entry point |
|---|---|
| Canonical and IBM conversion | Implemented: `Converter.convert()`; CTTI legacy and full-chain RPS source profiles |
| OPT-to-default rules | Implemented: `propose_from_opt()` and `finalize_proposal()`; proposals require clinical review |
| Exact field selection, grouping, subject/time checks | Implemented in rule compilation and projection |
| Unit conversion / strict numeric text parsing | Implemented; general formulas and derived clinical classifications are not |
| Atomic destination replacement and retry protection | Implemented: `MongoProjectionStore.write()` / `write_bounded()` |
| Initial migration and historical reprocessing | Implemented resumable bounded `run_backfill()`; external partition planner/scheduler required |
| Incremental input | Implemented finite-batch `process_events()` and `mongo_events()` adapter; continuously running capture/supervision is external |
| Rule revisions and activation times | Implemented immutable revisions, per-template epochs and selection by stable event time |
| Existing configuration APIs | The reviewed HDL integration branch adds approved analytics release bundles, retained history and deltas using environment-scoped keys. Deploy that build; worker acknowledgements remain external |
| Invalid-record isolation | Current workers stop on conversion errors; durable quarantine-and-continue/replay must be implemented before unattended migration |
| Atlas Search / vectors / query UI | Not provisioned by this ingestion strategy. The independent lab demonstrates serving features; its connection to these production collections requires separate implementation |

The real-source review tested 8,176 compositions under ten exact default proposals:
6,892 conversions produced 27,074 facts. There were 1,144 source-metadata rejections
and 140 related-subject rejections. This is a sampled conversion check, not a source
repair policy, complete template coverage or a billion-record performance result.
The later source-wide review sampled 5,634 compositions across 261 exact template
names using the expanded catalog: 2,339 converted to 27,155 facts, 1,607 were rejected
and 1,688 needed rules. The two reviews are different overlapping samples, not
cumulative totals. The [coverage audit](validation/openehr-template-coverage-2026-11-18.md)
distinguishes 73 executable default drafts, missing OPTs and unresolved mappings.

A later, narrow [source compatibility policy](openehr-analytics-source-compatibility.md)
handles OPT-verified OBSERVATIONs with copied COMPOSITION metadata. It does not
change the historical audit counts above, repair the source, resolve unrelated
subject mappings or automatically update retained rules. The linked guide covers
new epochs, preview evidence and explicit reprocessing.

## 3. Integration setup and initial load

1. **Pin the delivered code.** Build/install an approved wheel from a tested commit
   with `kehrnel-core[mongo]`; retain the wheel digest and strategy manifest digest.
   Version `0.1.0` alone is insufficient to identify a moving development checkout.
2. **Separate credentials and rules.** Resolve source and destination credentials
   in each Python worker through the deployment secret provider. Source access is read-only.
   Use the `ANALYTICS_*` settings described in the strategy guide. Create Mongo clients in the worker and keep connection strings and passwords
   outside job configuration.
3. **Review the source contract.** For CTTI choose `ctti_ibm_legacy_v1`. It uses
   `/` reversed paths, scalar local `li`, contiguous preorder and the `ArchetypeCodes`
   / `CodedValues` dictionaries. Do not reorder `cn`, rewrite codes, or invent parent
   relationships in integration code. The library reconstructs canonical data in memory.
4. **Inventory templates independently of rules.** Use bounded samples plus indexed
   enumeration of exact template names. A known configuration list is not a source
   inventory. Match the internal OPT template identifier and version; retain OPT
   digest and any approved source UUID crosswalk. Do not substitute a similar label
   or a different version automatically.
5. **Approve rules and pin dictionaries.** Put the finalized rule documents in
   `config.rules`, retaining the revisions needed by event replay. `pin-config`
   resolves the IBM dictionaries once and produces a portable snapshot. Every worker
   in a job must use the same snapshot. Loading live dictionaries afresh on each
   retry can change the decoder revision and makes a pinned job non-resumable.
6. **Prepare and verify the destination.** `prepare` creates native indexes and
   rule records. Confirm successful completion; a generic activation may return an
   initialization warning even if the activation record was saved. Transactions are
   mandatory. Destination collection names use `analytics_` by default.
7. **Begin durable source change capture before scanning.** Record a source boundary
   T0 and retain exact versioned post-images until the baseline scan and replay
   finish. A resume token alone is not durable event storage and cannot outlive source
   change-history retention. The integration team must provide the capture/spool service.
8. **Plan disjoint jobs.** Prefer an exact template and half-open BSON `_id` ranges
   per job. Use stable job IDs, a pinned rule revision, namespace and accepted time.
   Optional committed-time bounds are half-open too. Choose indexes after `explain`:
   the library's template/ID scanner normally needs `{template:1, _id:1}`. The
   template/date index used by sampling does not automatically satisfy that scan.
   The source operator creates any necessary indexes; Kehrnel does not create them.
9. **Run workers.** Construct one converter and Mongo clients per worker. Reuse
   `run_backfill`; it limits records and BSON output bytes and checkpoints after
   acknowledgement. Start with bounded concurrency and tune from measured source
   load, output fan-out, transaction duration and shard targeting.
10. **Replay captured changes and reconcile.** Do not infer insertion time from UUID
    order. Inserts behind the scan cursor, updates and deletes must come from replay.
    Compare receipts against the bounded source manifest/capture boundary, verify
    field values/units, activity counts and zero-fact outcomes. Resolve or explicitly
    account for every held record before declaring the scope complete.
11. **Switch to ongoing consumption.** Keep the capture mechanism running through
    cutover. Record the acknowledged position, active release and lag. The same
    converter and destination writer handle new compositions and corrections.

Commands below are real CLI commands. Paths and credentials are deployment inputs:

```sh
python -m kehrnel.engine.domains.openehr.analytics.cli --env /secure/analytics.env \
  --config approved-config.json pin-config --output pinned-config.json
python -m kehrnel.engine.domains.openehr.analytics.cli --env /secure/analytics.env \
  --config pinned-config.json plan
python -m kehrnel.engine.domains.openehr.analytics.cli --env /secure/analytics.env \
  --config pinned-config.json prepare
python -m kehrnel.engine.domains.openehr.analytics.cli --env /secure/analytics.env \
  --config pinned-config.json backfill --job partition-job.json --max-batches 10
```

`--max-batches` is an optional worker-yield boundary. Rerun the same immutable job
to resume. See [Python worker example](../examples/openehr_analytics/python_worker.py).
Do not use `collect()` to bring the clinical dataset to the driver. Job JSON must
preserve BSON UUID bounds (Extended JSON with standard UUID representation); plain
printed UUID strings compare as a different BSON type. Native UUID objects are
appropriate when constructing `Backfill` directly in Python.

## 4. Every new event

The implemented finite-batch contract is:

```python
from kehrnel.engine.domains.openehr.analytics.stream import process_events

# exact_document, durable_token and stable_event_time come from durable capture.
# converter and store were constructed once using the acknowledged release.
result = process_events(
    [{"token": durable_token, "document": exact_document,
      "accepted_at": stable_event_time, "deleted": False}],
    store, converter, stream_id="ctti-compositions-partition-0001",
)
```

The supervisor reads `analytics_streams` for the acknowledged token and opens the
source after that token. Deliver finite ordered batches: a blocking unbounded
iterator can wait longer than the lease. Route all versions of a composition to
one ordered partition. A stream ID identifies a stable ordered input partition,
not a new random ID on every retry.

For direct MongoDB capture use `full_document="required"` and operator-enabled
update post-images. `mongo_events()` uses `clusterTime` as the stable accepted time.
Do not use `updateLookup`, which may return a later version. Inserts/replacements
carry their exact images. Hard deletes need a separately defined versioned tombstone
including the required envelope fields and a newer ordered source version. An `_id`
from a MongoDB delete event alone is insufficient. Invalidations and expired resume
tokens need supervisor intervention/reconciliation; they are not silently skipped.

Publication atomically replaces the composition's facts, activity, source reference,
state receipt and rollup deltas. The stream token is acknowledged afterwards. A
crash between those operations causes replay, which the destination treats as
unchanged. This is replay-safe publication, not a distributed exactly-once transaction
across the source, transport and destination.

The writer rejects changed content at the same source version and rejects opposing
advancement of source and rule epochs. If a new source version meets an older rule
while a backfill has already applied a newer rule, the supervisor must reread and
schedule a reconciliation under the appropriate newer rule. The current event helper
does not resolve that situation itself.

## 5. Configuration changes and historical data

Keep these versions separate:

| Identity | Meaning |
|---|---|
| Source composition version | IBM/openEHR record correction; supported versions are positive linear versions |
| Exact template identifier + OPT digest | Clinical structure used by the mapping |
| Rule epoch + rule digest | Immutable clinical transformation revision for one template |
| Rule-set / configuration release digest | Snapshot distributed to workers |
| Decoder revision | Dictionary contents and decoding profile |
| `schema_version` | Physical projection contract; current interpreter supports `1` |
| Code/wheel + manifest digest | Actual interpreter implementation |

**Prospective change:** publish a new increasing epoch with a future `effective_at`.
Old events retain their original stable `accepted_at`; retries must not use `now()`.
Carry the earlier revisions needed for replay. “Prospective” means new incoming
versions/events, including later corrections of old compositions; it does not mean
only compositions with a recent clinical date.

**Historical change:** create explicit new backfill jobs for the affected exact
template, approved revision and optional committed-time/ID scope. This replaces
prior outputs, including removal of deselected fields and facts. Activating a rule
alone never launches a scan. The current job's date filter is **source committed
time**, not clinical event time; clinical-time selection needs a separately approved
selection implementation.

**New template/version:** require its exact OPT or explicit approved mapping; generate
and review defaults, then activate and backfill that version. A valid unmapped source
currently produces activity plus `needs_rules`, not guessed facts. A contradictory
source still fails before that outcome. An old template rule is not chosen by fuzzy
name matching.

**Rollback:** restoring an old HDL activation does not undo already projected facts.
The destination refuses an older rule epoch overwriting a newer one. Publish the
previous logic as a new higher epoch and explicitly reprocess the affected scope.
A source-version rollback or restore from backup requires its own operational plan.

**Changed dictionaries:** pin a new snapshot and review code compatibility. v1 has
conservative decoder-digest checks: even append-only dictionary changes can affect
replay checks and need an approved epoch/reprocessing policy. Never reload dictionaries
mid-job. Backfill resumes validate the decoder/field profile digest.

**Retention:** `delete_facts` sets `expires_at`; MongoDB TTL deletes asynchronously.
It does not archive, delete activity or decrement composition counts. Changed retention
affects existing output only after reprocessing. Receipt `fact_count` is the number
originally generated, not a live count after TTL. A requirement for “last five years
only” must distinguish stored facts, retained activity, historical source and archive.

## 6. Daily configuration download: necessary but insufficient

Use the analytics configuration adapter in the reviewed **HDL Integration API 1.5.0** build with the developer key bound to the
analytics environment. The [API guide](openehr-analytics-integration-api.md) gives
verified routes, ETags, revision checks and exact-baseline comparison semantics.
The dedicated clinical-fact adapter, immutable releases and approval checks are
implemented on the reviewed HDL integration branch. Deploy that build before
issuing the analytics integration handoff; the main checkout does not yet contain
these routes.

Distribute an **approved immutable release**,
not a mutable field-selection document or a moving latest pointer alone. Daily polling
is acceptable only with an agreed activation delay/freshness policy. For example, a
release scheduled for tomorrow is not ready until every required consumer has loaded
and acknowledged it. Offline consumers catch up before processing events at/after
that boundary. An unavailable API must not silently move the activation time.

Required consumer procedure (the integration service owns polling and installation):

1. Fetch the release manifest from the approved environment using machine identity.
   The response is compact, but the current server reads the full retained snapshot.
2. Verify environment/target, code compatibility, manifest/config/dictionary digests and
   per-template epoch progression; reject partial or mutable artifacts.
3. Download the complete approved bundle (or compare it with the retained baseline
   through the delta endpoint), compile the rules, run fixture checks, and register
   them in the destination before activating consumers. Per-template incremental
   artifact downloads are not part of the current API.
4. Pin each in-flight batch/job to its release. Swap converters only between batches;
   retain old revisions and releases while replay/backfill can reference them.
5. Record loaded/active release and freshness in the integration platform; HDL has no worker-acknowledgement endpoint. At the scheduled boundary,
   pause the affected processing scope if the required release is not available.
6. Schedule only explicitly approved historical jobs, each with a stable ID. Polling
   the same release again must not start the backfill again.

The current integration key authorizes reads, including the read-only comparison
POST; it cannot acknowledge workers or start jobs. Those need a separately authorized
operational channel. Current asset endpoints are not a historical archive, and
`atRevision` can recompile authored history against current dependencies. Retain the
exact approved compiled bundles, OPTs and dictionary snapshots used by each job.
See the [maintenance runbook](openehr-analytics-maintenance.md) for change cases,
rollbacks, retention, key/pause handling and acceptance evidence.

At thousands of templates, use a small manifest plus content-addressed per-template
rules and cached dictionaries. Compile only the worker's routed template set where
possible. v1 accepts a normal configuration with a `rules` list; segmented delivery
and lazy fetching are deployment work, not existing interpreter behavior.

## 7. Exceptions and evidence before unattended operation

Current backfills stop and record a batch-level issue on mapping/source errors;
current event batches stop without advancing past the failed event. The independent
review tool can count and continue because it is not publishing. Do not mistake that
review behavior for production quarantine support.

Implement a durable failure record identifying source namespace, composition/version,
source fingerprint, event token, template, rule/decoder release, error class, retry
state and an authorized way to replay the exact source. Define whether an earlier
valid projection is retained and how its staleness is exposed. If processing continues
past a bad record, acknowledge it only after durable quarantine, keep reconciliation
counts separate, and never label that scope fully projected. A warning in a log is
not a replay mechanism. Do not copy whole clinical payloads into general application logs.

Required acceptance cases include interrupted baseline/replay overlap; exact retries;
source correction; new template; deselection with no stale fields; clock-boundary rule
changes; missed daily poll; rule/source races; missing OPT; related subjects; source
metadata contradiction; dictionary update; delete; expired capture history; retention
expiry; patient update; and Search-index catch-up. Reconcile against source-approved
clinical cases and counters before volume testing. Sharding, transaction cost, output
fan-out and Search partitions still need measured qualification.

## 8. Current implementation references

- `src/kehrnel/engine/domains/openehr/analytics/{converter,profiles,projection,model_config,rules,store,jobs,stream}.py`
- `src/kehrnel/engine/strategies/openehr/analytics/{manifest,schema,defaults}.json` and `strategy.py`
- `examples/openehr_analytics/python_worker.py`
- `tests/integration/openehr_analytics/test_mongo_publication.py`

The integration team can begin packaging, worker integration and a supervised pilot with this
library. Autonomous operation requires deployment of the reviewed HDL release workflow plus capture, quarantine and reconciliation; it is not complete merely because a composition converts.

## Source-discovered template readiness

The [261-template coverage audit](validation/openehr-template-coverage-2026-11-18.md)
and [draft catalog](../examples/openehr_analytics/catalog-20261118/README.md) are the
current configuration inventory. Only 73 unambiguous default drafts can be finalized
without selected-field exclusions. Draft compilation is not clinical approval: source
conflicts, related subjects, repeated containers and unmatched source paths still
need the documented release gates. Do not deploy every candidate file as a rule.
