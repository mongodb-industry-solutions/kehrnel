# Python event integration (kehrnel-core 0.2.0)

The supported worker import is `from kehrnel.analytics import AnalyticsClient`.
Keep Kafka capture, the immutable Delta event log, Spark scheduling and checkpoint
ownership in the integrator. Kehrnel owns source decoding, clinical projection,
version/delete ordering, atomic publication and moving projected patient ownership.
The client has no Spark, Kafka, HTTP-server or Data Lab runtime dependency.

Install the wheel with MongoDB support:

```sh
python -m pip install './kehrnel_core-0.2.0-py3-none-any.whl[mongo]'
```

The official repository's Python distribution workflow builds and tests wheel and
source distributions. Published `v<package-version>` releases receive these files
and `SHA256SUMS`. A wheel contains the implementation and bundled strategy resources;
the approved environment configuration, dictionaries and secrets are separate.
Retain the wheel checksum, code commit and approved bundle digest for each rollout.
Python 3.11+ is required by the package; this change was locally tested on Python 3.12.

## Construct one client per worker

Obtain the approved bundle using the destination environment's integration key:

```text
GET /api/integrations/v1/strategies/openehr.analytics/configuration?view=bundle
```

Use `config = {**bundle['deployment'], 'rules': bundle['rules']}`. The GUI's downloaded
`analytics-configuration.json` already has that worker configuration shape.
Resolve connection references through the worker's secret provider. Never put URIs
in the wheel, rules or event payloads. Build clients once per Spark partition, with
one pinned decoder/rule release for that run; do not open a connection per event.

```python
from pymongo import MongoClient
from kehrnel.analytics import AnalyticsClient

source_client = MongoClient(source_uri, uuidRepresentation='standard', tz_aware=True)
target_client = MongoClient(target_uri, uuidRepresentation='standard', tz_aware=True)
worker = AnalyticsClient.from_config(
    config,
    target_client[config['database']],
    source_database=source_client[config['source']['database']],
)

# For reproducible retries, export/persist the resolved dictionary snapshot once:
from kehrnel.engine.domains.openehr.analytics.profiles import pin_source_profile
pinned_config = pin_source_profile(config, worker.converter)
# Persist this with the approved bundle in the integrator's release store.
# Subsequent workers can use pinned_config without opening a source connection.

# Provision output/indexes once before starting workers, using the approved plan.
# Constructing AnalyticsClient does not provision or activate either environment.
```

The current client accepts configured canonical and IBM source adapters. The IBM
adapter uses `ctti_ibm_legacy_v1` for slash paths, compact at-codes and local sibling
indexes. New supported adapters can be delivered through the same import and client
methods. Changes to source configuration, clinical rules or physical schema still
require their corresponding configuration or migration; replacing a wheel alone
does not activate rules or migrate existing data.

## Composition events

Decode Extended JSON with `bson.json_util` into BSON UUIDs/dates before calling.
Pass the same document fields, order and types on every retry. Strip `metrics` and
`sn` consistently if they are not part of the captured clinical envelope. The ID is
always the configured composition `_id`, never the outer versioned `compId`.
Resolve `ehr_id` through the integrator's permanent patient merge map first.

```python
results = worker.process_batch([
    {'method': 'CREATE', 'composition': exact_ibm_document,
     'accepted_at': stable_event_log_time},
    {'method': 'DELETE', 'composition': {'_id': composition_uuid, 'version': 'uid::system::3'},
     'accepted_at': stable_delete_event_log_time},
])
```

`process_event(event)` handles one composition event. `process_batch(events)` returns
one result per input, in order, and splits work at 128 compositions or the configured
fact/BSON-byte limits. Existing `Converter.convert()` and `store.write_batch()` calls
remain available. Complete composition output and counter deltas are transactional.
For a template-specific reprocessing run, pass `rule_revision=<approved revision>`
to `process_batch()` or `process_event()` to pin its rule independently of event time.
PyMongo retries labelled transient transaction/write conflicts; concurrent initial
upsert duplicate-key races are retried separately. Exhausted retries and network or
database failures raise; they are never reported as successful composition results.

| Method/result | Behaviour |
| --- | --- |
| `CREATE`, `UPDATE` | Convert the exact complete source image and replace prior analytical output. |
| `DELETE`, `HARD_DELETE` | Same target behaviour: remove facts, activity and source references, decrement composition counters and retain a permanent receipt. No decoding or rule is required. |
| `decision=write` | Publication committed. `status` is `projected`, `needs_rules` or `deleted`. |
| `decision=unchanged` | Safe duplicate; no count change. |
| `decision=stale` | An applicable newer version/rule or same-version tombstone already exists. |
| `decision=conflict` | Same-version content, rule identity or decoder conflict. Other valid compositions can commit. |
| `decision=error` | This input could not be converted/validated, including a composition exceeding the transaction budget. No output for that input is written. |

Persist `error`/`conflict` results and the original event reference in the integrator's
durable review queue **before acknowledging the micro-batch**. Handle `needs_rules`
as held clinical mapping, even though its activity receipt is committed. Kehrnel
does not commit Kafka offsets or mark the Delta event log processed. Infrastructure
exceptions require replay of the batch, including any earlier committed chunks.
The older `process_events()` and backfill helpers still stop before checkpointing a
conflict; they do not implement the integrator's review-queue policy.

### Ordering and deletion

Source version is the primary order. At the same source version a deletion wins
over a live projection, independently of fingerprint, template or rule epoch. A
later live source version can supersede the tombstone. Rule epochs order repeated
projection of the **same live source version**. A new source version may use an
older epoch selected by its stable accepted time; an older source version with a
newer rule never replaces newer clinical data. Explicit reprocessing can then apply
the newer rule to the current source version. This precedence replaces the previous
crossed-source/rule exception.

A versioned deletion needs only `_id` and `version` (or their configured aliases).
It does not need `creation_date`, `ehr_id`, `template`, `template_id`, `cn` or a rule.
A missing/null version is the explicit CatSalut **delete whatever exists** policy:
retain the stored version, or store version zero when there is no receipt. Invalid
non-null versions are errors. No synthetic N+1 version is invented. Deletion receipts
have no TTL, and do not remove the patient's independent MPI snapshot.

An unversioned delete cannot be chronologically ordered against later updates.
Replaying it after a later update deletes that update under this policy. If this is
unwanted, the integrator needs event-level deduplication or an authoritative order
from the producer; the composition version alone cannot solve it.

## Patient merge

After draining **all** stream and backfill writers, apply resolved merges serially:

```python
result = worker.merge_patients(disappearing_ehr_id, final_surviving_ehr_id,
                               batch_size=500)
# Or worker.process_event({'method': 'MERGE', 'ehrId': source, 'targetEhrId': target})
```

Kehrnel does not maintain or infer the permanent merge map. The caller resolves
chains, filters cycles and rewrites late composition owners. Future backfill reads
must also use those resolved owners. `process_batch()` rejects MERGE to prevent
silently applying it concurrently with other Spark partitions.

The operation moves `facts.context.patient_id` and `activity.context.patient_id`.
It moves `facts.context.subject_id` only where it equals the disappearing owner;
independently identified fetuses/newborns keep their subject identity. Receipt
ownership moves separately from its clinical fingerprint. Source references and
rollups remain unchanged. The surviving patient's metadata is preserved; a missing
survivor gets a placeholder for its next `upsert_patient()` feed. The old patient
document is removed after moving its output, so it is absent from population queries.

Updates select the old owner in bounded batches and are atomic per document. They
do not change the `composition_hashed_v1` shard keys. A retry after failure continues
remaining work. Readers may see an incomplete merge until it finishes. Results
report `compositions` (moved activity rows), `facts`, `activity` and removed `patients`
for this successful invocation; they do not recover counts from a failed attempt.
An absent source and a repeated completed merge return zero counts. Atlas Search
observes ordinary document updates asynchronously; it needs no special reindex call,
but there is no immediate search-consistency guarantee.

Run output preparation with the new release before enabling merges. It adds the
`projection_state.patient_owner` index so merge recovery does not repeatedly scan
the full composition-receipt collection. Merge and patient metadata writes use
majority acknowledgement, as do composition transactions.

### Upgrade existing receipts before their first merge

Version 0.2.0 stores `fingerprint_version=2`, with patient ownership excluded from
the clinical source hash and recorded separately. Exact replay of an older receipt
first proves its old full-image hash, then replaces it with the new receipt. Replay
the original captured image **with its old patient identity** before merging an
existing patient. If it was reprocessed with a later rule, pin that stored rule
revision (or a later approved epoch) with `process_batch(..., rule_revision=...)`;
replay under an older epoch remains stale.
A new source version also creates a new-format receipt.

A merge refuses unmigrated live receipts before moving output. Without the original
image there is no reliable way to distinguish an ownership-only change from a
clinical change using the legacy hash. Do not bypass this check or rewrite old hashes
by hand. Keep pre-upgrade workers stopped during migration and rollout.

## Validation and deployment

The synthetic suite covers ordering permutations, same-version and unversioned
deletion, missing rules, patient/subject handling, partial merge recovery, legacy
receipt migration, error isolation and concurrent MongoDB transaction publication.
Run real transaction tests with `ANALYTICS_TEST_ENV_FILE` pointing to an isolated
synthetic destination; the fixture uses a unique collection prefix.

Replica-set correctness does not establish sharded-cluster behaviour, Atlas Search
latency or throughput at the CatSalut historical volume. Validate those in the agreed
deployment. A wheel upgrade does not apply pending environment configuration, change
source credentials, start a Kafka consumer or replay historical data.
