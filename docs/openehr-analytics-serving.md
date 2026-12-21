# Analytical access and volume limits

The analytical strategy stores the lab's occurrence facts and separate composition
activity, patient snapshots and daily activity counts. The new serving operations
reuse the lab's business query and ordered-sequence compilers. They execute against
the database and collection prefix of the activated analytics environment.

This is a design for bounded work as the dataset grows. It is **not a billion-record
benchmark or a certified capacity claim**. One million records do not establish
multi-billion capacity: index footprint, shard routing, nested Search objects,
patient skew, write amplification and concurrency must be qualified separately.

## Indexes and preparation

`plan` exports native indexes and the `business_facts` Atlas Search definition.
`analytics_prepare` creates missing destination collections/native indexes and
creates or updates the Search definition. `analytics_index_status` reports the
actual definition, build status and queryability. Creation is asynchronous; only
a matching definition with `READY` and `queryable=true` is ready for this configuration.
A permission or provisioning error fails preparation; it is not reported as success.

The Search profile includes approved clinical variables across retained rule epochs:
quantity/number, Boolean, date, identifiers/text, qualified codes and heterogeneous
measurements. Raw values remain in MongoDB but are not automatically indexed.
Mappings are static. Context identifiers and clinical time are indexed for selection.
The same facts are used by native queries and Search; there is no second clinical
projection to keep synchronized.

Optional strategy configuration:

```json
{
  "search": {
    "enabled": true,
    "variables": ["blood_pressure.systolic", "blood_pressure.diastolic"],
    "num_partitions": 1,
    "max_variables": 256
  },
  "query_limits": {
    "QUERY_MAX_CANDIDATES": 100000,
    "QUERY_TEMPORAL_MAX_CANDIDATES": 10000,
    "QUERY_PREFLIGHT_MS": 3000,
    "QUERY_MAX_TIME_MS": 20000
  }
}
```

Omit `variables` to select all approved typed variables, provided they fit the cap.
Select a curated profile when they do not. Multi-partition indexes require suitable
Atlas Search Nodes. Partition changes fail with an explicit rebuild requirement;
preparation never drops an existing index. Search capacity and partition/shard layout
must be sized from real indexed-object counts and query/write workloads.

Source indexes are a separate responsibility. Template-scoped samples/backfills
require a non-partial, non-sparse index beginning with the exact source template
field followed by composition ID, both ascending. IBM commonly uses
`{template: 1, _id: 1}`. The source owner creates it. Kehrnel checks and hints it;
it never creates indexes or updates compositions in the operational database.
Backfills use ID keysets and bounded batches, not offsets or whole-collection sorts.
Optional committed-time predicates may still examine many IDs; use sufficiently
narrow ID partitions and measure execution plans for sparse historical windows.

## Query operations

The activated Kehrnel strategy exposes:

- `analytics_query`: registered business variables, qualified code sets, numeric
  predicates, patient metadata cohorts, composition/fact/patient/subject counts,
  averages, and typed/full-text Search. Pass `{query: {...}, execute: false}` for a
  plan. Plan generation may read index metadata and resolve a bounded patient cohort.
- `analytics_sequence`: two to five clinical steps, ordered times, explicit link
  windows, the same patient and clinical subject, optional encounter relationship.
- `analytics_timeline`: exact patient ID, start/end time and at most 100 rows.
  Results contain both activity and facts with their distinct counting units.
- `analytics_serving_catalog`: business variables and the native/Search plan.
- Existing `analytics_workbench` and `analytics_business_catalog` remain the bounded
  row inspection and template-binding interfaces.
- `analytics_patient_snapshot`: separately supplied, timestamped patient metadata.
  Compositions create only an explicit unknown-metadata placeholder. They do not
  infer demographics, diagnoses, PCC or MACA. A real snapshot replaces a placeholder;
  later real snapshots must advance their timestamp.

For example, the standalone SDK can call the same compiler:

```python
from kehrnel.engine.domains.openehr.analytics.serving import AnalyticalWorkspace

workspace = AnalyticalWorkspace(target_database, approved_configuration)
result = workspace.query({
    "view": "clinical", "measure": "facts", "group_by": "provider_id",
    "kind": "blood_pressure", "engine": "auto",
    "start": "2026-11-01", "end": "2026-12-01",
    "filters": [{"field": "blood_pressure.systolic", "op": "gte", "value": 140}]
})
```

Patient metadata is a current/as-of snapshot; joining it to older facts does not
make it a historical diagnosis. Terminology identity includes its system and any
required local scope/version. An isolated worker may explicitly pass reviewed,
versioned concept bundles to `AnalyticalWorkspace(..., concept_bundles=[...])`;
there is no implicit terminology-server expansion. Synthetic concept mappings may
not be used on customer data.

## What remains bounded

Native aggregation requires a predicate on an available leading index field. It
uses the selected index for the candidate probe and execution. Search checks the
actual approved index and counts its candidates with `$searchMeta`. If the probe
exceeds its count/time budget or cannot establish a count, the aggregation does not
start. The result limit is never substituted for an input-work limit.

Candidate admission is conservative, not an estimate of `docsExamined`, join fan-out,
sort memory or a frozen snapshot. Downstream groups/sorts run only after admission,
with `maxTimeMS` and `allowDiskUse=false`. Sequence admission is stricter, with an
index on owner/subject/type/kind/time for its correlated lookups. A skewed patient
or difficult sequence can still time out; the integration must narrow the request
or execute it as a separately governed analytical job, not silently retry it without
limits. Concurrent ingestion can change the population between probe and execution.

Broad additive composition counts use incrementally maintained, partitioned daily
rollups. For datasets written before provider role/family/phase were included in
rollup partitions, approve a new rule epoch and explicitly replay the existing
compositions before using those dimensions; preparing indexes does not rebuild
old counts. Exact distinct patients/subjects and clinical predicates must not be answered
by summing those counts. Whole-population arbitrary clinical aggregations are not
an interactive operation. Timelines use a patient/time/ID index and bounded reads.
No patient or composition accumulates the entire population in a growing array.

Writes replace one composition's old facts and its activity, state, lineage and
rollup deltas transactionally. Batches have document-count, fact-count and BSON-byte
budgets; checkpoints advance only after acknowledgement. Sharding is an operator
choice: document the shard key for each collection and the effect on composition
replacement, patient timelines and cross-patient queries before a multi-billion
rollout. This release does not automatically shard a customer's collections.

## Validation and rollout

Synthetic parity fixtures preserve the lab's values and occurrence counts for all
eight PROBS templates and four additional templates. Two older demo bindings anchor
on ITEM_TREE/ELEMENT nodes and are deliberately rejected by the reviewed clinical
boundary contract; they still need reconciliation before claiming complete parity
with every legacy demo binding. These fixtures are not evidence that every IBM
source variant is accepted by CatSalut's independently approved rules.

Unit tests exercise candidate rejection before expensive stages, explicit native
hints, stale Search definitions, asynchronous preparation, partition-change refusal,
canonical packages and real-OPT generation. Live Search readiness, source plans,
projection samples and transaction tests must pass in staging before promotion.
Performance qualification then measures scanned keys/documents, latency, memory,
Search lag, index sizes and throughput on representative data and concurrency.
