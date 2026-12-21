# Analytics index and sharding profiles

Clinical rules decide which values are stored, their types, units, interpretation
and occurrence grain. Deployment settings decide which values need an index.
A field can be stored in a fact without being indexed for Search.

## Atlas Search

For a new integration choose explicitly, for example:

```json
{
  "search": {
    "enabled": true,
    "variables": ["blood_pressure.systolic"],
    "num_partitions": 1
  },
  "sharding": {"profile": "none"}
}
```

Use the exact approved business keys from your rules, not template paths or
display labels. This example stores whatever the rules specify, including
diastolic pressure, but indexes only systolic pressure for clinical Search.
Numeric values use numeric mappings for range filters. Text/identifier values
use token and string mappings; coded values expose their code/system and label;
tagged measurements expose their numeric or text variant. All mappings are
static (`dynamic: false`). Raw variables cannot be selected.

`variables: []` means context-only Search. `enabled: false` provisions no Search
index. Omitted `variables` retains legacy all-typed behavior for existing clients;
it is not recommended for new integrations. The Lab starts new setups with
Search disabled and an empty selection. Lock a reviewed list to prevent newly
approved typed fields expanding Search automatically. The fixed context mappings
support patient/subject, composition, template, provider, kind, time, phase and
occurrence filtering. They do not index the original composition or all fact
metadata. Native indexes support the existing bounded serving queries, correction
lookup and TTL; no native index is generated per business variable.

Download the approved bundle and its matching index plan. `store.prepare(rules)`
creates/reuses native indexes and prepares the selected sharding layout;
`prepare_search(store.db, config)` creates, reuses or updates `business_facts`.
Poll `inspect_search` until the intended definition is READY and queryable.
Through REST, use `analytics_prepare`, then `analytics_index_status`. Java clients
can call these operations on their own Kehrnel service, or implement the exported
plan and the same readiness checks. A Java-only implementation owns provisioning,
query admission and publication correctness as well as transformation.

An unchanged definition does not rebuild Search. Changing the selected variables
updates its definition asynchronously. Changing Search partition count requires
an operator-planned rebuild: preparation refuses and never drops it. Disabling
Search retains existing indexes; removing them requires an operator review.
Native index conflicts also need a reviewed migration. Index updates do not
reproject stored facts. New clinical conversions/types require a new approved
rule revision and a separately requested historical backfill when needed.

## Composition-routed hashed sharding

Select `sharding.profile: "composition_hashed_v1"` only for a destination reached
through mongos. The default `none` works on replica sets and does not modify
existing sharding. This profile does not provision a cluster, change its tier or
increase Search Nodes.

| Collection suffix | Shard key | Reason |
| --- | --- | --- |
| facts | `{ "context.composition_id": "hashed" }` | Route replacement/deletion by the existing composition equality filter |
| activity, source_refs, projection_state | `{ "_id": "hashed" }` | Route composition receipts and activity by composition ID |
| patients | `{ "_id": "hashed" }` | Route patient lookup and upsert |
| activity_rollups | `{ "_id": "hashed" }` | Distribute the already striped counter documents |

Rules, model binding, jobs, issues and stream checkpoints remain unsharded in
this profile. They need monitoring and separate retention/capacity management.
The generated native plan includes required hashed indexes. On a new target it
replaces the redundant ordinary facts composition index with the hashed one.
Existing native indexes are never dropped automatically.

Preparation first checks all six layouts without writes. It refuses a replica
set, a different shard key, or a populated unsharded collection. Matching sharded
collections are accepted idempotently. It then creates indexes and runs the exact
`shardCollection` commands exported in `plan.sharding.collections`. Provision
before starting any writers; DDL is not transactional. If interrupted, repeat
preparation to finish the remaining empty collections. The provisioning principal
needs cluster metadata read access and shard/index administration privileges.
Runtime principals using this profile need read access to the relevant
`config.collections` metadata for the pre-write layout check. Ingestion refuses
an incomplete or mismatching layout. Populated targets require a separately
planned migration to new collections or operator-led resharding, never an
automatic switch from the Lab.

Facts have deterministic IDs including composition identity. MongoDB does not
globally enforce their `_id` uniqueness when `_id` is not the shard key; all
writers must preserve the conversion contract and composition routing. Receipt
ordering plus majority transactions provides replay/correction protection.
Identical hash keys across different collections do not guarantee co-location:
cross-shard transactions remain possible and require workload testing.

This profile favors distributed ingestion and composition replacement. A
patient-wide timeline or cohort can span shards; indexes alone do not eliminate
scatter/gather, and a large patient history is still large. Query budgets,
keyset pagination and striped rollups remain required. Search partitions and
`rollup_partitions` are not MongoDB shard counts. Scaling to billions also requires
measuring fan-out, skew, write amplification, transaction latency, storage and
Search capacity. A million-document test does not certify billion-document scale.

Run the existing synthetic publication/correction/replay tests against a dedicated
sharded test cluster with `ANALYTICS_TEST_ENV_FILE` and
`ANALYTICS_TEST_SHARDING_PROFILE=composition_hashed_v1`. The fixture provisions
only its random output collection prefix. Unit tests cover unsafe-layout refusal
and idempotent DDL, but do not replace this live sharded acceptance test.

## Conversion parity with the analytics lab

Both runtimes support explicit positive finite scale plus offset unit conversion,
and strict complete-decimal text parsing with a declared separator and source
unit. The curator chooses whether nonnumeric text is preserved as unavailable
or rejects the composition. Multiple source-unit conversions can coexist for one
canonical quantity. Unknown units are not inferred. See the
[rule reference](openehr-analytics-rule-reference.md#conversions) for the wire
contract. General formulas, BMI/risk calculations and inferred terminology or
diagnoses are not supported by these conversion settings.
