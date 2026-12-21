---
sidebar_position: 3
---

# Query Translation

Kehrnel translates openEHR AQL into MongoDB aggregation pipelines. The
[AQL support matrix](./aql-support.md) records the implemented language subset,
compatibility settings, result-test evidence and remaining gaps against AQL 1.1.0.

## Translation Pipeline

1. Parse AQL without changing quoted literals; bind and validate parameters.
2. Validate the supported query shape and API compatibility mode.
3. Resolve archetypes, paths and name predicates using the environment dictionaries.
4. Select exact-store execution or explicitly admitted Search candidates.
5. Bind independent RM occurrences using ancestry and the complete `pi` chain.
6. Apply exact WHERE predicates, then projection/grouping, DISTINCT, ordering and pagination.

A cached or prepared plan reuses compilation work. It still binds request values,
checks environment/strategy identity and executes against the database. Current-time
functions are evaluated at execution time, so a cached plan does not freeze NOW.

## Strategy Selection

### Patient-Scoped ($match)

An EHR identifier narrows the composition base store. Clinical candidate matching
reduces the documents examined; exact row evaluation retains the relationship
between values from the same observation, event or nested cluster. Independent
sibling aliases bind their own occurrences before a cross-alias comparison.

### Cross-Patient

The default is the same exact base-store evaluator without an EHR restriction.
A cohort query therefore has the same binding and filtering semantics as a
patient query. It is not a join between independent compositions.

### Indexed Search Candidates

Indexed execution is an explicit policy for a verified immutable projection
snapshot. Admission requires a complete inventory, a matching configuration digest
and a ready Search index with the certified definition. Cached and prepared
execution rechecks admission. An index merely existing is insufficient.

Search generates a conservative candidate set. Candidate compositions are hydrated
from the base store and run through the same exact pipeline before aggregation
or pagination. Scalar function predicates are evaluated after hydration rather
than translated into unsafe index filters. See the support matrix for validation
limits; local MongoDB tests do not establish live Atlas conformance.

Negated conditions also use conservative candidates: Search must not substitute
the positive operand for NOT. Exact comparisons preserve unknown values through
NOT/AND/OR, and only true rows survive WHERE. Temporal predicates that need
contextual conversion run against the base store so lexical dates are not lost
by a BSON-date-only candidate filter.

## Path Translation

```aql
SELECT o/data[at0001]/events[at0006]/data[at0003]/items[at0004]/value/magnitude AS systolic
FROM EHR e
CONTAINS COMPOSITION c[openEHR-EHR-COMPOSITION.encounter.v1]
CONTAINS OBSERVATION o[openEHR-EHR-OBSERVATION.blood_pressure.v1]
WHERE ABS(o/data[at0001]/events[at0006]/data[at0003]/items[at0004]/value/magnitude) > 140
```

The resolver uses the alias's archetype and the environment's code/shortcut
mappings. Stored `p` is a leaf-first encoded ancestry key, not an RM path or a
MongoDB dotted field path. The configured separator and dictionary are preserved;
new configurations use a colon by default. Do not replace separators in an
existing dataset without a coordinated migration.

The complete `pi` chain distinguishes repeated siblings sharing the same encoded
ancestry. Both `p` and occurrence identity are needed for exact correlation.
Name predicates must also select the correct ancestor instance. The generated
pipeline depends on the environment mappings; example numeric codes are not
portable between environments.

## Supported AQL Features

Use the [AQL support matrix](./aql-support.md) as the authoritative inventory.
It includes every core aggregate, string, numeric, clock and terminology function
from AQL 1.1.0, along with syntax, containment, operators and result clauses.

The public default is `parity`; `X-AQL-Feature-Mode: extended` admits EXISTS,
NOT EXISTS, path-to-path comparisons and NOT CONTAINS. Those features belong to
standard AQL. Kehrnel's mode names describe compatibility policy, not certification.

## Debug Endpoints

### View Generated Pipeline

Submit AQL to `POST /api/domains/openehr/query/aql/mql` to inspect the generated
pipeline in your environment. Successful compilation alone does not validate
result semantics.

### View Strategy Decision

Use `GET /api/domains/openehr/query/strategy/info?ehr_id=patient-001`.
See [query endpoints](../../../api/endpoints/openehr-query.md) for API operations.

## Performance Characteristics

No release-wide latency figure is established by these correctness tests.
Patient scope, selectivity, occurrence counts, indexes, network location and
projection size all affect database work. Measure these against representative
representative workloads before publishing timings.

Sibling bindings currently materialise combinations within each composition;
large products can reach MongoDB resource limits. A result LIMIT does not bound
that intermediate work. Performance optimisation is deferred to a separate pass.

## Related

- [AQL Support Matrix](./aql-support.md)
- [Query Translation Concepts](/docs/concepts/aql-to-mql)
- [Data Model](./data-model.md)


### Refreshing Search projections

`rebuild_slim_search_collection` validates the bounded batch before writing and
upserts each sidecar by composition identity. Empty or wholly unprojectable
batches fail. With `clear_existing: true`, the batch must cover the entire source
collection and every composition must produce a valid projection; stale sidecars
are removed only after all replacements succeed. Use this maintenance option on
a quiescent source. Writes are not a transaction across compositions, and a failed
write can leave a partially refreshed batch. A refresh alone does not certify
immutable Search coverage or enable indexed AQL execution.
