# Occurrence identity and search mirror evaluation — 2026-12-23

Keep the production `p` + `pi` + `kp` encoding for now. The tested inline-`pi`
prototype saves 16.56% of combined uncompressed base/mirror BSON on the synthetic
fixture, but compatibility decoding adds query cost. It is test-only and is not
selected by a production strategy. No existing database has been migrated.

## Correctness fixes

Search projection ancestor lookup now uses the full `(p, pi)` identity. Previously
it used a rolling map keyed only by `p`: rebuilding from reordered flattened
nodes could lose the named ancestor and omit the corresponding projection.
Full-chain ingestion and rebuild now share the same occurrence index. The index
is constructed once during ingestion and reused for mappings.

Identity validation rejects malformed occurrence chains and duplicate `(p, pi)`
identities before ingestion can persist ambiguous nodes. Reconstruction rejects
missing parents, duplicate canonical attribute positions, and malformed selected
object references. Separate attribute routes that produce the same `(p, pi)` are
rejected; this change does not make that representation capable of encoding them.
Legacy scalar `li` profiles retain their prior behavior and do not gain full-chain
identity guarantees.

`SELECT r ... ORDER BY r/name/value` now retains the scalar sort expression through
projection even when SELECT returns the full RM object. Private sort fields are
removed after sorting and pagination. The same pipeline runs after search
hydration. Prepared-plan revision is bumped so old plans cannot retain the bug.
DISTINCT or mixed aggregate queries must select their ORDER BY paths. Existing
restrictions on DISTINCT/grouping/sorting full RM objects remain explicit.

Properties of bound locatables now match a whole code at the start of the
leaf-first path. The previous unanchored code could match descendants, letting
`r/name/value != 'Protocol-only'` pass because a child ELEMENT had a different
name. Canonical regression tests require that predicate to exclude the protocol
CLUSTER in both base and hydrated-search execution. Unordered results are compared
as multisets (preserving multiplicity); ordered results require exact order.

`kp` stays in both formats. Occurrence ordinals identify list positions; they do
not identify RM attribute names such as `data`, `protocol`, `items` or
`context/other_context`. Removing `kp` needs a separate, complete source of that
information and evidence that reconstruction remains lossless.

## Coverage

Canonical-source fixtures contain repeated sections, observations, events and
clusters, deliberately conflicting systolic/diastolic siblings, identical values
in distinct valid readings, protocol nodes, and a sparse named analytics mapping.
They are flattened by the real ingester and round-tripped through BSON.

- Five separators, with and without key/value shortcuts: exact canonical
  reconstruction, preserved `p/pi/kp` mirror identity, ingestion/rebuild equality,
  and rebuilding after node reordering.
- Versioned inline encoding: base and mirror round trips, rebuilding a mirror from
  decoded base data, 250 seeded random paths, and rejection of malformed tokens,
  mixed encodings and unknown versions (including native Mongo decoding).
- Real local MongoDB, dot and colon formats: sibling correlation, legitimate
  duplicate rows, DISTINCT, COUNT, EHR isolation, ordering, pagination, complete
  compositions and selected locatables. Both baseline and inline compatibility
  pipelines must produce identical expected values and order.
- Search: deliberately over-returned candidates go through the real hydration,
  row correlation and reconstruction pipeline. Both compact source and compact
  mirror are decoded in server-side views. Values, duplicates, DISTINCT, counts,
  objects and pagination match the base pipeline.
- All five supplied Example stored queries remain covered by existing acceptance
  tests with controlled canonical values and parameters.

The final combined regression run passed **345 tests**, with **five existing
expected failures** and 59 deprecation warnings (16.98 seconds). Three compiler-only
fixtures initially lacked ready-store receipts; their setup now explicitly models
a ready store while retaining the production readiness gate. The five expected
failures are existing golden-query compatibility cases, not evidence of complete
AQL conformance. The final run covers the occurrence, encoding, ingestion,
analytics, AQL, setup, compiler and search contracts described above.

Local MongoDB cannot run Atlas Search. These checks verify mirrored identity and
the real pipeline after candidate selection, **not Lucene candidate completeness,
index definitions against a live Atlas index, or production performance**.

## Measured cost

Command (requires an isolated local mongod on port 27319):

```sh
PYTHONPATH=src:. .venv/bin/python scripts/benchmark_rps_occurrence.py
```

MongoDB 8.0.17; 120 generated compositions, 46 base nodes and four projected
mirror nodes each. Three warmups, ten alternating measured runs. The query returns
an explicitly limited page of 100 correctly ordered rows. The script checks exact
base/inline result equality and drops its uniquely named test database in finally.

| Measurement | Current encoding | Inline occurrences |
| --- | ---: | ---: |
| Base BSON bytes | 1,199,880 | 1,000,800 |
| Mirror BSON bytes | 116,160 | 97,320 |
| Combined BSON bytes | 1,316,040 | 1,098,120 |
| Scalar AQL query median | 122.591 ms | 157.086 ms |
| Mirror read median | 1.115 ms | 4.619 ms |

Combined BSON reduction is 16.56%; scalar query latency increased approximately
28.1% with the compatibility decoder. Mirror reads add about 3.5 ms. This is a
small localhost synthetic workload, with no claim about compressed disk footprint,
Atlas index size, production latency or bills. The mirror read is not an Atlas
Search benchmark. A native compiler for inline paths might change these results;
this experiment only evaluates decoding into the existing query representation.
Raw results: [benchmark JSON](benchmarks/rps-occurrence-2026-12-23.json).

## Conditions before any encoding migration

A future native inline compiler must preserve structural path matching separately
from occurrence identity, including exact sibling bindings and RM reconstruction.
It must demonstrate acceptable total costs for both base and analytics/search
projections. Index-aware compilation cannot simply prepend a decoding stage and
assume the original path indexes remain useful.

Base and mirror must declare compatible encoding versions and dictionaries. A
migration needs coordinated rebuilding of mirror documents, Atlas indexes and
coverage receipts, with queries admitted only against a complete compatible
generation. Updating only base nodes or only the active strategy separator would
be unsafe. Live Atlas candidate completeness and production-shaped benchmarks
remain release gates. No live schema, index or deployment changes were made by
this evaluation.
