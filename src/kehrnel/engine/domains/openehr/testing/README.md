# openEHR examples and query contracts

This domain bundle ships with the Python wheel. It contains 16 composition
examples, 11 distinct OPT files and 147 AQL cases. Two synthetic compositions
have their own matching `IdentityTest.v1` and `IdentityTest.v2` OPTs and pass both
RM and template validation. The original public examples retain their upstream
paths, SHA-256 hashes, licenses and individual validation outcomes.

Executable regression tests remain in the repository's `tests/` tree. This
bundle provides the reusable data, queries and a standalone verification runner.

## Export the examples

With an installed wheel:

```sh
python -m kehrnel.engine.domains.openehr.testing --list
python -m kehrnel.engine.domains.openehr.testing --export ./openehr-examples
```

Choose a new export directory. `queries/catalog.json` links each AQL to its seed
compositions, expected rows, feature coverage and API feature mode. Individual
`.aql` files can be copied into Query Studio or submitted to `/query/aql`.
`config/new-store.json` is an explicit safe configuration for a new RPS Dual
store; give that store a recognizable database name before initialization.

`synthetic/occurrence.json` and `synthetic/occurrence-v2.json` are valid canonical
inputs with matching OPTs. Register the corresponding OPT first, create an EHR,
then POST the composition with `format=CANONICAL` and `Content-Type:
application/json`. Omit its `uid` when the server should assign the version ID.
Use the created EHR identifiers in the query parameters or patient predicates.
The synthetic example includes repeated sections, observations, events and
readings, plus protocol-only sentinel values to expose incorrect correlation.

Public examples marked `diagnostic fixture only` in `public/manifest.json` are
intentionally retained to test persistence and rejection boundaries. Use the
recorded RM/OPT validation outcomes when selecting inputs for clinical API saves.
Different OPT contents sharing an external template ID have distinct digest-based
filenames. Register one exact OPT for that ID in a store; the template API rejects
replacement under the same ID. Use separate stores when comparing those variants.

## Verify the full supported matrix

Install the wheel with the `api` extra for this MongoDB runner, then run against
a local MongoDB replica set:

```sh
python -m kehrnel.engine.domains.openehr.testing \
  --mongo-uri 'mongodb://127.0.0.1:27147/?replicaSet=integrity-test' \
  --output ./query-results.json
python -m kehrnel.engine.domains.openehr.testing \
  --mongo-uri 'mongodb://127.0.0.1:27147/?replicaSet=integrity-test' \
  --no-shortcuts --output ./query-results-without-shortcuts.json
```

The runner creates and removes only unique test databases. It never targets an
existing store. For an existing environment, export the bundle and submit the
queries through its API using your own EHR identifiers. Cases labeled `extended`
need `X-AQL-Feature-Mode: extended` through the public API.

Coverage includes patient isolation and complete base-store cohort queries;
linear, sibling AND/OR and negative containment; comparisons and path comparisons;
boolean logic and unknown values; LIKE and typed MATCHES; existence; named paths;
literals, string/numeric/nested/clock functions; COUNT and distinct counts;
MIN/MAX/SUM/AVG and implicit grouping; ascending/descending/multiple-path sorting;
LIMIT/OFFSET; ordinary and prepared parameters; version metadata; full locatables
and compositions; canonical identifiers and authored timestamp precision.

Expected compiler rejections are separate cases. They cover unsupported RM-object
DISTINCT/sorting, unconstrained/AT-class bindings, version history, terminology
services, aggregate/scalar nesting, invalid pagination and missing parameters.
This is the supported matrix within its documented operand limits, not a claim
of complete AQL conformance. Atlas Search candidate execution is recorded as
`not_run`; exact MongoDB evaluation for multi-patient queries is validated.

Unordered rows are compared as multisets. JSON object key order is ignored, array
order and multiplicity are preserved, and BSON int64 widths are normalized to
AQL integers. Live/rebuilt Search projections have separate exact BSON/type tests.
The REST regression additionally registers and ingests both synthetic examples
and two public examples, then verifies canonical queries across two patients.
