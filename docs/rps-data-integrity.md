# RPS Dual data integrity and replacement-store report

The local repair preserves authored RM values, distinguishes selected repeated
occurrences and produces consistent live/rebuilt Search projections. The
replacement configuration uses a separate named database and an explicit
compact-prefix/leading-zero encoding. Existing databases have not been migrated
or deleted. Source changes are prepared for review; deployment and release
publication are separate steps.

## Confirmed defects and corrections

| Defect | Root cause | Correction |
| --- | --- | --- |
| WHERE matches one sibling while SELECT returns another | Independent node filters followed by first-value projection | Bind selected/function/ordered descendants by full path, position and attribute route; apply exact predicates to those same occurrences. |
| WHERE-only functions miss matching repeated values | Functions read one first value per alias | Evaluate needed operands existentially inside each alias; preserve alias row counts without global descendant fanout. |
| Names/text/identifier types change during reconstruction | Value shortcuts applied to arbitrary strings | Encode/decode RM value shortcuts only in `_type`; preserve business strings and reject ambiguous key encodings. |
| `at029` and `at0029` collide | Numeric/significant-digit encodings remove zero spelling | Keep collision rejection; use the existing injective leading-zero convention for the new store. Query/secondary fallbacks cannot reuse another selector's code. |
| Rebuild changes BSON ancestor types | Separate auxiliary reconstruction and untyped path decoding | Delegate to one rebuild implementation and use dictionary-backed typed decoding, including vendor layouts. |
| Authored archetype identity/type wrappers change | Identity chosen from the alternate field; entire wrapper collapsed to a scalar | Structural identity uses authored `archetype_node_id`; preserve separately authored archetype details and `_type` markers. |
| Scalar identifiers/types expose storage tokens | Scalar projections compared/returned encoded values | Decode canonical identifiers and RM types in projections, predicates and aggregates; unresolved tokens fail closed. |
| Incompatible template mapping may be selected | First same-family `.v*` fallback | Require exact registered template IDs in projection and coverage checks; reject conflicting same-ID mapping definitions. |
| Unsupported aggregate nesting returns null | Argument treated as an unresolved path | Reject nested scalar aggregate arguments explicitly. |
| Design catalogs reject a repaired bundled package | Reviewed package pin remains stale after package edits | Align the exact source-profile pin with the repaired bundle; retain strict unknown-package/version and owner checks. |

No additional permanent occurrence metadata or indexes were introduced. A transient
attribute-route map is computed once per composition before row expansion.
Configured field names and vendor envelope fields remain supported. Canonical
wrappers account for the small measured BSON increase.

## Occurrence and identity contract

The reference is openEHR AQL 1.1.0. Explicit FROM/CONTAINS aliases bind occurrences.
Selected identified descendant paths emit each matching occurrence; fields from
one selected node share that occurrence. Shared identified prefixes retain the
same parent/event/cluster identity. Different explicit sibling aliases remain
independent. Equal values preserve multiplicity until DISTINCT is requested.
WHERE-only simple paths and functions have existence semantics within their bound
alias. COUNT(*) counts alias tuples; a single selected aggregate path counts its
matching values. Multi-source aggregates retain their established independent
per-alias contract instead of multiplying measures together.

The specification does not fully resolve every multivalued unbound-path vendor
contract. This implementation's contract is explicit and is checked against
independent canonical traversal. No differential execution against another CDR
has been performed. Missing selected values retain null cells; nullable predicates
retain only true. Full RM object DISTINCT/grouping/sorting remain unsupported.

`archetype_node_id` determines structural selection. A conflicting authored
`archetype_details.archetype_id.value` is preserved independently, not overwritten.
Registered OPT validation remains the clinical acceptance boundary. Existing
identifier trimming/local-code case conventions remain; arbitrary clinical text,
code strings, names and business identifier values are preserved exactly.
Temporal storage retains original lexical precision and timezone for canonical
reconstruction. Existing documented limits on partial temporal comparison and
mixed historical representations remain.

## Public corpus and examples

Pinned inputs are EHRbase SDK test-data 2.37.0 and integration-tests commit
71960e84fb6e1a9737f70636934f2f57e34fefdb. Archive and per-file SHA-256 identities,
OPT candidates, RM/OPT validation and inclusion/exclusion reasons are recorded in
the accompanying JSON reports. Both upstream projects' fixture licenses are
retained in the packaged domain data.

The reconstructed corpus contains 118 distinct canonical JSON compositions after
byte-identical duplicates are removed. Thirty-six pass both strict RM validation
and a matching-root OPT; remaining public inputs are diagnostic examples. This is
not claimed to be the previous 47-OPT/62-composition corpus.

| Leading-zero profile outcome | Reference c6eed38b | Repaired |
| --- | ---: | ---: |
| Transformed compositions | 118 | 117 |
| Exact authored-value round trips | 64 | 117 |
| Primary rebuild matches live BSON | 118 | 117 |
| Auxiliary rebuild matches live BSON | 8 | 117 |

The repaired transformer explicitly rejects the one upstream composition without
a root `archetype_node_id`; it no longer invents one. Every transformable input is
lossless and has matching projections. Legacy numeric and significant-digit
profiles retain protective rejection of the two IPS inputs with colliding codes.

The wheel's `kehrnel.engine.domains.openehr.testing` bundle contains 16 composition
examples, 11 distinct OPT files and 147 AQL cases, including valid synthetic v1/v2
composition/OPT pairs. The query matrix covers both patient scopes, cross-template
shared/optional paths, operators/functions, aggregation, ordering/pagination,
parameters, canonical objects and deliberate compiler rejections. The standalone
runner and API feature-mode tags are documented in the bundle README.

## Measurements

Identical forty-composition public-fixture datasets were used on localhost MongoDB
8.0.17. Queries had five warmups and twenty measured runs. These small local
measurements illustrate repair overhead; they do not predict 100k–10M performance,
production concurrency or Atlas Search behavior.

| Metric | Reference | Repaired |
| --- | ---: | ---: |
| Transform p50 / p95, ms | 0.350 / 0.552 | 0.339 / 0.467 |
| Reconstruction p50 / p95, ms | 0.245 / 0.269 | 0.262 / 0.289 |
| Primary projection p50 / p95, ms | 0.171 / 0.218 | 0.269 / 0.308 |
| Auxiliary rebuild p50 / p95, ms | 0.078 / 0.116 | 0.264 / 0.314 |
| Patient query p50 / p95, ms | 1.738 / 2.128 | 2.127 / 2.591 |
| Cross-patient query p50 / p95, ms | 2.470 / 2.740 | 3.222 / 3.838 |
| Transform throughput, compositions/s | 2,633 | 2,732 |
| Base + Search uncompressed BSON, bytes | 275,610 | 276,570 |
| Index size per collection, bytes | 24,576 | 24,576 |
| Dictionary Python memory, bytes | 1,854 | 1,854 |

The filtered reference query returns the incorrect `before dialysis`; the repair
returns `during pregnancy` for every matching composition. Combined BSON increases
0.35%. The auxiliary rebuild now performs complete typed reconstruction, so its
old timing is not a measure of equivalent work. Index figures are tiny-dataset
physical pages, not a growth estimate. Full details are in the benchmark JSON.

## Replacement, detection and rollback

Create a new configured instance with the domain bundle's `config/new-store.json`.
Give the store a recognizable database name; its collections and dictionary belong
to that database, separate from configuration. Initialize an empty `_codes` and
trusted `_shortcuts`, register exact OPTs and analytics selections, then replay
original canonical or original STRUCTURED/FLAT inputs. Never copy old compressed
nodes/dictionaries into the new profile or change encoding in place.

Inventory the old configuration/profile, dictionary snapshot and template hashes.
Compare sampled or complete stored reconstructions to available original canonical
inputs. Flag variable-width AT codes that collide under numeric/significant-digit
encoding, inverse-shortcut tokens in business fields, collapsed archetype wrappers,
missing positional/attribute identities and nonmatching Search BSON/types. These
are detection candidates; an abbreviated business string alone cannot prove what
was originally authored.

Repair from original inputs with their exact OPTs. Already abbreviated historical
text, missing authored type markers and ambiguous selector spelling cannot be
safely inferred from lossy storage. If source data is unavailable, retain the old
store and report the unresolved records. Keep every version and original UID/EHR
association required by the operator's retention policy.

Before switching, verify counts, IDs, authored values, arrays, temporal precision,
query multisets/nulls, patient isolation, cross-template behavior and live/rebuilt
projection BSON. Ensure exact indexes and, separately, any required live Atlas
readiness. Switch the configured instance/store binding only after acceptance.
Retain the original instance/store for rollback; avoid concurrent divergent writes
or use an explicit replay log. Retire the old configured instance after cutover.
Deletion remains an operator action after retention and acceptance review.

## Reproduction and limits

The final real-MongoDB integration selection passed 141 tests, including both
shortcut modes of the 147-case domain catalog, extended public-corpus round trips,
occurrence correlation, stored queries, reconstructed RM objects and REST APIs.
The standalone catalog also passed all 147 expected outcomes in each shortcut
mode. Expected compiler rejections count as explicit negative cases, not successful
query execution.

The completed local wheel was installed in a disposable environment and exercised
outside the source checkout. Both 147-case catalog runs passed there as well;
its packaged source pin, AQL files, OPTs and upstream licenses were verified.
This is a local review artifact, not a published replacement for version 0.3.0.

The broad unit/contract run passed 2,811 tests and skipped 68. Its five remaining
failures exposed stale package-identity assertions and the reviewed source-profile
pin; those were corrected, and all 180 relevant identity, authorization and query
artifact checks then passed. The entire broad suite was not repeated after those
focused fixes.

```sh
PYTHONPATH=src:. python scripts/rps_public_integrity.py \
  --corpus-dir /tmp/openehr-public-corpus --download \
  --output /tmp/rps-integrity.json
PYTHONPATH=src:. python scripts/rps_public_integrity.py \
  --corpus-dir /tmp/openehr-public-corpus \
  --mongo-uri 'mongodb://127.0.0.1:27147/?replicaSet=integrity-test' \
  --output /tmp/rps-integrity-measured.json
```

Use `--reference c6eed38bd7edb58fa28d417bb0d36b8f612ee754` for the minimal in-process
reference module overlay; no duplicate checkout is required. Normal CI exercises
small public fixtures, generated shortcut properties and the existing tests tree.
`RPS_PUBLIC_CORPUS_DIR` opts into the extended public corpus test.

MongoDB 8.0.17 was reused for reproducibility and disk economy; Community 9.x was
not tested. Dynamic field lookup in selected-descendant correlation requires
MongoDB 7.2 or newer. Live Atlas Search candidates and another CDR implementation
were not executed. Canonical REST ingestion and reconstructed queries were tested
with both synthetic examples and two public examples across two patients.

The proposed domain-wide API lifecycle/strategy/scale benchmark is described in
`docs/domain-benchmark-design.md`. Its sandbox GUI job and 100k–10M tiers are not
implemented or executed by this repair.
