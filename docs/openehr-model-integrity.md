# openEHR model integrity and rollout

The RPS Dual model remains useful: retain the complete composition node array,
an optional Search projection, dictionary codes, and full occurrence ancestry.
This change repairs query semantics and ingestion coordination without rewriting
stored compositions. It is a release candidate, not a claim of complete AQL
conformance or a measured production speedup.

The Docusaurus [AQL 1.1.0 support matrix](website/docs/strategies/openehr/rps-dual/aql-support.md)
is the source-release inventory of language coverage and remaining gaps. The
December 17 specification pass adds the remaining core string functions,
numeric functions and execution-time UTC clocks, scalar comparisons in WHERE,
and quote-aware literal/comment parsing. Prepared compilation has a new revision
so existing cached plans cannot retain the earlier semantics. The manual is built
and delivered with the backend; its source update does not itself deploy a service.

The following expression pass adds public unary NOT, nullable predicate truth
tables, ordinary/prepared parameters in SELECT and scalar arguments, contextual
NOW/ISO/BSON date filtering and strict integer pagination. It prevents negation
from becoming a positive Search candidate and removes the public parser's sample
query fallback. The compiler revision changes again. Partial ISO and
submillisecond lexical temporal values remain unknown; complete zone-less values
use UTC. Mixed temporal sorting, full RM typing and vendor parity remain open.

## Encoded ancestry, not a navigable path

`p` is a leaf-first encoded ancestry key. For example, `-4:-3:31:24` identifies
an ELEMENT under its item tree, observation and composition. RM attribute edges
are carried separately; this key is not an openEHR identified path.

Use `:` for new RPS configurations. It is already the default. A separator does
not determine Search performance: `p` needs a `lucene.keyword` string mapping,
and token boundaries must be preserved. MongoDB `$regex`/`$regexMatch` and Atlas
Search `regex` use different grammars. The compiler escapes literal tokens for
MongoDB and removes anchors/noncapturing groups for Lucene's whole-term syntax.
Tests exercise `:`, `.`, `/`, `|` and `~` against MongoDB.

The IBM A/B/C/D convention is a reversible coding convention, not openEHR
semantics. It can be retained with its dictionary; it provides no demonstrated
query-speed advantage over integer codes. Existing compact-prefix fallback
conventions depend on the configured separator, so changing that setting alone
is unsafe. Preserve the source dictionary and encoding together. Dots inside
literal archetype IDs are no longer guessed to be ancestry boundaries; encoding
rejects a token that contains its chosen delimiter.

`pi` carries an occurrence index for every ancestry level (`-1` for a scalar
edge). Two nodes with the same `p` can belong to different observations or events.
Filters and projections must compare the corresponding `pi` suffix as well as
the ancestry key. IBM's legacy scalar `li` cannot provide this guarantee.
Legacy IBM writes remain compatible; new IBM collections can explicitly use
`fields.node.pi: "pi"` to store full chains. Do not rename `li` in place.

## Query behavior

- Each clinical candidate predicate keeps its own ancestry condition and value.
  Multiple values are never merged onto the first clinical leaf.
- Positive linear CONTAINS aliases bind occurrences even for composition-ID-only
  projections and COUNT(*). Exact WHERE checks run on those rows before aggregate
  evaluation, DISTINCT or pagination. Unconstrained COMPOSITION roots work.
- Positive AND/OR sibling branches bind independently within one composition,
  including separate aliases for the same archetype. AND combines matching
  occurrences under the same parent. OR combines optional complete branches,
  with nulls for absent operands, and requires at least one matching operand.
  COUNT(alias) ignores null bindings; COUNT(*) counts the resulting tuples.
- Projections and reusable node lookups preserve occurrence identity. An object
  keyed only by `p` cannot safely represent repeated nodes.
- COUNT(DISTINCT path) deduplicates values, including grouped COUNT projections.
  Empty aggregate input returns COUNT 0 and null for the other supported
  aggregates. MIN/MAX/SUM/AVG can accompany selected grouping columns and
  aggregates over other paths, including COUNT(*) and COUNT(bound_alias).
  Each path contributes its non-null values within the bound occurrence;
  independent paths do not multiply each other's counts. AVG weights numeric
  values, not per-observation averages. DISTINCT on non-COUNT aggregates remains
  unsupported. Repeated descendant cardinality still needs vendor comparison.
- Quoted numeric/boolean codes retain their string type. MATCHES sets retain
  scalar types. Literal strings beginning with `$` stay literal in expressions.
- An EHR equality inside OR does not restrict the whole query to that patient.
  AND binds more tightly than OR; parentheses override that precedence.
- CONTAINS retains and evaluates names, coded names, language and encoding
  comparisons on the bound occurrence. Comma shorthand and compound AND/OR
  conditions are supported with a fixed conjunctive archetype selector.
  String parameters for these predicates work in ordinary and prepared queries.
- NOT CONTAINS can appear beneath a composition or a repeated alias, including
  nested negative edges and AND/OR groups inside the excluded subtree. Each
  branch is tested against the same parent's complete ancestry and `pi` chain,
  including node predicates. Negative aliases cannot be projected or referenced
  in WHERE/ORDER BY outside that subtree, even after a second negative edge.
- Unsupported cross-composition joins, recursive same-archetype CONTAINS, version
  history predicates and Search sequence-token pagination fail explicitly.
  LIMIT/OFFSET operates after the query's row expansion or aggregation.
- Flat internal IR no longer invents sample-specific archetypes or aliases.
  Clinical aliases require raw AQL with explicit CONTAINS bindings.

Path-to-path comparisons and NOT CONTAINS are part of the official AQL language.
An EHRbase parity restriction is not evidence that they are proprietary syntax.
Kehrnel's existing public `extended` mode still controls admission for these
features; supported shapes and implementation limits remain separate from that
compatibility switch.

For example, `OBSERVATION o[openEHR-EHR-OBSERVATION.blood_pressure.v1, 'Home']`
now binds only observations named Home. A subsequent `NOT CONTAINS CLUSTER
d[openEHR-EHR-CLUSTER.device.v1]` excludes only Home observations containing
that device. A device under another observation does not exclude the row.

For compound exclusion, `o NOT CONTAINS (CLUSTER d[device_id] AND
CLUSTER s[sensor_id])` keeps an observation unless both descendants exist under
that observation. Replacing AND with OR excludes it when either exists.
`o NOT CONTAINS (CLUSTER d[device_id] NOT CONTAINS CLUSTER s[sensor_id])`
keeps observations with no device lacking a sensor, including observations with
no device at all. Here `device_id` and `sensor_id` stand for fixed archetype IDs.
These are existence tests; positive sibling aliases instead generate rows.

For example, `c CONTAINS (EVALUATION a[risk_id] AND EVALUATION b[risk_id])`
binds two independent evaluations under that composition. Three matching
evaluations yield nine tuples before WHERE; a comparison of `a` and `b` values
filters those tuples before projection, DISTINCT, aggregation and pagination.
There is no implicit rule that the two aliases must identify different objects.

Nested OR operands are isolated: in `(a CONTAINS b) OR d`, an `a` with no `b`
does not leak into a row supplied by `d`. Both `a` and `b` are null for that
missing branch. The join interpretation follows EHRbase's public
[containment construction](https://github.com/ehrbase/ehrbase/blob/1dd88e143051cfab939ce8e63009fb47d17fef09/aql-engine/src/main/java/org/ehrbase/openehr/aqlengine/asl/AslFromCreator.java);
the MongoDB tests verify results locally, not against a running vendor CDR.
Branched evaluation currently materializes per-composition binding combinations.
Large products can reach MongoDB expression/document memory limits; LIMIT is
applied after binding and does not bound that work. Performance and streaming
optimizations are deferred to the next performance pass.

CONTAINS node comparisons currently cover `name/value`,
`name/defining_code/code_string`, `name/defining_code/terminology_id/value`,
`language/code_string` and `encoding/code_string`. Other predicate paths,
AT-code class bindings and unconstrained clinical RM aliases remain explicit
unsupported cases. Composition bindings can omit the archetype selector.
These features require full `pi` chains; legacy IBM scalar `li` is insufficient.
Search may provide broad snapshot candidates; the same exact predicates run
after base-store hydration. Live Atlas/vendor parity remains to be measured.

## Search coverage and consistency

`collections.search.queryPolicy` defaults to `exact`. Patient and cohort reads
use the complete base store; a missing, curated, lagging or empty sidecar cannot
silently turn a matching cohort into an empty result. This can increase database
work for cohort queries. Benchmark representative datasets before promotion.

`indexed` is an explicit immutable-snapshot contract, not live read-after-write
consistency. It requires `coverageGeneration`, a ready attestation in
`_rps_search_coverage`, a matching normalized configuration digest, a matching
actual READY/queryable Search index digest, and coverage for clinical predicate
paths. The attestation also requires `immutable` and `complete_inventory`.
Both the base store and sidecar must refer to the same frozen generation.

No attestation is created automatically by this change. An operator must first
audit the complete composition inventory, every candidate field's values and
types, keyword ancestry mapping, `_id` indexing, join identities and index
catch-up. A document count alone is insufficient. The record's `paths` list uses
alias-free AQL paths; its `config_digest` and `index_digest` use the query-cache
`fingerprint` function. Do not attest ordinary curated mappings as complete.

Indexed execution checks admission on every request, including cached/prepared
plans. Numeric/boolean candidates bind ancestry and value in one embedded
document; text/negative/other predicates use broader candidates and exact checks
after loading the base composition. An exact recheck removes false positives;
it cannot repair documents already omitted by an incomplete Search index.
Live Atlas result equality and performance are not established by local tests.

## Ingestion and compatibility

New dictionary allocations are registered before compositions are stored.
Concurrent allocators use compare-and-swap revisions, reload and regenerate on
conflict. Known registered codes use the in-memory fast path. Code collisions
within or across the archetype/at-code namespaces fail before persistence.
Preview and synthetic dry-run transformations remain read-only.

Stop old dictionary writers before introducing the new writers: older code can
overwrite a revised dictionary without participating in its revision checks.
Never reassign an existing code. Audit legacy dictionaries before ingestion;
retain snapshots for existing stored data. A failed composition transaction may
leave unused registered codes, which is safe and preferable to undecodable data.

New BSON-coerced date/time values retain their original lexical representation
for reconstruction, including timezone and fractional precision. Existing data
cannot recover lexical precision that was previously discarded.

The specification adds recommended composition-ID and patient-timeline B-tree
indexes. It does not create them in production. Inspect the resolved field names,
existing indexes and execution statistics before applying an index plan.

## Staging and production sequence

1. Merge this stacked change into the Tieto format/prepared-query release branch,
   then merge the combined release PR to staging.
2. Deploy to staging with `queryPolicy: "exact"`. Audit dictionaries and stop old
   writers. Verify representative STRUCTURED/OPT round trips and result equality.
3. Run repeated-observation/event cases, patient and cohort queries, empty sets,
   aggregates, DISTINCT, named paths and negative predicates. Unsupported-query
   responses are intentional compatibility changes to review with clients.
4. Measure cold/warm compiler, database, embedded-runtime and HTTP latency
   separately at realistic concurrency. Apply justified indexes. Retain the
   exact route as the comparison baseline for any future certified Search lane.
5. For delimiter or IBM full-chain migration, ingest canonical data into a new
   collection with its own configuration/dictionary. Validate reconstruction and
   queries, then change activation. Keep the old collection for rollback.
6. Promote the same tested commits to production. This work does not deploy,
   rewrite Tieto data, issue a Search attestation or benchmark Tieto's live Atlas.

The test suite includes result-level tests against disposable MongoDB 8.0 and
unit checks for the API/runtime contracts, codecs, IBM full-chain reconstruction,
prepared queries and revoked Search coverage. Set `AQL_TEST_MONGO_URI` to run the
database tests locally; the Tieto CI workflow provisions MongoDB for them.

References: [openEHR AQL specification](https://specifications.openehr.org/releases/QUERY/latest/AQL.html),
[Atlas Search regex](https://www.mongodb.com/docs/atlas/atlas-search/regex/),
[embeddedDocument](https://www.mongodb.com/docs/atlas/atlas-search/embedded-document/),
[MongoDB single-document atomicity](https://www.mongodb.com/docs/manual/core/write-operations-atomicity/).
