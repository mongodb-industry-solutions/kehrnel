---
sidebar_position: 3
---

# Query Translation

\{kehrnel\} translates AQL (Archetype Query Language) queries into MongoDB Aggregation Pipelines (MQL).

## Translation Pipeline

```
┌─────────────────────────────────────────────────────────────┐
│                      AQL Query                              │
│  SELECT c/uid/value, o/data/events/data/items[at0004]/value │
│  FROM EHR e CONTAINS COMPOSITION c CONTAINS OBSERVATION o   │
│  WHERE o/data/.../magnitude > 140                           │
└─────────────────────────────────────────────────────────────┘
                            │
                            ▼
┌─────────────────────────────────────────────────────────────┐
│                      AQL Parser                             │
│  Parse → AST (Abstract Syntax Tree)                         │
└─────────────────────────────────────────────────────────────┘
                            │
                            ▼
┌─────────────────────────────────────────────────────────────┐
│                   Path Encoder                              │
│  Reverse paths, encode archetypes, encode at-codes          │
│  content[0]/data/events[0]/items[at0004] → 13.12.11.-4      │
└─────────────────────────────────────────────────────────────┘
                            │
                            ▼
┌─────────────────────────────────────────────────────────────┐
│                   Strategy Router                           │
│  Has ehr_id? → $match (B-tree)                              │
│  No ehr_id?  → $search (Atlas Search)                       │
└─────────────────────────────────────────────────────────────┘
                            │
              ┌─────────────┴─────────────┐
              ▼                           ▼
┌─────────────────────────┐   ┌─────────────────────────┐
│   $match Pipeline       │   │   $search Pipeline      │
│   (compositions_rps)    │   │   (compositions_search) │
└─────────────────────────┘   └─────────────────────────┘
```

## Strategy Selection

### Patient-Scoped ($match)

When `ehr_id` is known, the query targets `compositions_rps`:

```javascript
// AQL: WHERE e/ehr_id/value = 'patient-001'
[
  { "$match": { "ehr_id": "patient-001" } },
  { "$match": { "n.13.12.11.-4.v.m": { "$gt": 140 } } },
  { "$project": { "uid": "$_id", "magnitude": "$n.13.12.11.-4.v.m" } }
]
```

### Cross-Patient ($search)

Without `ehr_id`, the query uses Atlas Search on `compositions_search`:

```javascript
[
  {
    "$search": {
      "index": "search_nodes_index",
      "compound": {
        "must": [
          {
            "embeddedDocument": {
              "path": "sn",
              "operator": {
                "compound": {
                  "must": [
                    { "text": { "path": "sn.p", "query": "13.12.11.-4" } },
                    { "range": { "path": "sn.data.m", "gt": 140 } }
                  ]
                }
              }
            }
          }
        ]
      }
    }
  }
]
```

## Path Translation

### FROM/CONTAINS Clause

```aql
FROM EHR e
CONTAINS COMPOSITION c[openEHR-EHR-COMPOSITION.encounter.v1]
  CONTAINS OBSERVATION o[openEHR-EHR-OBSERVATION.blood_pressure.v2]
```

Produces archetype constraints:
- Template lookup for `encounter.v1` → tid filter
- Archetype ID `blood_pressure.v2` → archetype code `42`

### SELECT Paths

```aql
SELECT o/data/events/data/items[at0004]/value/magnitude AS systolic
```

Path transformation:
1. Parse: `o/data/events/data/items[at0004]/value/magnitude`
2. Resolve alias `o` → `openEHR-EHR-OBSERVATION.blood_pressure.v2`
3. Encode path: `n.13.12.11.-4.v.m`

### WHERE Predicates

```aql
WHERE o/data/events/data/items[at0004]/value/magnitude > 140
```

Translated to:
- $match: `{ "n.13.12.11.-4.v.m": { "$gt": 140 } }`
- $search: `{ "range": { "path": "sn.data.m", "gt": 140 } }`

## Supported AQL Features

Last audited: 2026-07-10, against the RPS Dual compiler, the unit test suite,
and the sibling `ehrbase-mongodb` parity workspace.

\{kehrnel\} has two AQL compatibility tracks:

- `parity` is the default public behavior. It intentionally follows upstream
  EHRbase behavior, including rejecting features that EHRbase rejects.
- `extended` is opt-in with `X-AQL-Feature-Mode: extended`. It exposes
  Mongo-native capabilities that are useful in Kehrnel but are not part of the
  upstream-compatible default.

The `ehrbase-mongodb` Java facade does not implement AQL semantics itself. Its
standard endpoint, `POST /rest/openehr/v1/query/aql`, forwards to Kehrnel's
runtime contract and passes the feature mode through. Its parity repository uses
upstream EHRbase as the black-box reference target.

### Compatibility Matrix

Status legend:

- <span className="badge badge--success">Supported</span> implemented and validated for the stated scope
- <span className="badge badge--warning">Partially supported</span> implemented for useful shapes, with documented scope limits
- <span className="badge badge--danger">Not supported</span> not available as a public AQL feature today

| AQL capability | Kehrnel status | EHRbase-MongoDB / upstream comparison | Notes |
| --- | --- | --- | --- |
| Public AQL execution | <span className="badge badge--success">Supported</span> | EHRbase-MongoDB forwards to Kehrnel | Direct Kehrnel endpoints, the internal runtime contract, and the Java facade all route to the same Kehrnel AQL engine. |
| `SELECT` path projections | <span className="badge badge--success">Supported</span> | Parity-covered for laboratory cases | Supports EHR paths, composition metadata, version metadata, and archetype paths through encoded node lookup. Current immunization projection parity cases in the sibling workspace remain a visible growth area. |
| `AS` aliases | <span className="badge badge--success">Supported</span> | Supported | Output columns use explicit aliases. Kehrnel can generate fallback names, but public examples should prefer `AS`. |
| `SELECT DISTINCT` | <span className="badge badge--success">Supported</span> | Parity-covered | Implemented after projection with `$group` and `$replaceRoot`. |
| `COUNT(...)` | <span className="badge badge--success">Supported</span> | Existing parity cases plus local result tests | Supports `COUNT(*)`, bound-alias counts, `COUNT(path)` and `COUNT(DISTINCT path)`, alongside other aggregates and selected grouping columns. |
| `MIN(...)`, `MAX(...)`, `SUM(...)`, `AVG(...)` | <span className="badge badge--success">Supported</span> | New multi-path cases result-tested locally | Full AQL path arguments; different paths contribute independently within each bound occurrence. AVG weights numeric values. Non-COUNT DISTINCT remains unsupported. |
| Mixed aggregate + non-aggregate projections | <span className="badge badge--success">Supported</span> | Live vendor comparison pending | Selected non-aggregate columns define the grouping key for COUNT/MIN/MAX/SUM/AVG. Exact evaluation follows base-store hydration for indexed Search. Null-only groups retain their row count and return null for value aggregates. |
| `FROM EHR e CONTAINS COMPOSITION c` | <span className="badge badge--success">Supported</span> | Supported | Standard root shape for direct Kehrnel and facade AQL. |
| `CONTAINS VERSION v CONTAINS COMPOSITION c` | <span className="badge badge--success">Supported</span> | Used by Kehrnel beyond the main sibling parity lane | Supports `v/commit_audit/time_committed/value` filtering, projection, and ordering. |
| Linear nested `CONTAINS` chains | <span className="badge badge--success">Supported</span> | Upstream supports this class | Optimized structural matching is strongest for archetype-predicate chains such as `COMPOSITION -> SECTION -> EVALUATION -> CLUSTER`. |
| Compound sibling `CONTAINS` aliases | Supported within one composition | Standard AQL; MongoDB results verified locally | AND combines independent occurrences; OR preserves absent complete branches as nulls. Same-archetype siblings, nested branches, name predicates and negative subtrees retain full parent `pi` correlation. Cross-composition joins remain unsupported. |
| Archetype predicates in `CONTAINS` | <span className="badge badge--success">Supported</span> | Supported | Shortened-path execution resolves archetype IDs through the codes dictionary. |
| `CONTAINS` name predicates | Partially supported | Standard AQL capability; result-tested locally | Names, coded names, language/encoding comparisons and compound AND/OR conditions preserve occurrence identity. Fixed archetype selectors and full `pi` are required for clinical aliases. |
| `NOT CONTAINS` | Partially supported | Official AQL syntax; result-tested locally | Extended mode supports nested negative edges and AND/OR groups inside an excluded subtree, including exclusions within positive branches. Each existence test retains parent ancestry and full `pi`. Recursive same-archetype bindings remain unsupported. |
| Patient-scoped queries | <span className="badge badge--success">Supported</span> | Parity-covered | An explicit EHR id uses the composition collection and `$match`. |
| Cohort / cross-patient queries | Supported | Exact-store baseline | Uses the complete base store by default. Indexed execution requires a certified immutable snapshot. |
| Search table / sidecar execution | Partially supported | Explicit snapshot contract | Requires ready coverage and an actual matching index; cached and prepared execution recheck admission. No live Atlas conformance claim. |
| Query parameters (`$name`) | <span className="badge badge--success">Supported</span> | Parity-covered | Missing parameters fail before execution. |
| Literal comparisons (`=`, `!=`, `>`, `<`, `>=`, `<=`) | <span className="badge badge--success">Supported</span> | Parity-covered | Handles EHR-level, composition metadata, version commit-time, and node-value predicates. |
| Path-to-path comparisons | Partially supported | Official AQL syntax; upstream parity varies | Extended mode retains the public compatibility gate. Linear and sibling-bound paths use exact occurrence correlation within one composition. |
| Adverse-reaction sibling comparison query | Supported shape | Vendor comparison pending | Independent evaluation aliases can compare their code/value paths in extended mode. Compilation and repeated-occurrence result tests cover this binding mechanism. |
| `AND` / `OR` | <span className="badge badge--success">Supported</span> | Parity-covered; precedence result-tested locally | AND binds before OR; parentheses override precedence. Includes mixed EHR-level and composition-level `OR` branches. |
| `LIKE` | <span className="badge badge--success">Supported</span> | Parity-covered | Uses AQL wildcards: `*` for zero-or-more characters and `?` for one character. |
| `MATCHES {...}` | <span className="badge badge--success">Supported</span> | Parity-covered | Current scope is literal value-set matching, not terminology-service expansion. |
| `EXISTS` / `NOT EXISTS` | <span className="badge badge--success">Supported</span> | Upstream/default parity rejects it | Available in `extended` mode for match and search execution. |
| `ORDER BY` full AQL paths | <span className="badge badge--success">Supported</span> | Parity-covered | Supports multiple order expressions and `ASC`/`DESC`. Projection aliases are intentionally rejected to match upstream behavior. |
| `LIMIT` / `OFFSET` | <span className="badge badge--success">Supported</span> | Parity-covered | Runtime pagination may cap very large limits to the configured page size. Offset-only runtime requests require a fetch/limit. Deprecated `TOP` is intentionally rejected; use `LIMIT`. |
| `LET` expressions | <span className="badge badge--warning">Partially supported</span> | Not parity-covered | Internal transformer scaffolding exists, but this is not yet a recommended public AQL feature. |
| Deterministic string functions | <span className="badge badge--success">Supported</span> | Upstream support is implementation-dependent | Supports `LENGTH(path_or_literal)`, `SUBSTRING(path_or_literal, position, length)`, and `CONCAT(...)` in projections on match and search pipelines. `SUBSTRING` uses openEHR's 1-based position wording and compiles to MongoDB's zero-based `$substrCP`. |
| Date/time and terminology functions | <span className="badge badge--danger">Not supported</span> | Upstream support is implementation-dependent | Examples not currently targeted: `NOW`, `CURRENT_DATE_TIME`, and terminology expansion helpers. |

### Semantics and implementation boundaries

The [official AQL specification](https://specifications.openehr.org/releases/QUERY/latest/AQL.html)
includes path-to-path comparisons and NOT CONTAINS. The existing `extended` flag
is a Kehrnel compatibility policy, not a definition of standard AQL syntax.

Cross-composition joins, recursive same-archetype aliases, unsupported node predicate
paths, VERSION history predicates and Search sequence-token paging currently
fail explicitly. Supported CONTAINS name/code predicates preserve the full
occurrence chain and accept ordinary/prepared string parameters. COUNT(DISTINCT path)
is supported. Filtering precedes aggregation and pagination on the bound rows.
Aggregates over repeated descendant paths preserve the existing per-binding
value model; compare these cardinalities with Better/EHRbase before claiming parity.
Sibling bindings require shortened storage with full `pi`. COUNT(alias) excludes
null OR operands; COUNT(*) includes every resulting tuple. Large sibling products
are currently materialized within each composition and can reach MongoDB memory
limits; LIMIT does not cap the work needed to construct them. Performance work
is deferred; no speedup is claimed for this functionality pass.
See [model integrity and rollout](https://github.com/mongodb-industry-solutions/kehrnel/blob/codex/aql-integrity/docs/openehr-model-integrity.md).

### Current Parity Snapshot

The sibling `ehrbase-mongodb` parity suite previously recorded coverage for the
following cases. That historical snapshot must be rerun against this release;
compile-only assertions do not establish result conformance:

- patient-scoped and cross-patient laboratory queries
- cohort queries using the search sidecar
- query parameters
- `DISTINCT`
- `COUNT`, `MIN`, `MAX`, `SUM`, and `AVG` aggregate-only result sets
- `LIKE` and `MATCHES`
- mixed EHR-level/composition-level `OR`
- negative compatibility cases for `TOP` and `ORDER BY` alias

The Kehrnel unit and MongoDB result suites now additionally cover:

- grouped COUNT/MIN/MAX/SUM/AVG, independent paths, null groups and weighted AVG
- nested NOT CONTAINS and boolean groups under a negative edge
- independent same-archetype siblings, nested AND/OR joins, nullable counts,
  parent/composition isolation, prepared binding and public API comparisons
- AND/OR precedence and pagination after aggregation
- deterministic string projection functions: `LENGTH`, `SUBSTRING`, and `CONCAT`

Growth areas visible in that parity workspace:

- close the remaining immunization cross-patient projection gaps
- compare grouped/multi-path aggregates and repeated descendant cardinalities with vendor results
- compare nested/compound negative containment with vendor results
- add date/time and terminology-aware built-in functions once their runtime semantics are explicit
- retain explicit compatibility-mode admission while expanding result-level tests

### Recommended Support Roadmap

1. **Promote extension coverage into the product parity suite.** Add the
   adverse-reaction sibling-comparison query as an `extended` case in
   `ehrbase-mongodb`, with a default-mode rejection assertion and exact expected
   rows in extended mode. Compare nested AND/OR, null branches and tuple counts.
2. **Validate negative containment parity.** Compare nested negative edges and
   compound exclusions against repeated-instance fixtures in Better/EHRbase.
3. **Validate grouped aggregates at scale.** Compare independent path counts,
   weighted averages, null groups and repeated descendant cardinalities with
   vendor results, then measure database work for realistic cohort sizes.
4. **Add date/time and terminology function lanes.** Deterministic string
   helpers are supported now; move to current-time and terminology-aware
   functions once the expansion source and reproducibility semantics are
   explicit.
5. **Generate more compound-containment cases.** Use the same seed packs to
   generate sibling-alias, repeated-archetype, and path-to-path comparisons so
   regressions are caught before customers find them.

## Debug Endpoints

### View Generated Pipeline

```bash
RUNTIME_URL="${RUNTIME_URL:-http://localhost:8080}"

curl -X POST "${RUNTIME_URL}/api/domains/openehr/query/aql/mql" \
  -H "Content-Type: text/plain" \
  -d "SELECT c/uid/value FROM EHR e CONTAINS COMPOSITION c"
```

Response includes:
- Original AQL
- Parsed AST
- Generated MQL pipeline

### View Strategy Decision

```bash
RUNTIME_URL="${RUNTIME_URL:-http://localhost:8080}"

curl "${RUNTIME_URL}/api/domains/openehr/query/strategy/info?ehr_id=patient-001"
```

## Performance Characteristics

### Patient-Scoped

- Index: B-tree on `ehr_id`
- Complexity: O(log n) for lookup + O(compositions per patient)
- Typical: 5ms median

### Cross-Patient

- Index: Atlas Search
- Complexity: O(log n) for search
- Typical: 13ms median

## Related

- [AQL to MQL Concepts](/docs/concepts/aql-to-mql) - Detailed translation rules
- [Data Model](/docs/strategies/openehr/rps-dual/data-model) - Storage structure
- [Query API](/docs/api/overview) - API reference (see ReDoc)
