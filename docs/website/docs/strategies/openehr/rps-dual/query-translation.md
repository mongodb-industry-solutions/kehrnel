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
| `COUNT(...)` | <span className="badge badge--success">Supported</span> | Parity-covered | Supports row-count aggregates such as `COUNT(*)`, `COUNT(e)`, `COUNT(c)`, and version-alias count forms. Count-plus-row projections are supported by grouping on the selected non-aggregate columns. |
| `MIN(...)`, `MAX(...)`, `SUM(...)`, `AVG(...)` | <span className="badge badge--success">Supported</span> | Parity-covered for current laboratory aggregate cases | Supported for aggregate result sets over full AQL path arguments. Multiple value aggregates are supported when they resolve to the same source path. |
| Mixed aggregate + non-aggregate projections | <span className="badge badge--success">Supported</span> | EHRbase-MongoDB records upstream behavior as partial | Supports grouped `COUNT(*)`, `COUNT(e)`, `COUNT(c)`, and `COUNT(v)` projections on both match and search pipelines. The selected non-aggregate columns define the grouping key. Mixed path-based aggregates such as `MIN(path) + c/name/value` remain the next expansion. |
| `FROM EHR e CONTAINS COMPOSITION c` | <span className="badge badge--success">Supported</span> | Supported | Standard root shape for direct Kehrnel and facade AQL. |
| `CONTAINS VERSION v CONTAINS COMPOSITION c` | <span className="badge badge--success">Supported</span> | Used by Kehrnel beyond the main sibling parity lane | Supports `v/commit_audit/time_committed/value` filtering, projection, and ordering. |
| Linear nested `CONTAINS` chains | <span className="badge badge--success">Supported</span> | Upstream supports this class | Optimized structural matching is strongest for archetype-predicate chains such as `COMPOSITION -> SECTION -> EVALUATION -> CLUSTER`. |
| Compound sibling `CONTAINS` aliases | Not supported | Standard AQL capability; implementation boundary | Rejected until independent alias-row bindings are implemented. Earlier compile-only coverage did not establish correct repeated-instance results. |
| Archetype predicates in `CONTAINS` | <span className="badge badge--success">Supported</span> | Supported | Shortened-path execution resolves archetype IDs through the codes dictionary. |
| `CONTAINS` name predicates | Partially supported | Standard AQL capability; result-tested locally | Names, coded names, language/encoding comparisons and compound AND/OR conditions preserve occurrence identity. Fixed archetype selectors and full `pi` are required for clinical aliases. |
| Basic `NOT CONTAINS` | Partially supported | Official AQL syntax; upstream parity varies | One negated edge in extended mode, beneath a composition or repeated alias, with a linear excluded subtree and supported node predicates. Multiple negated edges and branched subtrees remain unsupported. |
| Patient-scoped queries | <span className="badge badge--success">Supported</span> | Parity-covered | An explicit EHR id uses the composition collection and `$match`. |
| Cohort / cross-patient queries | Supported | Exact-store baseline | Uses the complete base store by default. Indexed execution requires a certified immutable snapshot. |
| Search table / sidecar execution | Partially supported | Explicit snapshot contract | Requires ready coverage and an actual matching index; cached and prepared execution recheck admission. No live Atlas conformance claim. |
| Query parameters (`$name`) | <span className="badge badge--success">Supported</span> | Parity-covered | Missing parameters fail before execution. |
| Literal comparisons (`=`, `!=`, `>`, `<`, `>=`, `<=`) | <span className="badge badge--success">Supported</span> | Parity-covered | Handles EHR-level, composition metadata, version commit-time, and node-value predicates. |
| Path-to-path comparisons | Partially supported | Official AQL syntax; upstream parity varies | Extended mode retains the public compatibility gate. Supported linear-bound paths use exact occurrence correlation; branched aliases are rejected. |
| Adverse-reaction sibling comparison query | Not supported | Independent alias-row binding is pending | Rejected explicitly rather than returning an uncorrelated pair. |
| `AND` / `OR` | <span className="badge badge--success">Supported</span> | Parity-covered | Includes mixed EHR-level and composition-level `OR` branches. |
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

Branched/recursive aliases, multiple negated edges, unsupported node predicate
paths, VERSION history predicates and Search sequence-token paging currently
fail explicitly. Supported CONTAINS name/code predicates preserve the full
occurrence chain and accept ordinary/prepared string parameters. COUNT(DISTINCT path)
is supported. Filtering precedes aggregation and pagination on the bound rows.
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

The Kehrnel unit suite now additionally covers:

- grouped `COUNT` result sets with selected non-aggregate columns
- deterministic string projection functions: `LENGTH`, `SUBSTRING`, and `CONCAT`

Growth areas visible in that parity workspace:

- close the remaining immunization cross-patient projection gaps
- broaden mixed aggregate result sets from grouped row counts to path-based value aggregates
- expand `NOT CONTAINS` from one occurrence-scoped linear negated edge to multiple edges and branched subtrees
- add date/time and terminology-aware built-in functions once their runtime semantics are explicit
- retain explicit compatibility-mode admission while expanding result-level tests

### Recommended Support Roadmap

1. **Promote extension coverage into the product parity suite.** Add the
   adverse-reaction sibling-comparison query as an `extended` case in
   `ehrbase-mongodb`, with a default-mode rejection assertion and an
   extended-mode unsupported assertion until independent alias-row binding is implemented.
2. **Broaden `NOT CONTAINS`.** Move from one linear negated edge to multiple
   negated edges, then to compound sibling negation shapes.
3. **Finish path-based mixed aggregate projections.** Grouped row counts are
   supported now; the next step is `MIN(path)`, `MAX(path)`, `SUM(path)`, and
   `AVG(path)` combined with selected grouping columns.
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
