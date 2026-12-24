---
sidebar_position: 4
title: AQL Support Matrix
---

# AQL Support Matrix

RPS Dual supports AQL for both **individual-patient queries and cross-patient
cohort analysis**. Applications can combine clinical containment, occurrence-aware
filtering, aggregation, scalar functions and prepared parameters through the same
openEHR query API.

## What you can query today

| Capability | Available features |
| --- | --- |
| Patient and cohort retrieval | EHR-scoped queries or queries across the composition store, with the same occurrence-correlation rules. |
| Clinical structure | Nested `CONTAINS`, sibling `AND` / `OR` branches, fixed archetype bindings, identified paths and name/code predicates. |
| Filtering | Typed comparisons, `AND`, `OR`, unary `NOT`, `LIKE` and literal-set `MATCHES`; extended mode adds existence tests, path comparisons and negative containment. |
| Results and analysis | Leaf projections, explicit column aliases, `DISTINCT`, multi-path sorting, pagination, counts, distinct counts, minimum, maximum, sum and average. |
| Expressions | String, numeric and current-time functions, including nested scalar expressions in projections and comparisons. |
| Query reuse | Bound parameters and prepared execution for supported predicate, scalar, projection and containment-name parameters. |

The detailed tables describe the supported scope and implementation choices for
each feature, with [known limitations and remaining work](#known-limitations-and-remaining-work)
collected below. The reference is the stable
[openEHR AQL 1.1.0 specification](https://specifications.openehr.org/releases/QUERY/Release-1.1.0/AQL.html);
the implementation audit was completed on **23 December 2026**.

**Supported** means implemented and tested for the scope shown.
**Supported with limits** identifies a capability with a narrower operand,
binding or type contract. Ordinary implementation choices, such as BSON numeric
ranges or UTC clock output, are described alongside the feature. Test evidence
distinguishes MongoDB result checks from parser/compiler checks.

## Execution scope and compatibility

The same exact evaluator serves patient-filtered and cross-patient queries.
An EHR filter narrows the base-store scan; omitting it does not relax occurrence
correlation. Clinical bindings in this matrix use shortened RPS storage with
the complete `pi` occurrence chain. IBM deployments need full occurrence identity
enabled and existing data migrated before using these binding guarantees.

The public API defaults to `parity` mode. `X-AQL-Feature-Mode: extended` enables
`EXISTS`, `NOT EXISTS`, path-to-path comparisons and `NOT CONTAINS`. These are
**standard AQL features**; the mode is a Kehrnel compatibility policy, not a
definition of what belongs to AQL. Core scalar functions are available in either mode.

| Execution capability | Status | Scope and evidence |
| --- | --- | --- |
| Patient-filtered AQL | Supported | EHR identifier narrows `compositions_rps`; MongoDB result tests cover repeated occurrences, predicates, aggregates and paging. |
| Cross-patient AQL | Supported | Complete base store by default; same row semantics. This is cohort evaluation, not a cross-composition join. |
| Indexed Atlas Search candidates | Supported with limits | Explicit immutable, complete snapshot with verified configuration/index digests; hydration and exact evaluation precede aggregation/paging. Admission is rechecked for cached/prepared plans. Local tests do not establish live Atlas conformance. |
| Prepared queries | Supported with limits | Typed predicate, scalar-function and SELECT parameters, plus selected containment string parameters; handles are worker-local. Unsupported parameter locations are listed below. |

## Syntax, values and parameters

References: specification [§3.1–3.7](https://specifications.openehr.org/releases/QUERY/Release-1.1.0/AQL.html#_aql_syntax_description),
[§3.11–3.12](https://specifications.openehr.org/releases/QUERY/Release-1.1.0/AQL.html#_literals)
and [§6 grammar](https://specifications.openehr.org/releases/QUERY/Release-1.1.0/AQL.html#_aql_syntax_specification).

| Primitive | Status | Scope and evidence |
| --- | --- | --- |
| Keywords, whitespace, parentheses | Supported | Boolean grouping and keyword case handling tested. Use uppercase RM class names and consistent alias case; complete case-insensitive variable handling is not established. |
| `-- ` line comments | Supported | Removed outside quoted strings; whitespace/comment markers inside strings are preserved. Parser and result tests. |
| Integer and real literals | Supported within BSON range | Signed integers, decimals and exponent notation; integers are limited to signed 64-bit and real values must be finite. Out-of-range literals fail before execution. |
| Boolean literals | Supported | Case-insensitive `true`/`false`, retained as booleans in projections and function arguments. |
| String literals | Supported | Single/double quotes, empty strings, escaped quotes, Unicode, significant whitespace and leading `$` tested. Full grammar escape coverage remains to be audited; raw line breaks are rejected. |
| `NULL` | Supported with limits | Exact scalar/leaf comparisons preserve unknown through NOT/AND/OR; WHERE retains only true. Missing/null paths and truth tables are result-tested. String-function conversion and general RM typing still have limits. Do not assume SQL `IS NULL` syntax. |
| Date/time/datetime values | Supported with limits | Contextual filtering compares BSON dates and complete extended ISO dates/datetimes, including offsets and NOW. Zone-less complete values use UTC. `c/context/start_time/value` projects the original timestamp text when available in RPS; older projections and `SELECT DISTINCT` fall back to the BSON date. Basic/partial ISO forms, time-only values, submillisecond comparison precision and general RM temporal typing remain open. |
| Primitive path projections | Supported with limits | Composition metadata, EHR ID, version commit time and dictionary-resolved clinical leaves. The complete EHR/RM attribute surface is not covered. |
| Archetype and AT-code path selectors | Supported with limits | Fixed archetypes and supported identified paths resolve through dictionaries. Arbitrary predicates, dynamic selectors and every RM path form are not covered. |
| Identified-path name selectors | Supported with limits | Supported `name/value` forms retain ancestor occurrence identity. Coded-name predicates on arbitrary identified paths are not yet generalised. |
| `$parameter` in comparison predicates | Supported within typed contract | Ordinary/prepared numeric and string predicates tested, including a function result compared with a numeric parameter. Missing/type-invalid parameters fail. |
| Parameters in containment names | Supported with limits | Ordinary/prepared supported string comparisons; archetype identifiers must be fixed. |
| Parameters in scalar arguments and SELECT | Supported within scalar contract | Ordinary and typed prepared parameters, including nested functions on either side of a comparison; values are bound as data, never interpolated into AQL. Object/list expression parameters are rejected. Prepared boolean/list parameters and date-looking strings under the string type remain unsupported. |
| Parameters in LIMIT/OFFSET | Supported with limits | Ordinary execution validates bound integer values before compilation. Prepared pagination remains fixed because changing it can change the plan structure. |

## Bindings and containment

Reference: [§3.6 predicates and §3.13.2 FROM](https://specifications.openehr.org/releases/QUERY/Release-1.1.0/AQL.html#_from_syntax).

| Binding | Status | Scope and evidence |
| --- | --- | --- |
| `FROM EHR e CONTAINS COMPOSITION c` | Supported | One composition at a time; clinical bindings may be nested beneath it. |
| Linear nested clinical `CONTAINS` | Supported within fixed archetypes | Full parent ancestry and `pi` correlation; bindings contribute rows even if their aliases are not selected. |
| Sibling `CONTAINS (… AND …)` | Supported within one composition | Independent occurrences, including same-archetype siblings; result tests cover products and composition isolation. |
| Sibling `CONTAINS (… OR …)` | Supported within one composition | Absent complete branches produce null bindings. At least one complete branch must match; partial branches cannot leak descendants. |
| Containment name/code predicates | Supported with limits | Names, coded names, language/encoding comparisons and compound AND/OR predicates tested; clinical aliases still require a fixed archetype. |
| Nested `NOT CONTAINS` and excluded AND/OR groups | Supported with limits; extended mode | Parent-correlated existence, including exclusions in positive sibling branches. Negative aliases cannot be referenced outside their exclusion. Root-only EHR negation is not supported. |
| `VERSION v CONTAINS COMPOSITION c` | Supported with limits | Available composition version metadata, including commit time; not a general version-history store. |

## Operators and result clauses

References: [§3.8 operators](https://specifications.openehr.org/releases/QUERY/Release-1.1.0/AQL.html#_operators),
[§3.10 expressions](https://specifications.openehr.org/releases/QUERY/Release-1.1.0/AQL.html#_identified_expression),
[§3.13 query structure](https://specifications.openehr.org/releases/QUERY/Release-1.1.0/AQL.html#_query_structure)
and [§4 result structure](https://specifications.openehr.org/releases/QUERY/Release-1.1.0/AQL.html#_result_structure).

| Feature | Status | Scope and evidence |
| --- | --- | --- |
| `=`, `!=`, `>`, `>=`, `<`, `<=` with literal operands | Supported within typed leaf scope | Exact row filtering for clinical leaves; metadata and clinical coverage tested. Full RM-type coercion is not implied. |
| Path-to-path comparison | Supported with limits; extended mode | Correlated linear and independent sibling bindings inside one composition. Repeated unbound descendant cardinalities need further vendor comparison. |
| Scalar function comparisons in `WHERE` | Supported with limits | Functions on either side, nested arguments and bound clinical paths. Comparisons run before aggregation/paging. Selected descendant paths bind their exact occurrences; scalar functions use those bindings. WHERE-only paths retain their bound-alias existence contract. |
| `AND`, `OR`, parentheses | Supported within predicate scope | NOT binds before AND, which binds before OR. Grouping, nullable truth tables and mixed EHR/clinical predicates are result-tested. |
| General unary `NOT(expression)` | Supported within predicate scope | Parenthesised expressions, repeated NOT, scalar functions and path comparisons retain unknown values and occurrence identity. NOT itself is available in both modes; operators inside it retain their existing mode requirements. |
| `EXISTS`, `NOT EXISTS` | Supported with limits; extended mode | Supported leaf existence respects the bound occurrence and requested value, not merely the presence of an ELEMENT. |
| `LIKE` | Supported with limits | AQL `*`/`?` wildcards on supported paths. Function-valued LIKE operands and exhaustive escaping are not supported contracts. |
| `MATCHES` literal sets | Supported within leaf scope | Quoted strings, numeric/boolean/null set members are parsed; exact clinical comparison uses bound occurrences. Null semantics remain subject to the limitation above. |
| `SELECT`, explicit `AS` aliases | Supported within projection scope | Prefer explicit aliases, including for literals/functions. Duplicate output names and all alias lexical forms are not conformance-tested. |
| `SELECT DISTINCT` | Supported | Applied after exact filtering and projection, before pagination. |
| `ORDER BY` identified paths | Supported within path scope | Multiple expressions; `ASC`, `DESC`, `ASCENDING`, `DESCENDING`. Selected and applicable unselected path sorting tested. Mixed lexical/BSON temporal representations are not normalised for sorting. |
| `LIMIT … OFFSET …` | Supported within runtime caps | Bound rows are paginated after exact filtering/grouping. Positive LIMIT and non-negative OFFSET require integers within signed 64-bit range; fractional, boolean, malformed and offset-only requests fail. Runtime page caps still apply. |
| Result columns and rows | Supported with limits | API returns column metadata and ordered values; leaf/scalar results are the validated contract. Selected locatables and complete compositions are reconstructed from the exact source snapshot; RM-object DISTINCT/grouping/sorting remain unsupported. |

`GROUP BY`, `HAVING`, SQL `JOIN`, `LET`, `ORDER BY` projection aliases and Search
sequence-token paging are not required AQL 1.1.0 clauses. Their absence must not
be counted as a missing core AQL primitive. SQL-style arithmetic expressions are
not promised; use the standard numeric functions below.

## Functions

Reference: [§3.9](https://specifications.openehr.org/releases/QUERY/Release-1.1.0/AQL.html#_functions).
The following aggregate, string, numeric and clock functions are available.
Operand and type details follow the table; terminology operations are listed
under known limitations.

| Function | Status | Behaviour / evidence |
| --- | --- | --- |
| `COUNT(*)`, `COUNT(expression)` | Supported with limits | Counts bound tuples, non-null aliases or supported value paths; nullable OR operands are excluded from alias counts. Arbitrary expression arguments remain unsupported. |
| `COUNT(DISTINCT path)` | Supported within path scope | Distinct non-null values; MongoDB results tested. |
| `MIN(path)`, `MAX(path)`, `SUM(path)`, `AVG(path)` | Supported within path scope | Independent sources and implicit grouping by selected non-aggregate columns; weighted AVG and null-only groups tested. Arbitrary nested function arguments remain unsupported. |
| `LENGTH(string)` | Supported | Unicode code-point count. |
| `CONTAINS(string, substring)` | Supported | Boolean substring presence; separate from the FROM-clause keyword. |
| `POSITION(substring, string)` | Supported | One-based first position, or zero if absent. |
| `SUBSTRING(string, position [, length])` | Supported for valid integer positions/lengths | One-based Unicode slicing; omitted length takes the remainder. |
| `CONCAT(value, …)` | Supported | One or more strings. Significant whitespace is preserved. |
| `CONCAT_WS(separator, value, …)` | Supported | Separator between values, including empty strings. |
| `ABS(number)` | Supported within BSON range | Numeric absolute value; minimum signed int64 returns null because its positive value cannot be represented. |
| `MOD(number, divisor)` | Supported | Numeric remainder; divisor zero returns null. |
| `CEIL(number)`, `FLOOR(number)` | Supported within BSON range | Integer result; out-of-range integer conversion returns null. |
| `ROUND(number [, decimal])` | Supported | Default precision zero; integer precision −19…99; MongoDB ties-to-even rounding. Invalid precision/type returns null. |
| `CURRENT_DATE()` | Supported | UTC date, `YYYY-MM-DD`. |
| `CURRENT_TIME()` | Supported | UTC time, `hh:mm:ss`. |
| `CURRENT_DATE_TIME()`, `NOW()` | Supported | UTC datetime with milliseconds and `+00:00`; both represent the same database execution instant. |
| `CURRENT_TIMEZONE()` | Supported | `+00:00`. |

Scalar functions accept literal or supported path arguments and nested scalar
functions in SELECT and comparison predicates. Scalar parameters also work in
these positions, including prepared reuse without recompilation. Aggregate/scalar
nesting and function-valued LIKE/MATCHES operands remain unsupported. Current-time
functions use MongoDB execution time, so cached and prepared plans do not freeze
the clock.

String functions retain Kehrnel's existing conversion behaviour: missing/null
becomes an empty string and supported non-string scalar values are converted to
strings. SUBSTRING retains its existing position conversion/clamping. These are
implementation behaviours outside the valid typed examples, not a claim of
complete AQL null/type conformance. Numeric functions require finite numbers;
invalid types/domains return null. Exact comparisons produce unknown for missing,
null or incompatible scalar operands. NOT preserves unknown; AND/OR propagate it
using nullable truth tables. For example, NOT of an unknown comparison does not
select the row, while false AND unknown is false. These semantics have result-test coverage;
the remaining RM/cardinality coverage is described below.

`stored_datetime < NOW()` uses temporal comparison rather than BSON type
ordering when the stored value is a BSON date or a complete ISO datetime.
Timezone offsets are normalised; complete zone-less values and dates use UTC.
The evaluator preserves a literal's lexical precision until comparison. Partial,
invalid or submillisecond lexical values in temporal comparisons yield unknown;
they are not rounded into an apparently exact match. Existing BSON dates have
millisecond precision. Full openEHR temporal semantics, including partial-value
ordering and mixed-representation sorting, remain unimplemented.

### Parameter and negation example

```aql
SELECT $label AS label,
       ROUND(o/data[at0001]/events[at0006]/data[at0003]/items[at0004]/value/magnitude, $precision) AS systolic
FROM EHR e
CONTAINS COMPOSITION c[openEHR-EHR-COMPOSITION.encounter.v1]
CONTAINS OBSERVATION o[openEHR-EHR-OBSERVATION.blood_pressure.v1]
WHERE NOT ABS(o/data[at0001]/events[at0006]/data[at0003]/items[at0004]/value/magnitude) < $minimum
LIMIT 20
```

For prepared execution declare `label: string`, `precision: integer` and
`minimum: number`. A missing magnitude remains unknown and is excluded; it does
not pass merely because the comparison is negated. A label beginning with `$`
remains a literal string. The parsing endpoint returns validation errors for invalid queries.

The specification defines DISTINCT for COUNT. Lack of `SUM(DISTINCT …)` is not
counted here as a missing AQL 1.1.0 requirement.

## Packaged examples

The wheel includes the openEHR domain bundle at
`kehrnel.engine.domains.openehr.testing`: 16 composition examples, 11 OPT files
and 147 AQL cases spanning patient and multi-patient execution. Both synthetic
composition/template pairs pass RM and OPT validation. The query catalog records
expected rows, supported features, required API feature mode and explicit
rejections. Exact MongoDB evaluation is tested with and without shortcuts; live
Atlas Search candidate execution remains a separate acceptance check.

```sh
python -m kehrnel.engine.domains.openehr.testing --list
python -m kehrnel.engine.domains.openehr.testing --export ./openehr-examples
```

## Evidence and release checks

The repository carries executable fixtures:

- `tests/integration/test_aql_integrity.py`: disposable MongoDB result tests for
  occurrence isolation, sibling/negative containment, aggregation, scalar
  functions, prepared parameters and execution-time clocks.
- `tests/unit/test_aql_scalar_functions.py` and `test_aql_boolean_semantics.py`:
  literal/parser boundaries, operator grouping and explicit rejection cases.
- `tests/unit/test_aql_expression_contract.py`: structural parameter binding,
  strict pagination, NOT precedence, conservative Search candidates and public
  parsing errors. MongoDB fixtures also cover nullable truth tables, timezone
  comparisons and new parameter locations through the public API.
- `tests/unit/test_aql_feature_modes.py`, `test_query_artifacts.py` and
  `tests/contract/rps_dual`: public compatibility, cached/prepared and compiler
  contracts.
- GitHub release checks run the Python suites against MongoDB 8.0 on Python
  3.12 and 3.14; the manual has a separate production-build check.

## Known limitations and remaining work

The supported features above cover composition-centred patient and cohort queries.
The following extensions need additional implementation or validation:

| Area | Current boundary / next step |
| --- | --- |
| RM retrieval and binding | Leaf paths, selected locatables and complete compositions have canonical reconstruction tests, including public examples and REST ingestion. RM-object DISTINCT/grouping/sorting remain unsupported. The complete EHR/RM attribute surface, unconstrained clinical RM classes and AT-code class bindings remain open; use fixed archetype bindings and identified leaf paths. |
| Additional query shapes | Recursive same-archetype ancestor bindings, general cross-composition joins, EHR-only retrieval and FOLDER traversal are not supported. Same-archetype siblings and cross-patient composition queries are supported. Root-only EHR negation is not supported. |
| Version history | Available composition version metadata can be queried. `ALL_VERSIONS`, `LATEST_VERSION` and general history predicates need an explicit version-history model and fixtures. |
| Terminology integration | `MATCHES` URI expansion and `TERMINOLOGY(operation, service_api, params_uri)` (`expand`, `validate`, `lookup`, `map`, `subsumes`) require an external terminology-service contract. No resolver is configured; unknown functions fail explicitly. |
| Temporal and RM types | Basic/partial ISO forms, time-only values, submillisecond precision, partial-value ordering and mixed-representation temporal sorting remain open. Complete extended ISO dates/datetimes and BSON dates are supported for contextual comparisons. Full RM coercion and null/type behaviour beyond the tested contracts need further coverage. |
| Additional expression and parameter forms | Dynamic paths/selectors/set-expansion parameters, aggregate/scalar nesting, arbitrary aggregate arguments and function-valued `LIKE` / `MATCHES` operands remain unsupported. Prepared pagination is fixed; prepared boolean/list parameters and date-looking strings declared as strings remain unsupported. |
| Lexical and result coverage | Complete alias case handling, grammar escape coverage, arbitrary identified-path predicates and coded-name selectors, duplicate output names and all result metadata/null/cardinality cases need further validation or implementation. Use the forms documented in the feature tables. |
| Deprecated syntax | AQL 1.1.0 deprecates `TOP`; Kehrnel uses `LIMIT` and does not implement `TOP`. |

### Compatibility validation

This matrix documents implemented and tested support; it is not a certification
of full AQL conformance. A deployment must contain the corresponding release.
The API mode name `parity` is a compatibility setting, not a conformance rating.

Local MongoDB fixtures establish results for the tested contracts. Live Atlas
Search validation and differential testing against other CDR implementations are
separate checks. A meaningful comparison imports identical OPTs, compositions and
AQL into the intended versions of each system, then checks column values/types,
row multiplicities, null branches, errors, ordering and paging for both patient
and cohort queries. Compare unordered results as multisets so duplicates remain
visible. No measured vendor-parity claim is made here.

### Performance scope

Prepared queries support plan reuse, and admitted Atlas Search snapshots can
narrow candidate retrieval before exact evaluation. Further optimisation and
benchmarking remain a separate iteration. Sibling products are currently
materialised within one composition and can reach MongoDB resource limits; a
result `LIMIT` does not bound the work needed to build those products. This
support matrix describes capabilities, not benchmark results.

See [query translation](./query-translation.md) for the execution model and
[openEHR query endpoints](../../../api/endpoints/openehr-query.md) for API entry points.
