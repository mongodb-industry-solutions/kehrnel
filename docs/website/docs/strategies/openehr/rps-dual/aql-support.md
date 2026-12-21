---
sidebar_position: 4
title: AQL Support Matrix
---

# AQL Support Matrix

This matrix describes the RPS Dual implementation in this source release, audited
on **17 December 2026** against the stable
[openEHR AQL 1.1.0 specification](https://specifications.openehr.org/releases/QUERY/Release-1.1.0/AQL.html).
It is an implementation inventory, not a certification of full AQL conformance
or a claim of result parity with Better or EHRbase. A deployment supports these
features only after it has received this release.

**Supported** means implemented and tested within the stated scope.
**Partial** means a useful subset exists, with limits listed here.
**Not supported** means applications must not rely on that capability.
Evidence distinguishes MongoDB result tests from parser/compiler checks; passing
compilation alone does not demonstrate correct rows or cardinality.

## Execution scope and compatibility

The same exact evaluator serves patient-filtered and cross-patient queries.
An EHR filter narrows the base-store scan; omitting it does not relax occurrence
correlation. Clinical bindings in this matrix use shortened RPS storage with
the complete `pi` occurrence chain. IBM deployments need full occurrence identity
enabled and existing data migrated before using these binding guarantees.

The public API defaults to `parity` mode. `X-AQL-Feature-Mode: extended` enables
`EXISTS`, `NOT EXISTS`, path-to-path comparisons and `NOT CONTAINS`. These are
**standard AQL features**; the mode is a Kehrnel compatibility policy, not a
definition of what belongs to AQL. The name `parity` does not certify vendor parity.
Core scalar functions are available in either mode.

| Execution capability | Status | Scope and evidence |
| --- | --- | --- |
| Patient-filtered AQL | Supported | EHR identifier narrows `compositions_rps`; MongoDB result tests cover repeated occurrences, predicates, aggregates and paging. |
| Cross-patient AQL | Supported | Complete base store by default; same row semantics. This is cohort evaluation, not a cross-composition join. |
| Indexed Atlas Search candidates | Partial | Explicit immutable, complete snapshot with verified configuration/index digests; hydration and exact evaluation precede aggregation/paging. Admission is rechecked for cached/prepared plans. Local tests do not establish live Atlas conformance. |
| Prepared queries | Partial | Typed predicate, scalar-function and SELECT parameters, plus selected containment string parameters; handles are worker-local. Unsupported parameter locations are listed below. |
| Better/EHRbase quality parity | Not established | New result fixtures run on local MongoDB. Run the same OPTs, compositions and AQL against the intended vendor versions before making a parity claim. |

## Syntax, values and parameters

References: specification [§3.1–3.7](https://specifications.openehr.org/releases/QUERY/Release-1.1.0/AQL.html#_aql_syntax_description),
[§3.11–3.12](https://specifications.openehr.org/releases/QUERY/Release-1.1.0/AQL.html#_literals)
and [§6 grammar](https://specifications.openehr.org/releases/QUERY/Release-1.1.0/AQL.html#_aql_syntax_specification).

| Primitive | Status | Scope and evidence |
| --- | --- | --- |
| Keywords, whitespace, parentheses | Partial | Boolean grouping and keyword case handling tested. Use uppercase RM class names and consistent alias case; complete case-insensitive variable handling is not established. |
| `-- ` line comments | Supported | Removed outside quoted strings; whitespace/comment markers inside strings are preserved. Parser and result tests. |
| Integer and real literals | Supported within BSON range | Signed integers, decimals and exponent notation; integers are limited to signed 64-bit and real values must be finite. Out-of-range literals fail before execution. |
| Boolean literals | Supported | Case-insensitive `true`/`false`, retained as booleans in projections and function arguments. |
| String literals | Partial | Single/double quotes, empty strings, escaped quotes, Unicode, significant whitespace and leading `$` tested. Full grammar escape coverage remains to be audited; raw line breaks are rejected. |
| `NULL` | Partial | Exact scalar/leaf comparisons preserve unknown through NOT/AND/OR; WHERE retains only true. Missing/null paths and truth tables are result-tested. String-function conversion and general RM typing still have limits. Do not assume SQL `IS NULL` syntax. |
| Date/time/datetime values | Partial | Contextual filtering compares BSON dates and complete extended ISO dates/datetimes, including offsets and NOW. Zone-less complete values use UTC. `c/context/start_time/value` projects the original timestamp text when available in RPS; older projections and `SELECT DISTINCT` fall back to the BSON date. Basic/partial ISO forms, time-only values, submillisecond comparison precision and general RM temporal typing remain open. |
| Primitive path projections | Partial | Composition metadata, EHR ID, version commit time and dictionary-resolved clinical leaves. The complete EHR/RM attribute surface is not covered. |
| Whole RM object/subtree projections | Not established | An alias or subtree projection is not a guarantee of canonical RM reconstruction. Use leaf paths for validated contracts. |
| Archetype and AT-code path selectors | Partial | Fixed archetypes and supported identified paths resolve through dictionaries. Arbitrary predicates, dynamic selectors and every RM path form are not covered. |
| Identified-path name selectors | Partial | Supported `name/value` forms retain ancestor occurrence identity. Coded-name predicates on arbitrary identified paths are not yet generalised. |
| `$parameter` in comparison predicates | Supported within typed contract | Ordinary/prepared numeric and string predicates tested, including a function result compared with a numeric parameter. Missing/type-invalid parameters fail. |
| Parameters in containment names | Partial | Ordinary/prepared supported string comparisons; archetype identifiers must be fixed. |
| Parameters in scalar arguments and SELECT | Supported within scalar contract | Ordinary and typed prepared parameters, including nested functions on either side of a comparison; values are bound as data, never interpolated into AQL. Object/list expression parameters are rejected. Prepared boolean/list parameters and date-looking strings under the string type remain unsupported. |
| Parameters in LIMIT/OFFSET | Partial | Ordinary execution validates bound integer values before compilation. Prepared pagination remains fixed because changing it can change the plan structure. |
| Parameters in dynamic paths, selectors or set expansion | Not supported | AQL's general parameter facility is broader than the current implementation. |

## Bindings and containment

Reference: [§3.6 predicates and §3.13.2 FROM](https://specifications.openehr.org/releases/QUERY/Release-1.1.0/AQL.html#_from_syntax).

| Binding | Status | Scope and evidence |
| --- | --- | --- |
| `FROM EHR e CONTAINS COMPOSITION c` | Supported | One composition at a time; clinical bindings may be nested beneath it. |
| Linear nested clinical `CONTAINS` | Supported within fixed archetypes | Full parent ancestry and `pi` correlation; bindings contribute rows even if their aliases are not selected. |
| Sibling `CONTAINS (… AND …)` | Supported within one composition | Independent occurrences, including same-archetype siblings; result tests cover products and composition isolation. |
| Sibling `CONTAINS (… OR …)` | Supported within one composition | Absent complete branches produce null bindings. At least one complete branch must match; partial branches cannot leak descendants. |
| Containment name/code predicates | Partial | Names, coded names, language/encoding comparisons and compound AND/OR predicates tested; clinical aliases still require a fixed archetype. |
| Nested `NOT CONTAINS` and excluded AND/OR groups | Partial; extended mode | Parent-correlated existence, including exclusions in positive sibling branches. Negative aliases cannot be referenced outside their exclusion. Root-only EHR negation is not supported. |
| Recursive same-archetype ancestor bindings | Not supported | Requires depth-aware matching beyond the current ancestry model. Same-archetype siblings are supported. |
| Unconstrained clinical RM classes / AT-code class bindings | Not supported | Use a fixed archetype binding and an identified leaf path. |
| Cross-composition joins, EHR-only retrieval, FOLDER traversal | Not supported as general query shapes | Current execution is composition-centred. Cohort queries do not add these joins. |
| `VERSION v CONTAINS COMPOSITION c` | Partial | Available composition version metadata, including commit time; not a general version-history store. |
| `ALL_VERSIONS`, `LATEST_VERSION` and history predicates | Not supported | Require explicit version-history semantics and fixtures. |

## Operators and result clauses

References: [§3.8 operators](https://specifications.openehr.org/releases/QUERY/Release-1.1.0/AQL.html#_operators),
[§3.10 expressions](https://specifications.openehr.org/releases/QUERY/Release-1.1.0/AQL.html#_identified_expression),
[§3.13 query structure](https://specifications.openehr.org/releases/QUERY/Release-1.1.0/AQL.html#_query_structure)
and [§4 result structure](https://specifications.openehr.org/releases/QUERY/Release-1.1.0/AQL.html#_result_structure).

| Feature | Status | Scope and evidence |
| --- | --- | --- |
| `=`, `!=`, `>`, `>=`, `<`, `<=` with literal operands | Supported within typed leaf scope | Exact row filtering for clinical leaves; metadata and clinical coverage tested. Full RM-type coercion is not implied. |
| Path-to-path comparison | Partial; extended mode | Correlated linear and independent sibling bindings inside one composition. Repeated unbound descendant cardinalities need further vendor comparison. |
| Scalar function comparisons in `WHERE` | Partial | Functions on either side, nested arguments and bound clinical paths. Comparisons run before aggregation/paging. Functions read the first resolved value per bound row; they do not create additional descendant bindings. |
| `AND`, `OR`, parentheses | Supported within predicate scope | NOT binds before AND, which binds before OR. Grouping, nullable truth tables and mixed EHR/clinical predicates are result-tested. |
| General unary `NOT(expression)` | Supported within predicate scope | Parenthesised expressions, repeated NOT, scalar functions and path comparisons retain unknown values and occurrence identity. NOT itself is available in both modes; operators inside it retain their existing mode requirements. |
| `EXISTS`, `NOT EXISTS` | Partial; extended mode | Supported leaf existence respects the bound occurrence and requested value, not merely the presence of an ELEMENT. |
| `LIKE` | Partial | AQL `*`/`?` wildcards on supported paths. Function-valued LIKE operands and exhaustive escaping are not supported contracts. |
| `MATCHES` literal sets | Supported within leaf scope | Quoted strings, numeric/boolean/null set members are parsed; exact clinical comparison uses bound occurrences. Null semantics remain subject to the limitation above. |
| `MATCHES` URI / terminology expansion | Not supported | No external terminology resolver is configured. |
| `SELECT`, explicit `AS` aliases | Supported within projection scope | Prefer explicit aliases, including for literals/functions. Duplicate output names and all alias lexical forms are not conformance-tested. |
| `SELECT DISTINCT` | Supported | Applied after exact filtering and projection, before pagination. |
| `ORDER BY` identified paths | Supported within path scope | Multiple expressions; `ASC`, `DESC`, `ASCENDING`, `DESCENDING`. Selected and applicable unselected path sorting tested. Mixed lexical/BSON temporal representations are not normalised for sorting. |
| `LIMIT … OFFSET …` | Supported within runtime caps | Bound rows are paginated after exact filtering/grouping. Positive LIMIT and non-negative OFFSET require integers within signed 64-bit range; fractional, boolean, malformed and offset-only requests fail. Runtime page caps still apply. |
| Deprecated `TOP` | Not supported by policy | It remains documented, but deprecated, in AQL 1.1.0. Use `LIMIT`. |
| Result columns and rows | Partial | API returns column metadata and ordered values; full RM object encoding, all null/cardinality cases and every result metadata field need conformance coverage. |

`GROUP BY`, `HAVING`, SQL `JOIN`, `LET`, `ORDER BY` projection aliases and Search
sequence-token paging are not required AQL 1.1.0 clauses. Their absence must not
be counted as a missing core AQL primitive. SQL-style arithmetic expressions are
not promised; use the standard numeric functions below.

## Functions

Reference: [§3.9](https://specifications.openehr.org/releases/QUERY/Release-1.1.0/AQL.html#_functions).
Every standard core function name is listed below, including unsupported terminology
operations. “Supported” is subject to the operand and type limits after the table.

| Function | Status | Behaviour / evidence |
| --- | --- | --- |
| `COUNT(*)`, `COUNT(expression)` | Partial | Counts bound tuples, non-null aliases or supported value paths; nullable OR operands are excluded from alias counts. Arbitrary expression arguments remain unsupported. |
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
| `ROUND(number [, decimal])` | Partial | Default precision zero; integer precision −19…99; MongoDB ties-to-even rounding. Invalid precision/type returns null. Compare vendor rounding behaviour before claiming parity. |
| `CURRENT_DATE()` | Supported | UTC date, `YYYY-MM-DD`. |
| `CURRENT_TIME()` | Supported | UTC time, `hh:mm:ss`. |
| `CURRENT_DATE_TIME()`, `NOW()` | Supported | UTC datetime with milliseconds and `+00:00`; both represent the same database execution instant. |
| `CURRENT_TIMEZONE()` | Supported | `+00:00`. |
| `TERMINOLOGY(operation, service_api, params_uri)` | Not supported | `expand`, `validate`, `lookup`, `map`, `subsumes` require an external terminology contract. Unknown functions fail explicitly. |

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
select the row, while false AND unknown is false. This is tested Kehrnel behaviour;
vendor comparison is still required for the full RM/cardinality surface.

`stored_datetime < NOW()` now uses temporal comparison rather than BSON type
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
remains a literal string. Invalid queries submitted to the parsing endpoint now
return an error instead of being replaced with a sample query.

The specification defines DISTINCT for COUNT. Lack of `SUM(DISTINCT …)` is not
counted here as a missing AQL 1.1.0 requirement.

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

These checks do not certify Atlas Search, Better or EHRbase results. A meaningful
vendor comparison imports identical OPTs/compositions into each system and checks
column values/types, row multiplicities, null branches, errors, ordering and
paging in both patient-filtered and cohort cases. Compare unordered results as
multisets so duplicate rows are not accidentally hidden.

## Remaining work toward full support

1. Establish a vendor differential suite and complete the RM type/temporal
   expression contract, including partial ISO values, submillisecond precision
   and temporal ordering across mixed storage representations.
2. Extend type-based bindings, identified-path predicates and RM subtree/EHR
   retrieval; then address recursive and cross-composition/FOLDER bindings.
3. Add version-history semantics and terminology-service integration with
   explicit service/version/error contracts.
4. Complete the remaining parameter locations/types, aggregate expression
   arguments and lexical validation, expanding this matrix with result fixtures
   each time.

Performance optimisation remains a separate iteration. Sibling products are
currently materialised within one composition and can reach MongoDB resource
limits; a result LIMIT does not bound the work needed to build those products.
No benchmark improvement is claimed by this support pass.

See [query translation](./query-translation.md) for the execution model and
[openEHR query endpoints](../../../api/endpoints/openehr-query.md) for API entry points.
