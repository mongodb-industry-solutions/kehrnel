---
sidebar_position: 3
---

# Query Engine

Kehrnel parses AQL, resolves paths using the active strategy and dictionaries,
and compiles a MongoDB aggregation pipeline. The
[AQL 1.1.0 support matrix](/docs/strategies/openehr/rps-dual/aql-support)
defines the tested feature scope and remaining gaps.

## Validation stages

1. **Parse:** the handwritten parser produces a structured AST. Invalid input
   returns an error; it is never replaced by a sample query.
2. **Admit and bind:** the public domain API applies its `parity` or `extended`
   compatibility policy. Parameters are bound as data. The compiler checks
   expressions, containment, dictionaries and storage configuration.
3. **Compile:** the active strategy generates a plan without executing the
   clinical query. Successful parsing alone does not establish runtime support.
4. **Execute:** MongoDB evaluates the plan. Compilation does not prove that the
   results answer a clinical question or establish vendor parity.

Healthcare Data Lab should display the AST returned by the connected Kehrnel
parser and validate generated proposals against that same runtime. Its template
checks ensure that clinical paths refer to the selected tenant's templates.

## RPS Dual query flow

```mermaid
flowchart TD
    A[AQL and parameters] --> B[Parse and validate]
    B --> C[Active configuration and dictionaries]
    C --> D{Query policy}
    D -->|exact: default| E[Complete compositions store]
    D -->|indexed: verified immutable snapshot| F[Atlas Search candidates]
    F --> G[Hydrate from compositions store]
    E --> H[Bind occurrences using full ancestry and pi]
    G --> H
    H --> I[Evaluate exact WHERE]
    I --> J[Projection, grouping and DISTINCT]
    J --> K[Sort and paginate result rows]
```

Patient and cohort queries use the complete base store by default. A mandatory
positive EHR equality can narrow candidates. A negated equality or one branch
of an OR cannot become a global patient filter.

Indexed Search requires complete coverage and matching configuration/index
digests for an immutable snapshot. Candidates are hydrated and evaluated exactly
before grouping or pagination. Negation and scalar functions do not become
positive Search filters. `force_search` does not bypass coverage admission.
See [query translation](/docs/strategies/openehr/rps-dual/query-translation).

## Caching and performance

Parsing, compiled plans and typed prepared slots have distinct caches. Plans
are scoped to configuration and dictionary state; compiler revisions invalidate
incompatible plans. Prepared handles are worker-local and require worker affinity.
Current-time functions are evaluated by MongoDB when a plan executes.

Measure parsing, compilation, database work, network and serialization separately
on representative patient and cohort workloads. There is no fixed latency
guarantee; historical microbenchmarks do not describe the new query shapes.

## Related

- [Query endpoints](/docs/api/endpoints/openehr-query)
- [Data model](/docs/strategies/openehr/rps-dual/data-model)
- [Configuration](/docs/strategies/openehr/rps-dual/configuration)
