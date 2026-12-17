# openEHR Query Endpoints

- `GET /api/domains/openehr/query`
- `POST /api/domains/openehr/query/aql`
- `POST /api/domains/openehr/query/aql/mql`
- `POST /api/domains/openehr/query/aql/parse`
- `POST /api/domains/openehr/query/aql/validate`
- `POST /api/domains/openehr/query/aql/prepare` (Kehrnel extension)
- `POST /api/domains/openehr/query/prepared/{query_id}/execute` (Kehrnel extension)
- `POST /api/domains/openehr/query/ast`
- `POST /api/domains/openehr/query/ast/debug`
- `GET /api/domains/openehr/query/strategy/info`
- `GET /api/domains/openehr/query/{name}`
- `PUT /api/domains/openehr/query/{name}`
- `DELETE /api/domains/openehr/query/{name}`

This family covers AQL execution, compilation helpers, AST tooling, and stored queries.

## Parsing, compilation and execution

`/aql/parse` accepts a JSON string containing AQL and returns the parser's AST.
Parsing and `/aql/validate` check syntax and structural rules; neither certifies
support in a particular strategy or executes a clinical query. Compile using
`/aql/mql` or the environment runtime's compile operation with the intended
parameters, activation and feature mode. A returned diagnostic/error is not a
successful plan. Execute and compare expected rows to establish result behavior.

The runtime may reject valid syntax because of unsupported expressions, storage
layout, missing projection coverage or compatibility policy. See the support
matrix below, including `X-AQL-Feature-Mode` admission rules. Data Lab's editor
shows syntax parsing separately from the assistant's compile-only check.

`/strategy/info` is a legacy diagnostic of global bridge settings and counts.
Its strategy prediction does not resolve an environment's active RPS Dual
configuration or Search coverage. Inspect the active runtime's compiled plan
and effective configuration for those decisions.

## Prepared execution

Prepare with an AQL string and a `parameterTypes` map, then send typed
`parameters` to the returned handle's execute endpoint. Values remain data;
they are not interpolated into AQL. Handles are environment-scoped, expire and
are worker-local. Use instance affinity, and reprepare once after an expired or
invalidated handle. Clinical results are always read from MongoDB.

Preparation is separate from storing a named query. It supports a documented
scalar subset; ordinary AQL remains available for other supported shapes.
Refer to the repository's `docs/openehr-query-performance.md` and .NET client
example for parameter types, cache limits, affinity and timing interpretation.

See the [AQL 1.1.0 support matrix](../../strategies/openehr/rps-dual/aql-support.md)
for the implemented syntax, functions, compatibility modes and remaining gaps.
The matrix describes the corresponding source release; confirm that your
environment has deployed it before relying on newly added capabilities.
