# openEHR Query Endpoints

- `GET /api/domains/openehr/query`
- `POST /api/domains/openehr/query/aql`
- `POST /api/domains/openehr/query/aql/mql`
- `POST /api/domains/openehr/query/aql/parse`
- `POST /api/domains/openehr/query/aql/validate`
- `POST /api/domains/openehr/query/ast`
- `POST /api/domains/openehr/query/ast/debug`
- `GET /api/domains/openehr/query/strategy/info`
- `GET /api/domains/openehr/query/{name}`
- `PUT /api/domains/openehr/query/{name}`
- `DELETE /api/domains/openehr/query/{name}`

This family covers AQL execution, compilation helpers, AST tooling, and stored queries.

See the [AQL 1.1.0 support matrix](../../strategies/openehr/rps-dual/aql-support.md)
for the implemented syntax, functions, compatibility modes and remaining gaps.
The matrix describes the corresponding source release; confirm that your
environment has deployed it before relying on newly added capabilities.
