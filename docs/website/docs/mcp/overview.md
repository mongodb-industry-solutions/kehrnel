---
sidebar_position: 1
---

# MCP server

`POST /mcp` implements stateless Streamable HTTP, protocol `2025-06-18`. Use the
same `X-API-Key` and environment scope as REST. The server does not issue session
IDs; a supplied `mcp-session-id` receives 404. There is no cross-client session
state to reuse. `GET` returns 405; `DELETE` without a session returns 204.

## Tools

| Tool | Purpose | Availability |
| --- | --- | --- |
| `kehrnel_list_activations` | Slots, strategy/version/digest and store identifiers | default, metadata only |
| `kehrnel_describe_strategy` | Manifest operation names and reviewed read operations | default, metadata only |
| `kehrnel_api_catalog` | Bounded pages of registered API route contracts, including hidden runtime routes | default, metadata only |
| `kehrnel_read_operation` | Reviewed read-only operations in an exact slot/store; results cite strategy/version/digest | default, authenticated data access |
| `kehrnel_run_operation` | Any standard or active-manifest operation through `/run` | native opt-in, may write |
| `kehrnel_api_request` | Exact registered API route, same credentials/context, JSON or raw request body | native opt-in, may write |
| `acceptance_suites` | Acceptance suites (conformance suites, operation packs) that apply to one activation slot | default, metadata only |
| `acceptance_runs` | Latest acceptance runs of a slot: status, suite, comparison key digests, outcome counts | default, metadata only |
| `acceptance_report` | Shareable report of one run, markdown or public run JSON; runs are never started from MCP | default, metadata only |

Set `KEHRNEL_MCP_ALLOW_WRITES=true` on the runtime to offer the native write-capable
tools. This does not override API-key permissions, environment scopes, setup
readiness, production-store confirmation or schema validation. Unknown operations
and conflicting environment/slot/store arguments are rejected.

**HDL agent connections remain read-only.** HDL sets `x-hdl-access: read-only`,
filters tools without `readOnlyHint: true`, and Kehrnel also refuses those tools
on that connection even when native writes are enabled. An operation's presence
in a manifest is not permission to call it as a read. New read operations require
review of the server allowlist. Unknown reads fail closed.

RPS Dual exposes AQL query/compilation and native EHR/composition reads. Analytics
exposes bounded rule/catalog/coverage/job inspection, previews and validation,
workbench reads, clinical queries, timelines and sequences. FHIR and SNOMED
expose their reviewed query, catalog and terminology reads. Use
`kehrnel_describe_strategy` for the exact active list.

## Strategy MCP guides

Connection, authorization, documentation discovery and limits are shared.
Strategy-specific tools, examples and application workflows live with each
strategy:

- [openEHR RPS Dual: MCP and application development](/docs/strategies/openehr/rps-dual/mcp)
- [openEHR Analytics: MCP tools and workflows](/docs/strategies/openehr/analytics/mcp)
- [SNOMED CT: MCP tools and workflows](/docs/strategies/snomedct/mongodb/mcp)
- [FHIR Resource Store: MCP tools and workflows](/docs/strategies/fhir/resource-store/mcp)

## Documentation and complete pack contracts

Documentation is available through read-only tools and standard MCP resources,
even before any strategy is activated. The MCP endpoint still requires its normal
API key and authorized environment; documentation access does not create an environment.

| Tool | What it returns |
| --- | --- |
| `kehrnel_search_documentation` | Search/list installation, setup, runtime settings, CLI/API guides and the four strategy books; optional strategy filter |
| `kehrnel_read_documentation` | Exact guide text with source path/digest; follow `nextOffset` for the complete document |
| `kehrnel_strategy_contract` | `overview`, complete `schema`, `defaults`, `spec`, paged `operations`, or one `operation` with input/output schema; optional JSON pointer |

`resources/list` pages the packaged documents; `resources/read` retrieves a listed
URI. Large documents have numbered parts, so every resource fits the response
budget. There are no dynamic resource templates or arbitrary URL/file reads.
The same documentation tools work through HDL; documentation resources respect
its corresponding tool allowlist. Prompts, subscriptions and sampling are not implemented.

Example tool arguments:

```json
{"name":"kehrnel_search_documentation","arguments":{"query":"configuration"}}
```

```json
{"name":"kehrnel_strategy_contract","arguments":{"strategyId":"openehr.analytics","section":"operation","operation":"analytics_query"}}
```

Read `schema` and `defaults`, follow setup instructions, select explicit scope,
complete store verification, and then discover the active slot with
`kehrnel_describe_strategy`. Shipped configuration documentation does not expose
live tenant credentials or replace authorized inspection of an activation/release.
A runtime may load an override pack; compare its actual manifest/version with the
shipped contract. Metadata access never grants permission to execute writes.

The package includes a deterministic documentation bundle, so wheels/containers
can serve the guide without a Git checkout or Internet access. Regenerate it with
`python scripts/generate_mcp_documentation.py`; `--check` detects stale pages or
pack contracts. The bundle includes only these four strategy books.

## Local stdio

```bash
kehrnel mcp serve --env tenant --slot openehr:analytics --data-store store-1 \
  --runtime-url http://localhost:8080 --read-only
```

The bridge reads/writes one JSON-RPC message per line; diagnostics do not pollute
stdout. To use native write tools, both server enablement and client
`--allow-writes` are required. Keep credentials in the CLI's configured credential
source or `KEHRNEL_API_KEY`; do not put secrets in tool arguments or commit files.

## Budgets and failures

Requests are capped at 1 MiB and results at 64 KiB. Tool execution has a 120-second
budget. HDL also applies its own 1,000,000-byte input limit and 30-second upstream
timeout. Oversized results produce `RESULT_TOO_LARGE`; use the operation's limits
and cursors. API failures remain tool errors, not successful empty data. Clinical
results can contain authorized records, so clients must handle them according
to the environment's access policy. Metadata tools do not return bindings or
connection credentials.

Origins, protocol version, JSON schemas, environment keys and request scope are
validated. The API bridge cannot call itself, an external URL or inject
credentials. Read and write examples are covered by offline tests; real database
permission and Atlas readiness checks belong to store setup.
