---
sidebar_position: 9
---

# MCP and application development

Use the [general MCP guide](/docs/mcp/overview) for connection, permissions and shared limits.

An agent can use Kehrnel MCP to inspect the CDR's real templates and authorized
data, then build application code against those contracts in its own development
workspace. Kehrnel supplies discovery, reads and API instructions; the coding
agent creates the UI/backend files. MCP does not host or deploy the application.

## Specialized RPS Dual tools

These tools are available on native read-only and HDL connections, subject to the
connection's tool allowlist. Every data read requires explicit `slot` and
`dataStore` arguments, an active `openehr.rps_dual` strategy, and a store whose
setup receipt is still valid for its configuration, manifest and release.

| Tool | What it does |
| --- | --- |
| `openehr_compile_aql` | Compile AQL to the MongoDB query plan without executing it |
| `openehr_execute_aql` | Execute AQL and return the underlying API result; use bounded queries and parameters |
| `openehr_list_ehrs` | List EHR identifiers represented in the configured compositions, with a bounded `limit` |
| `openehr_get_ehr` | Retrieve an EHR resource, including its subject reference when present |
| `openehr_find_ehr` | Find an EHR by `subjectId` and `subjectNamespace` |
| `openehr_list_compositions` | List native composition summaries for `ehrId` |
| `openehr_get_composition` | Retrieve by `ehrId` and `uid`; choose `representation: "native"` (default) or `"canonical"` |
| `openehr_list_templates` | List template summaries with `limit`, `offset` and `nextOffset` |
| `openehr_get_template` | Read complete OPT XML in text pages with `offset`, `limit`, `nextOffset` and `etag` |
| `openehr_explain_workflow` | Return application or write-workflow instructions, with `executed: false`; never execute the described write |

An EHR list is **not a patient-demographics directory**. The native list omits
EHRs without compositions, and subject references do not imply that names or
other demographics are stored in Kehrnel. Integrate the customer's demographic
service where needed. Canonical composition retrieval uses the domain API and may
return unavailable/not found when only native data was ingested; do not treat
native RPS storage documents as canonical openEHR compositions.

Template lists default to 25 items and allow at most 100. Follow `nextOffset`
until it is null. Template XML defaults to 8,000 characters per page; verify that
`etag` remains unchanged across pages and restart if it changes. Templates over
1 MiB require the direct API. Composition and AQL results retain the general
64 KiB result budget; narrow the query or use the direct API for larger results.

## Suggested application workflow

1. Discover the authorized environment's activations with
   `kehrnel_list_activations`; inspect the selected slot with
   `kehrnel_describe_strategy` and its pack contracts with
   `kehrnel_strategy_contract`.
2. Read complete OPT templates to design form fields, clinical paths and display
   rules. Use the returned identifiers rather than inventing template IDs.
3. Build an EHR browser and subject lookup, then a composition viewer with
   explicit handling of native versus canonical representations.
4. Compile AQL, inspect the returned plan, then execute a bounded query. Keep
   values in query parameters where supported.
5. Use `openehr_explain_workflow` to obtain the API contract and prerequisites for
   writes. Implement those calls in the application's authorized backend and
   validate the flow in a test store before using production data.

Example `tools/call` parameters (replace the slot/store with the customer's
actual selection):

```json
{"name":"openehr_list_templates","arguments":{"slot":"openehr:clinical","dataStore":"store-1","format":"adl1.4","limit":25}}
```

```json
{"name":"openehr_compile_aql","arguments":{"slot":"openehr:clinical","dataStore":"store-1","aql":"SELECT e/ehr_id/value FROM EHR e LIMIT 5"}}
```

Use the same arguments with `openehr_execute_aql` to execute the query.

```json
{"name":"openehr_explain_workflow","arguments":{"workflow":"build_application"}}
```

## Write instructions do not perform writes

`openehr_explain_workflow` accepts `build_application`, `upload_template`,
`generate_data`, `apply_mapping` or `ingest_composition`. It works before an
activation exists and returns scope headers, prerequisites and the relevant API
request/operation contract. Its result always says `executed: false`, even when
native write tools are enabled.

```json
{"name":"openehr_explain_workflow","arguments":{"workflow":"generate_data"}}
```

This explains synthetic generation; it does not generate or insert records.
HDL agent connections remain read-only. Executing writes requires an authorized
API client, or separately enabled native MCP write tools, and the API's normal
permissions and store protections still apply.

Keep runtime credentials in the application's backend, not in browser code.
Environment authorization is not patient-level consent enforcement: implement
and verify the customer's end-user access policy before exposing records. The
offline tool tests validate delegation, scope isolation, paging and readiness
failures; they do not certify a customer's database or production application.
