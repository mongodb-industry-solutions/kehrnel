# openEHR query performance and prepared queries

Kehrnel can serve Tieto's C# application through a nearby, persistent HTTP service. Changing the application's language is not required. Keep Kehrnel close to MongoDB, reuse HTTP connections and MongoDB pools, and measure the entire request before attributing latency to REST. Python applications can call the same long-lived `StrategyRuntime` directly.

## What changes

* The HTTP AQL path no longer counts the composition collection to discover its representation. Compatibility detection uses one sample on a metadata-cache miss.
* Both the HTTP compiler and RPS Dual runtime cache parsed AQL and complete compiled pipelines. Ordinary queries use an exact key that includes parameter values. Changing a value cannot accidentally reuse another patient's bound pipeline.
* Explicit prepared queries compile typed scalar parameters into reusable slots. Executing with new values binds a copy of the plan, without parsing AQL or compiling MQL again.
* Runtime dispatch retains the built-in openEHR query compiler across calls. Activation, environment access, target resolution and dispatch preconditions still run on each call.
* Every execution reaches MongoDB. Clinical query results are never cached by this feature.

The HTTP and runtime compilers share cache machinery, but have separate artifact namespaces because their existing response, pagination and feature-mode contracts differ. Preparation is a **Kehrnel extension**, not a standard openEHR endpoint or a persistent stored-query definition.

## HTTP integration

Use the domain mount, normally `/api/domains/openehr`, with existing authentication and `x-active-env`. The existing `POST /query/aql` endpoint remains compatible and gains ordinary query caching automatically.

Prepare with `POST /query/aql/prepare`:

```json
{
  "aql": "SELECT c/uid/value AS uid FROM EHR e CONTAINS COMPOSITION c WHERE e/ehr_id/value = $ehr LIMIT 100",
  "parameterTypes": {"ehr": "identifier"}
}
```

The response includes `preparedQueryId`, `parameterTypes`, `expiresInSeconds`, `workerLocal` and `compilerRevision`. Execute with `POST /query/prepared/{preparedQueryId}/execute`:

```json
{"parameters": {"ehr": "patient-identifier"}}
```

The execution response contains `columns`, `rows` and `meta`. This is a read operation. Preparation may read dictionaries or inspect structural paths; it does not execute the clinical result query. SQL-style string substitution is never used.

HTTP preparation can fix `ehrId`, `fetch`, `offset`, `forceSearch` and `X-AQL-Feature-Mode`. Execution accepts only parameters; it cannot change the collection, tenant, query, or options. Prepared Atlas Search queries fail explicitly if Atlas Search is unavailable; they do not silently recompile to another strategy. Ordinary HTTP queries retain their existing fallback.

Start with [PreparedAqlClient.cs](../examples/sdk/PreparedAqlClient.cs). Supply an existing long-lived `HttpClient`, set its base address to the domain mount with a trailing slash, and set tenant/authentication headers once. Use separate client instances for separate tenants. The example targets .NET 8 and reparses the response as JSON; production applications can substitute their own result models. The release workflow builds and exercises the client on .NET 8 with a simulated backend, checking concurrent preparation, parameter isolation, expiry and bounded retries. Run it locally with `dotnet run --project examples/sdk/dotnet/PreparedAqlSmoke.csproj --configuration Release`.

For Python, [prepared_query_example.py](../examples/sdk/prepared_query_example.py) shows `runtime.dispatch(environment_id, "prepare_query", ...)` followed by `runtime.dispatch(environment_id, "query", ...)`. Keep the runtime and its pools alive. The existing admin `environments/{env_id}/run` endpoint also accepts `operation: "prepare_query"`; normal applications should use the domain endpoint.

## Supported prepared parameters

| Type | Accepted values |
| --- | --- |
| `identifier` | Nonempty strings compared to EHR or composition identifiers; encoding follows the activation's string/ObjectId/UUID policy |
| `string` | Strings that the existing compiler treats as text, up to 65,536 characters |
| `integer` | Signed BSON 64-bit integers; booleans are rejected |
| `number` | Finite numeric values |
| `date` | ISO dates such as `2026-12-16` |
| `datetime` | ISO datetimes with a timezone |

Prepared parameters support scalar `WHERE` comparisons (`=`, `!=`, `<>`, `<`, `<=`, `>`, `>=`), SELECT literals, nested scalar-function arguments, and string comparisons on supported `CONTAINS` name/code, language and encoding fields, including negative subtrees. Paths, templates, archetype selectors, `LIKE`/`MATCHES`, parameter lists, booleans, limits and ordering remain fixed. Ordinary execution can bind LIMIT/OFFSET with validated integer values. At most 32 prepared parameters may be declared. Missing/extra parameters and unsupported shapes return 400. Numeric-looking strings retain their string type. Date-looking strings still require the corresponding date/datetime type for temporal comparisons; date-looking names use ordinary execution under the current prepared-string contract. Expression parameters are bound as literals, so a string beginning with `$` cannot become a field reference; object/list scalar arguments are rejected.

Queries outside this subset continue to use ordinary AQL and its exact compiled-plan cache. Do not normalize arbitrary literal text into one signature: identifiers, types, paths, encoding policies and strategy selection can change the generated plan.

## Scope, invalidation and deployment

Cache keys include environment, configuration, persistence target and compiler profile/revision. Runtime keys also include activation/manifest and bundle references. Metadata content fingerprints protect dictionary and index-definition changes when metadata refreshes. Runtime invalidation advances a cache epoch; changing activation/target/configuration makes existing handles unusable. This conservative epoch currently invalidates query artifacts for all environments in that runtime.

Defaults per compiler owner:

* Parsed AQL, compiled plans and prepared handles: 256 entries each, five-minute TTL, estimated 8 MiB budget per cache.
* Metadata: 32 entries, 30-second TTL, estimated 8 MiB budget.
* Concurrent cache misses for the same key share compilation within one event loop. Distinct in-flight builds are capped at 256 per cache. Failures are not cached, and cancellation of one waiter does not cancel shared work.
* Returned plans are independent copies. MongoDB adapters held by structural resolvers stay scoped to their event loop.

Set `KEHRNEL_QUERY_CACHE_MAX_BYTES` (1–32 MiB per artifact cache, default 8 MiB), `KEHRNEL_QUERY_CACHE_ENTRIES` (0–4096), `KEHRNEL_QUERY_CACHE_TTL` (1–3600 seconds), and `KEHRNEL_QUERY_METADATA_TTL` (0–300 seconds) before starting the service. To disable ordinary artifact caching for comparison, use entries 0 and metadata TTL 0; prepared queries are unavailable when entries are 0. Memory budgets estimate Python object size; they are not process RSS limits.

A successful generated-code dictionary write immediately clears derived query artifacts in that worker; ordinary writes that do not change the dictionary keep the cache warm. Other workers still observe the metadata TTL.

Out-of-band changes to mutable dictionaries/index mappings are visible after metadata refresh, not instantaneously across workers. Prefer immutable, versioned activation inputs; invalidate/restart workers after administrative dictionary, template or storage-layout changes. Stored path discovery can depend on data structure, so such changes need the same invalidation treatment. Database documents themselves are read on every query.

Handles expire, can be evicted, and disappear on restart. Wrong-tenant, unknown and expired handles return 404; changed metadata returns 409. Reprepare once on these responses. Handles are **worker-local**: use one ASGI worker per service instance plus instance affinity for prepared clients, or use ordinary AQL caching when requests can land on arbitrary workers. HTTP keep-alive alone does not guarantee affinity across a client's connection pool. A client retry is not a substitute for correct routing.

## Measurements and a Tieto benchmark

The HTTP domain endpoints emit `Server-Timing` for metadata, compile/bind, database fetch and service processing, plus `X-Kehrnel-Query-Cache`. These service timings exclude parts of authentication/routing and response transmission. Runtime results report setup/compile and database/result-normalization durations in `explain.timings`.

`db_fetch` / `kehrnel_db_ms` includes pool wait, network, MongoDB execution and cursor consumption. It is not pure database server time. Obtain MongoDB execution statistics separately, outside timed runs.

Run the isolated microbenchmark from the checkout:

```sh
PYTHONPATH=src python scripts/benchmark_openehr_queries.py --iterations 300
```

It uses the real RPS compiler with synthetic storage and checks consistent result fingerprints. It excludes HTTP, authentication, full runtime dispatch and actual database work. It measures compiler overhead, not production throughput.

Recorded on 2026-12-16, Python 3.12.13, macOS ARM64, 300 sequential calls per case:

| Case | Median | p95 |
| --- | ---: | ---: |
| Cold compiler and metadata | 0.686 ms | 0.756 ms |
| Warm exact query and parameters | 0.119 ms | 0.133 ms |
| Changing parameters, ordinary compilation | 0.341 ms | 0.376 ms |
| Changing parameters, prepared binding | 0.150 ms | 0.167 ms |

[Raw benchmark report](benchmarks/openehr-query-no-io-2026-12-16.json). For this small query, ordinary exact-cache hits are slightly faster than prepared binding; preparation helps when parameter values change. These are synthetic compiler measurements, not timings for Tieto’s API or database.

For an explicitly selected test deployment, use a bounded literal query with deterministic ordering and a stable dataset:

```sh
PYTHONPATH=src python scripts/benchmark_openehr_queries.py \
  --url https://YOUR-HOST/api/domains/openehr/ \
  --environment YOUR-ENVIRONMENT --aql-file benchmark.aql --iterations 100
```

Set `KEHRNEL_BENCHMARK_API_KEY` through the environment. This mode performs live reads and compares ordinary and prepared HTTP results before reporting p50/p95/p99 and sequential throughput. It requires worker affinity; an expired/misrouted handle fails the benchmark instead of hiding retry time.

For Tieto's evaluation, collect these additional baselines with the same parameters, filters, limits, ordering and complete cursor consumption:

1. Direct MongoDB execution of the compiled pipeline, from the same host as Kehrnel.
2. Embedded runtime execution with a persistent runtime and MongoDB client.
3. HTTP execution from Tieto's intended application host, with persistent connections.

Run cold and warm cases separately, then test realistic concurrency and dataset sizes. Include patient lookups and cross-patient Atlas Search, and measure full result consumption and serialization. Check result equality before comparing timings. Inspect indexes, Atlas Search mappings, examined/returned documents, result sizes and database distance if database time dominates. The synthetic measurements do not establish live Tieto database or end-to-end API performance. Validate those separately after deployment with Tieto’s representative queries and intended application host.

## Integrity release behavior

See [model integrity and rollout](openehr-model-integrity.md). Cohorts default to
the complete base store; incomplete Search projections cannot exclude rows.
Indexed snapshots add a coverage/index admission read on each execution, including
prepared execution. Rebenchmark after these semantic changes; the older compiler
measurements above are historical and do not measure this release or live Atlas.

On 2026-12-17, the same 300-call synthetic benchmark measured p50/p95 of
0.778/0.961 ms cold, 0.140/0.170 ms warm, 0.385/0.474 ms with changing ordinary
parameters, and 0.172/0.201 ms with prepared binding. These are compiler/runtime
overheads without database or HTTP work, not a Tieto end-to-end performance claim.
[Raw report](benchmarks/openehr-query-no-io-2026-12-17.json).
