# Domain benchmarks across persistence strategies

A domain owns the canonical API, supported query contracts, templates, generators,
independent expected results and report. A strategy adapter supplies storage setup,
capability declarations, its configured API endpoint and optional diagnostics.
Changing the strategy preserves the domain workload and dataset seed.

Kehrnel owns the benchmark implementation and its public management API: catalogs,
generation, execution, correctness checks, measurements, cancellation and reports.
It must be usable from an installed Kehrnel wheel, its CLI and its API without
HealthcareDataLab. HealthcareDataLab is an optional client that starts Kehrnel
runs and displays their status and reports; it does not own benchmark logic or
expected results. The current delivery exposes the packaged correctness runner
through Python/CLI. Benchmark HTTP endpoints are not implemented yet.

## Report categories

| Category | Questions answered |
| --- | --- |
| Operator and query correctness | Are supported predicates, functions, grouping, ordering, pagination and RM projections correct, including multiplicity and nulls? |
| API lifecycle | Do create/read/update/delete, ETags, stale writes, versions, contributions and error contracts behave correctly? |
| Single-patient queries | How do complete charts and filtered histories behave as records per patient increase? |
| Cross-patient queries | How do cohort selection, aggregation, selectivity and result limits scale across the complete store? |
| Cross-template queries | Do shared archetype paths work across template versions, and do absent optional paths return the expected nulls? |
| Ingestion and projection consistency | Are canonical inputs preserved, and when do exact reads and optional Search projections reflect writes? |
| Scale and concurrency | What are throughput, latency tails, resource use and failure rates under increasing volume and mixed load? |

These categories are report views. Each case also has independent tags for domain,
operation, patient scope, template scope, purpose, concurrency and execution mode.
A single-patient query can span several templates. An operator correctness case
can be reused in both patient scopes. Cross-patient does not imply Atlas Search.

## Domain and strategy boundaries

The openEHR contract comes from its pinned REST/OpenAPI and AQL definitions:
EHR creation, exact OPT registration, composition lifecycle, canonical retrieval
and supported query cases. The current packaged openEHR examples provide a first
correctness catalog and reusable data. FHIR should have its own domain contract
for the supported resource/release/profile and search surface. A nonstandard
strategy can expose an explicitly declared adapter contract without claiming a
standard API.

The shared orchestration layer schedules work, records measurements and writes a
common report. Domain plugins provide data and correctness oracles. Strategy
adapters provide setup/readiness checks and capability differences. The canonical
HTTP path is the comparable baseline. Native bulk ingestion or native queries
are separately labeled optional measurements; their throughput is not combined
with canonical API measurements.

A run pins the domain contract digest, exact OPT hashes, generator version and
seed, query catalog digest, strategy package/version/configuration digest, named
sandbox/store, database version, index definitions, client placement and limits.
The configuration database is separate from the benchmark data store. A proposed
sandbox job shows these bindings before execution and keeps them immutable.

## Two independent purposes

Correctness runs first on a small deterministic population containing repeated
siblings/events/sections, missing/null values, patient isolation, differing
versions, shared cross-template paths and deliberately incompatible templates.
Expected results come from canonical JSON traversal, analytic generation rules
and documented API lifecycle state. Expected rejections, unsupported capabilities
and unexecuted cases have separate statuses. A failed correctness gate prevents
performance results from being presented as a successful strategy comparison.

Performance then uses a selected workload at four configurable tiers, for example
100,000, 500,000, 2,000,000 and 10,000,000 compositions. Those are planned tiers,
not volumes already tested. Generate incrementally with one reproducible prefix
and stream records; retain seeds, hashes and sampled references rather than a
second full recovery copy. The execution plan estimates storage and duration and
requires explicit resource/time limits before a sandbox job starts.

## Realistic populations and workloads

Use template families with a documented clinical distribution and varied document
sizes. Patient history length should be skewed: short charts, longitudinal charts
and a small heavy-history cohort. Include sparse optional fields, repeated events,
template-version changes, correlated measurements and realistic code selectivity.
Use several exact OPT identities; keep incompatible same-ID OPTs in separate
stores. Cross-template correctness should not depend on analytics projections
covering every template.

At each tier, record load throughput, readiness, correctness samples and selected
read/query/update/delete workloads. Separate cold and warmed measurements;
repeat parameter sets and randomize strategy order. Sweep fixed concurrency
levels and include an explicitly defined mixed workload. Record timeouts and
failed operations alongside successful latency. API correctness cases need not
be repeated ten million times.

Search-enabled strategies need separate exact-base, indexed-candidate/hydration
and projection-freshness measurements. Wait for declared readiness before steady
state indexed tests. Measure lag deliberately in a separate write/read consistency
workload. An unavailable Atlas deployment is `not_run`, not a passing indexed test.

## Exhaustive report

The report includes:

- A reproducibility manifest and a capabilities/coverage matrix by category.
- Every case's expected/actual outcome, row multiplicity, required API feature
  mode, and whether rejection was intentional.
- API lifecycle and canonical reconstruction results, including sampled full
  compositions, authored values, array order and temporal precision.
- Per-tier and per-concurrency throughput, p50/p95/p99, operation counts,
  failures/timeouts, variance and warmup/repetition policy.
- Dataset distribution, selectivity, output row count and network payload size.
- BSON/storage/index size, dictionary memory, CPU/memory/I/O where observable,
  examined records/keys, query spills and index evidence.
- Projection generation/rebuild duration, consistency lag and readiness state.
- Comparable degradation curves, bottlenecks, costs when measured, and explicit
  limitations. Diagnostics are kept separate from canonical API result bodies.

Use tables for case coverage and interactive charts for volume/concurrency curves.
Keep operational reports private; public example reports use neutral synthetic
identifiers and contain no customer names or environment inventory.

## Sandbox integration path

Add Kehrnel benchmark management operations for a plan bound to a named store,
then asynchronous run/status, cancel and report operations. Reuse Kehrnel's
existing job orchestration and context binding infrastructure. Expose these as
Kehrnel management APIs alongside, rather than within, canonical domain APIs.
The HealthcareDataLab UI offers a small correctness run and a configurable
performance plan. It displays the actual strategy instance, data database,
contract/profile versions, planned volumes and runtime limits.

Implement in stages: packaged correctness catalog; canonical API lifecycle runner;
strategy adapter comparison on bounded data; scalable generators and resource
telemetry; then sandbox jobs and report visualizations. The current local work
implements the openEHR catalog, disposable query runner and REST ingestion tests.
The large-volume sandbox job, general strategy comparison service and GUI option
are a proposed next implementation; no 100k–10M load has been executed.
