# Strategy acceptance: conformance and performance evidence

Status: **handoff for implementation, decided 2026-12-24.** Supersedes the
"Kehrnel domain benchmark" draft. The principles of that draft are kept; its
scope is split into three releases, and its unit of ownership changes.

## Why

Customers who deploy a strategy ask three things: does it implement the
interface my application needs, is it fast enough at my scale, and what does
it cost to run. Today Kehrnel answers with scattered evidence: stored-query
fixtures in tests, ad-hoc JSON in `docs/benchmarks/`, the SNOMED
`benchmark-retrieval` command, and timings shown in Healthcare Data Lab. None
of it is comparable across strategies or across versions of one strategy.

## Decision 1: the unit is the interaction contract, not the domain

Every manifest already publishes `interaction_contracts` with a `mode`
(`engine/core/manifest.py`, [interaction-contracts.md](interaction-contracts.md)).
Acceptance evidence attaches to those contracts:

| Contract mode | Suite kind | Who defines what is expected |
| --- | --- | --- |
| `native` (openEHR REST and AQL, FHIR REST and search) | **Conformance suite**: inventory of the standard's interactions, formats and query language for one spec version. Requirements the strategy does not advertise stay in the inventory and count as `unsupported`. | The standard. Kehrnel ships one inventory per `(standard, version)`, shared by every strategy that claims it. |
| `compiled` / `hybrid` (openEHR analytics, CDISC study queries, future genomics) | **Operation pack**: the interactions the strategy promotes as its purpose, with their expected results. | The strategy pack. The pack is part of the strategy and versioned with it. |

A strategy with both modes gets both suites. A strategy is never measured on
an interaction it does not claim and the standard does not require. There is
no "domain benchmark" object; a domain is only a filter over contracts.

## Decision 2: three releases, in order

1. **Conformance.** Small deterministic corpus. Every requirement ends in one
   outcome: `passed`, `failed`, `partial`, `unsupported`, `not_run`, `blocked`,
   `not_applicable`. No latency in the headline. Expected rejection of invalid
   input is a passing negative case; rejection of a required valid request is a
   failure. Each executed scenario also records **diagnostic timing**: elapsed
   wall time, rows and response bytes, measured in-process where the suite
   runs. These are facts about that run, labelled `diagnostic` in the record
   and the report; they are never ranked, aggregated into a score, or
   compared across strategies. They exist so slow cases are visible early.
2. **Performance.** Workload tiers, executed only on scenarios that passed
   conformance in the same run. p50/p95/p99, completed vs offered throughput,
   rows and bytes, scheduled-request delay of the load generator. A tier is
   declared by patients, records per patient, template or profile mix, history
   depth and logical bytes; a record count alone is not a tier. Performance
   runs execute in a **dedicated runner** provisioned for the run (a pod or
   equivalent, sized and described in the run manifest) and torn down after
   results are stored, so the measurement is not shared with the Kehrnel
   service that serves users. The runner contract (image, inputs, result
   upload) is designed in the release 2 note.
3. **Resources, cost, recovery.** Process and database memory, storage by
   copy (records, versions, dictionaries, indexes, projections), index and
   projection build time, read-after-write lag, interrupted ingestion,
   restart. Pricing and failover only here, and only when 1 and 2 are stable.

This document specifies release 1 in full and fixes the record shape so that
releases 2 and 3 add fields without changing keys.

## Decision 3: rules that apply to every release

- Expected results never come from the strategy under test. Sources, in
  order of preference: canonical fixtures shipped with the inventory,
  generation rules of the synthetic corpus, independent semantic evaluation.
  Agreement with another implementation is supplementary evidence only.
- A failing scenario cannot improve a result by returning fewer rows or by
  rejecting expensive work.
- Values that were not measured are reported as `unavailable`, never as `0`.
  Each check records whether it was `exhaustive` or `sampled`.
- Results compare meaning, not text: row multiplicity, null vs absent,
  required ordering, occurrence identity of repeated siblings, reference
  targets, version identity, temporal precision, full-object reconstruction.
  Server-assigned metadata is checked against its contract, not compared
  blindly.
- Runs execute only against a data store with purpose `test`, named in the
  run plan. Production stores refuse acceptance runs.
- Reports carry no credentials, connection strings, environment identifiers
  or customer payloads. The corpus is synthetic and distributable.

## Model

```
suite                 (shipped with Kehrnel or with a strategy pack)
├─ id                 openehr.rest-aql/1.0.4-2 · openehr.analytics.operation-pack/<pack version>
├─ kind               conformance | operation-pack | performance (release 2)
├─ contract_ids[]     interaction contracts this suite exercises
├─ standard, version  native suites only
├─ corpus             generator id + seed + definition digests (OPTs, profiles, cohort rules)
└─ scenarios[]
   ├─ id, category, requirement_ref      (section of the standard, or pack operation id)
   ├─ request                            (abstract: operation + parameters, never a raw URL)
   ├─ expected                           (fixture digest, rule, or evaluator id)
   ├─ required                           true | false   (false = optional in the standard)
   └─ check_mode                         exhaustive | sampled

run                   (immutable, stored in the activation's factory database)
├─ run_id
├─ key                                   ← comparison key, see below
├─ plan                                  what the customer confirmed before start
├─ phases[]                              generate → load → execute → verify → report
├─ outcomes[]                            one per scenario
├─ summary                               counts per outcome, per category, per contract
├─ outcomes[].diagnostic                 release 1: { elapsed_ms, rows, bytes } per executed scenario
├─ measurements                          release 2+; absent in release 1
└─ manifest                              Kehrnel, strategy, driver, MongoDB and Python versions;
                                         host description; corpus seed and digests; wall clock
```

### Comparison key

```
(suite id, suite version,
 corpus digest,
 strategy id, strategy version,
 configuration release digest,          ← from activations/{slot}/releases
 data store id,
 environment id)
```

Two runs are comparable when they share the first three lines. Everything
after the corpus digest is what is being compared: another strategy for the
same contract, another version of the same strategy, or another configuration
release of the same version. Pinning a run to a configuration release is what
makes "v3 vs v4 on the same domain" a real comparison; stores that follow the
live configuration record the digest of that configuration at run start.

### Storage

Runs are documents in the activation's factory database
(`factory_database`, [strategy-factory-and-targets.md](strategy-factory-and-targets.md)),
collection `_kehrnel_acceptance_runs`, keyed by `run_id`, indexed on the
comparison key (plans wait in `_kehrnel_acceptance_plans` for fifteen
minutes). They are never written to the data store under test. Scenario
outcomes large enough to matter (full reconstructed objects, row dumps) go to
`_kehrnel_acceptance_run_artifacts` with a size cap of 256 KiB per scenario;
the run document keeps the reference.

Dropping or recreating a data store does not delete its runs; the run keeps
the store id and the store's database name at run time.

## Release 1 scope

### Suites to ship

1. `openehr.rest-aql` conformance, inventory for the openEHR REST API
   version the strategies already claim plus AQL. Sections: EHR and
   EHR_STATUS, COMPOSITION (create, read, update, delete, versions), DIRECTORY,
   CONTRIBUTION, templates (ADL 1.4 OPT), stored queries, AQL (SELECT, FROM
   with CONTAINS, WHERE operators, ORDER BY, LIMIT/OFFSET, functions,
   parameters, DISTINCT, aggregates). Formats: canonical JSON, FLAT and
   STRUCTURED, each with its own rows; a format accepted only through a
   canonical escape representation is `partial`, not `passed`. Seed the AQL
   rows from the five canonical stored-query fixtures already used by
   Healthcare Data Lab's sandbox validation and from `docs/benchmarks/`.
   Participants: `openehr.rps_dual`, `openehr.rps_dual_ibm`.
2. `openehr.analytics` operation pack: the queries and rebuild operations the
   analytics strategy promotes, with expected results derived from the
   generation rules of its synthetic corpus and the source-compatibility
   rules it already enforces. Includes projection agreement with the
   authoritative compositions for create, update, delete and version
   history, since that is the strategy's purpose.
3. `fhir.rest-search` conformance follows in the next iteration, reusing
   `fhir_gen`'s schema conformance and the implementation-guide registry;
   its inventory must reconcile tested behaviour with the served
   CapabilityStatement.

### Corpus

Generate compositions with Kehrnel's own template generator (the one behind
the strategies' synthetic op) from the suite's OPTs with a fixed seed, and
load them through the native API, the way customers load data: an EHR per
patient, a `POST` per composition, then a few updates and deletions so the
corpus has versions and history. Release 1 uploads the suite's templates
through the native API, loads the corpus into the test sandbox, keeps the
canonical compositions and derives expected AQL answers from them with a
reference evaluator that is not the query engine. The sandbox must be empty when the run is planned and
keeps the corpus afterwards; emptying it is the sandbox's own action
([release 1 design](strategy-acceptance-release-1-design.md)). The
conformance corpus is small and deliberately shaped:
short, typical and long histories; several templates sharing concepts;
repeated siblings with distinct occurrence identity; optional paths present
in only some records; empty optional fields, zero and false values; Unicode,
time zones, temporal precision; historical versions and deletions that change
which records match; invalid requests that must be rejected without partial
writes. The corpus digest is part of the comparison key, so changing the
generator or seed starts a new comparison series.

Judging rules that keep outcomes honest: an answer with the right values in a
non-standard shape (rows as objects, `_id` for `ehr_id`, a wrapped
representation) is `partial`, never `passed` and never `failed`; date-times
compare by instant, not spelling; `ORDER BY … LIMIT` accepts any valid cut
among rows that tie on the order value. Captures of created resources use the
`ETag` header the standard guarantees, not the response body. A format the
strategy declines (HTTP 406 or 415 on a scenario tagged `format`) and a route
the strategy does not serve at all (a bare framework 404) are `unsupported`,
not `failed`: the suite reports what is missing without calling it wrong.
A scenario whose placeholder was never captured by an earlier scenario is
`blocked`, so a cascade is never read as a strategy failure.

### API

Admin router, same auth and scope headers as data stores.

```
GET  /acceptance/suites                                   list suites, filter by contract/standard/strategy
GET  /acceptance/suites/{suite_id}                        inventory with scenario ids and categories
GET  /environments/{env}/activations/{slot}/acceptance/suites
                                                         the suites that apply to this activation's
                                                         interaction contracts (what HDL calls)

POST /environments/{env}/activations/{slot}/acceptance/plan
     { suite_id, data_store, corpus?: { seed } }
     → the plan: store id and database, configuration release digest the run
       will record, scenario count by category, scenarios that will be
       not_run/blocked with reasons, estimated duration, refusal if the
       store is production or not ready

POST /environments/{env}/activations/{slot}/acceptance/runs
     { plan_id }                                          starts a job; returns run_id
GET  /environments/{env}/activations/{slot}/acceptance/runs            list, newest first, with summary
GET  /environments/{env}/activations/{slot}/acceptance/runs/{run_id}   full run (phases, outcomes, manifest)
POST /environments/{env}/activations/{slot}/acceptance/runs/{run_id}/cancel
GET  /environments/{env}/activations/{slot}/acceptance/runs/{run_id}/report
     ?format=json|markdown                               shareable, no credentials. Always a JSON
                                                         envelope { format, content, filename }:
                                                         `content` is the markdown text or the
                                                         report object
GET  /environments/{env}/acceptance/compare?runs=a,b     only when comparable; otherwise 409 with
                                                         the differing key fields
```

Progress is phase-based (`generate`, `load`, `execute`, `verify`, `report`)
and cancellable. A cancelled run is stored with outcome `not_run` on the
remaining scenarios; it is never deleted silently.

### CLI

`kehrnel acceptance suites`, `kehrnel acceptance plan`, `kehrnel acceptance
run [--wait]`, `kehrnel acceptance runs`, `kehrnel acceptance status`,
`kehrnel acceptance cancel`, `kehrnel acceptance report [--format markdown|json]
[--out file]`, `kehrnel acceptance compare`. Same options as the API
(`--env`, `--slot`, `--data-store`, `--seed`); the wheel must be able to run
the openEHR suites against a local MongoDB with no Healthcare Data Lab.
`kehrnel acceptance run --wait --fail-on-required` is the CI gate: exit code 2
when any required scenario failed, with the verdict printed next to the run
(`partial` and `unsupported` are findings, not gate failures; required
scenarios that were blocked are listed as unverified). The same verdict is
`report.gate()` in the engine and `tests/contract/test_acceptance_gate.py`,
which runs a suite against a live Kehrnel named by `KEHRNEL_ACCEPTANCE_GATE_*`
and is skipped otherwise.
Migrate `terminology benchmark-retrieval` into this model when SNOMED gets an
operation pack; until then leave it.

### Documentation and MCP

Add this document to the MCP documentation bundle. Advertise the feature in
`GET /health` (`capabilities: [..., "acceptance"]`); clients hide the whole
feature when it is absent, so an older Kehrnel never receives acceptance
calls. An agent must be able to
list suites, read the latest run of an activation and read a report; it must
not start runs in release 1. The MCP tools are `acceptance_suites`,
`acceptance_runs` (summaries only: status, suite, comparison key digests,
outcome counts) and `acceptance_report` (markdown or the public run JSON);
all three take the activation slot and are read-only.

### Deferred (from the original draft), explicitly

Performance tiers, the dedicated runner, load generator, concurrency sweeps,
soak tests, resource and storage curves, cost models, equal-budget
comparison, failover, cold vs warm cache controls, resumable large loads. Each of these gets a design note
before release 2 or 3 starts. Do not pre-build fields for them in the run
document beyond the reserved `measurements` object.

## Healthcare Data Lab

Healthcare Data Lab is a client of this API. It will show, per active
strategy, the suites available for its contracts, the plan confirmation, run
progress, the report, run history and a comparison of two comparable runs;
and, on the public portal, a conformance statement generated from the latest
stored run next to the standard API reference. Its proposal lives in the
HDL repository. Nothing in HDL measures or evaluates anything.

## Acceptance of this release

- Running `openehr.rest-aql` against `openehr.rps_dual` and
  `openehr.rps_dual_ibm` on the same corpus produces two comparable runs,
  and `compare` shows per-scenario differences.
- A requirement the strategy does not advertise appears in the report as
  `unsupported`, not as absent.
- Changing the configuration release of a store and re-running produces a
  new run that compares to the previous one.
- A run against a production store is refused at `plan`.
- The markdown report contains no connection details, environment ids or
  database names beyond the store id.
- CI runs the openEHR conformance suite against the deterministic corpus
  and fails on any `failed` outcome for a `required` scenario.
