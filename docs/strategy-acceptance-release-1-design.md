# Strategy acceptance, release 1: design and milestones

Status: **design for implementation, 2026-12-24.** Implements release 1 of
[strategy-acceptance.md](strategy-acceptance.md): conformance outcomes with
diagnostic timing, no performance measurements. This note maps the
specification onto Kehrnel's existing modules and fixes the order of work.
Healthcare Data Lab's client is already merged (HDL PR #129) and hides
itself until `GET /health` advertises `acceptance`; its mocked Kehrnel in
`tests/e2e/strategy-acceptance.spec.mjs` is the payload fixture to match.

## Findings that shape the design

- **No openEHR manifest declares interaction contracts yet.** `rps_dual`,
  `rps_dual_ibm` and `analytics` all have `interaction_contracts: []`. Suites
  attach to contracts, so step one is to declare them.
- **Releases already show how to write to the factory.** `runtime.compile_release`
  and `runtime.list_releases` open the activation's factory database and use
  `config_releases.RELEASES_COLLECTION`. Acceptance runs follow the same path
  with their own collections.
- **The synthetic job manager is generic.** `SyntheticJobManager.create_job`
  runs any strategy op off the API loop with queued/running/cancel states and
  a persistent store (`synthetic_jobs_store`). Acceptance runs reuse it with
  `type: "acceptance"` rather than a second job system.
- **Existing fixtures carry queries, not expected results.**
  `tests/fixtures/tieto-stored-queries.json` holds five AQL queries (customer-named;
  the inventory copy is renamed `openehr-stored-queries.json`) and
  `kehrnel-aql-contract.json` holds AQL cases with ASTs. Expected *results*
  for the conformance corpus must be authored against the generated corpus;
  nothing can be derived from running the strategy.
- **The native openEHR REST surface lives in `api/domains/openehr/`** (ehr,
  ehr_status, composition, contribution, directory, template, aql). Native
  conformance scenarios call these routes in-process through the FastAPI test
  client, so what is measured is the customer-facing contract, not an internal
  shortcut.

## Modules

```
src/kehrnel/engine/core/acceptance/
├─ __init__.py
├─ models.py        Suite, Scenario, Plan, Run, Outcome (pydantic); outcome enum;
│                   comparison key; diagnostic record
├─ registry.py      loads suites: built-in (kehrnel/acceptance/suites/*.json) and
│                   strategy packs (<pack>/acceptance/*.json); resolves which apply
│                   to an activation from its manifest's interaction_contracts
├─ corpus.py        deterministic corpus description: generator op, seed, definition
│                   digests → corpus_digest; drives synthetic_generate_batch
├─ planner.py       plan(): store checks (test purpose, ready), release digest at run
│                   start, scenario applicability (blocked/not_applicable with reasons),
│                   estimate from the suite's recorded durations
├─ executor.py      run(): phases generate → load → execute → verify → report;
│                   per-scenario driver dispatch; cancellation; diagnostic timing
├─ drivers/
│   ├─ openehr_rest.py   native: EHR, EHR_STATUS, COMPOSITION, DIRECTORY,
│   │                    CONTRIBUTION, template, stored query, AQL over the domain router
│   └─ strategy_op.py    compiled: dispatch a manifest op with parameters
├─ expectations.py  compares meaning: row multiplicity, null vs absent, ordering,
│                   occurrence identity, version identity, temporal precision,
│                   reconstructed-object equality; sampled vs exhaustive
├─ store.py         factory collections acceptance_runs, acceptance_run_artifacts;
│                   immutable writes; size cap and retention for artifacts
└─ report.py        summary, markdown and json report, redaction, compare()
```

API: `src/kehrnel/api/core/admin/acceptance_routes.py`, included from the
admin router. CLI: `acceptance_app` in `cli/unified.py` (`kehrnel acceptance
suites|plan|run|runs|report|compare`).

Suites: `src/kehrnel/acceptance/suites/openehr.rest-aql/1.0.4-2/` holds
`suite.json` (inventory and scenarios), `fixtures/` (expected results keyed by
scenario and corpus digest) and `README.md` naming the spec sections covered.
The analytics operation pack lives with the strategy:
`engine/strategies/openehr/analytics/acceptance/operation-pack.json`.

## Data shapes

The shapes HDL already consumes (field names are the contract):

```jsonc
// GET .../activations/{slot}/acceptance/suites
{ "suites": [ { "id": "openehr.rest-aql", "version": "1.0.4-2", "name": "openehr.rest-aql",
                "kind": "conformance" | "operation-pack",
                "contract_ids": ["openehr.rest", "openehr.aql"], "contract_name": "openEHR REST API · AQL",
                "standard": "openEHR REST API 1.0.4 / AQL 1.1.0" } ] }

// POST .../acceptance/plan  { "suite_id", "data_store", "corpus": { "seed" }? }
{ "plan": { "plan_id", "suite_id", "suite_version",
            "data_store": { "id", "database", "purpose": "test" },
            "configuration_release": { "version": 4, "digest": "sha256:…" } | { "digest": "sha256:…" } /* live */,
            "corpus": { "seed": 20261224, "digest": "sha256:…", "description": "synthetic, seed 20261224 · 48 patients · 612 compositions" },
            "scenarios": { "total": 184, "required": 171, "optional": 13 },
            "will_not_run": [ { "count": 6, "reason": "Atlas Search unavailable in this environment (blocked)" } ],
            "estimated_duration": "about 4 minutes", "expires_at": "…" } }

// POST .../acceptance/runs { "plan_id" }  → 202
{ "run": { "run_id", "status": "queued", "key": { …comparison key… }, "phases": [], "started_at" } }

// GET .../acceptance/runs/{run_id}
{ "run": { "run_id", "status": "queued|running|completed|failed|cancelled",
           "key": { "suite_id", "suite_version", "corpus_digest", "strategy_id", "strategy_name",
                    "strategy_version", "configuration_release_digest", "configuration_release_version"?,
                    "data_store_id", "environment_id" },
           "phases": [ { "name": "execute", "status": "running", "progress": { "done": 97, "total": 184 } } ],
           "outcomes": [ { "id", "category", "name", "requirement_ref", "required": true,
                           "outcome": "passed|partial|failed|unsupported|blocked|not_run|not_applicable",
                           "check_mode": "exhaustive|sampled", "message"?, "artifact_ref"?,
                           "diagnostic": { "elapsed_ms": 412, "rows": 4, "bytes": 1229 }? } ],
           "summary": { "outcomes": { "passed": 158, … }, "required": { "total": 171, "passed": 160 },
                        "by_category": { "AQL": { "passed": 83, … } } },
           "manifest": { "kehrnel_version", "strategy": {…}, "mongodb_version", "python", "host": "…", "corpus": {…} } } }

// GET .../acceptance/runs/{run_id}/report?format=json|markdown
{ "format": "markdown", "content": "# …", "filename": "acceptance-<run_id>.md" }

// GET /environments/{env}/acceptance/compare?runs=a,b
{ "comparison": { "runs": ["a","b"], "changed": [ { "id", "category", "name", "from", "to" } ], "unchanged": 176 } }
// 409 { "error": { "code": "RUNS_NOT_COMPARABLE", "message", "details": { "differs": ["corpus_digest"] } } }
```

Error codes: `ACCEPTANCE_SUITE_NOT_FOUND`, `ACCEPTANCE_STORE_REFUSED`
(production or not ready), `ACCEPTANCE_PLAN_EXPIRED`, `ACCEPTANCE_RUN_NOT_FOUND`,
`ACCEPTANCE_RUN_ACTIVE` (one run per store at a time), `RUNS_NOT_COMPARABLE`.

## Rules, as code

- `planner` refuses a store unless `purpose == "test"` and `ready`. It records
  the configuration release digest of the store, or the digest of the live
  configuration (`config_releases.build_content` without writing a release).
- `executor` never derives an expectation from the strategy. `expectations`
  only receives fixture data and the strategy's answer.
- Each executed scenario records `diagnostic` from a monotonic clock around
  the driver call, plus rows and bytes of the answer. Blocked, unsupported and
  not-run scenarios carry no `diagnostic`. The report never sums, ranks across
  runs or scores these values; `report.compare` ignores them.
- A scenario the strategy does not advertise (its manifest lacks the
  capability or op) is `unsupported` and stays in the required denominator.
- A run needs an empty test sandbox: `planner` asks the native API for the
  composition count and refuses (`ACCEPTANCE_STORE_REFUSED`) when it is not
  zero, so the reference evaluator and the strategy see the same corpus. The
  corpus stays in the sandbox after the run (its canonical form in
  `_kehrnel_acceptance_corpus`) so people can inspect what was asked; the
  sandbox's own "Empty" action removes it. Nothing in the run deletes data.
- The `generate` phase uploads the suite's OPTs through the native template
  endpoint, generates compositions with Kehrnel's template generator (the
  same `kehrnelGenerator` the strategies' synthetic op uses, seeded) and loads
  them through the native API: `PUT /ehr/{ehr_id}` per patient, then
  `POST /ehr/{ehr_id}/composition` per composition, so every record carries a
  real version uid and entered the sandbox the way a customer's data does.
  The canonical body of each composition is kept in `_kehrnel_acceptance_corpus`.
  When the suite asks for shaping, a few compositions are then updated and
  deleted through the same API and the corpus documents record it (M2).
  The `load` phase reads the canonical corpus back; AQL expectations are
  computed from it by `corpus.EVALUATORS`, never by the query engine.
  Decided in M2 after the first attempt: the strategies' bulk generator op
  (`synthetic_generate_batch`) writes composition documents the REST layer
  cannot address (base id, no version), so a corpus written by it has no
  REST-level history. That is reported as a finding on the strategies; the
  acceptance corpus does not depend on it.
- Scenario order inside a suite matters: AQL scenarios run before the
  COMPOSITION lifecycle writes, so corpus counts stay exact.
- `store` writes runs once at completion plus phase updates; outcomes are
  appended as phases finish. Artifacts over 256 KiB per scenario are
  truncated with a note. Runs are never deleted by store drop or recreate.
- Reports redact with `engine/core/redaction.py` and additionally drop
  environment ids, database names and hosts; the store id and names of
  strategies, suites and scenarios remain.

## Interaction contracts to declare (step 1)

```jsonc
// rps_dual, rps_dual_ibm
{ "id": "openehr.rest", "name": "openEHR REST API", "mode": "native", "kind": "api",
  "authority": "openEHR", "standard": "openEHR REST API 1.0.4", "contract": "openehr-rest/1.0.4" },
{ "id": "openehr.aql", "name": "AQL", "mode": "native", "kind": "query",
  "authority": "openEHR", "standard": "AQL 1.1.0", "contract": "openehr-aql/1.1.0" }
// analytics
{ "id": "openehr.analytics.operations", "name": "openEHR analytics operations", "mode": "compiled",
  "kind": "query", "authority": "kehrnel", "contract": "openehr-analytics/0.1",
  "operations": ["analytics_ingest", "analytics_preview", "analytics_coverage", "analytics_rules"] }
```

Add a contract test that every published strategy with MongoDB storage
declares at least one interaction contract.

## Milestones

**M1, skeleton with one real scenario family (target: first working `plan` and `run`).**
Models, registry, store, planner, executor with the `openehr_rest` driver for
the AQL family only; the `openehr.rest-aql` suite with the five stored
queries (renamed, with authored expected results for the deterministic
corpus) plus the `kehrnel-aql-contract.json` cases as `passed`/`failed`
operator checks; `/health` capability; the six admin routes; CLI `suites`,
`plan`, `run`, `runs`. Acceptance: HDL's e2e fixture shapes are produced by a
real Kehrnel against a local MongoDB.

**M2, the openEHR inventory.** EHR, EHR_STATUS, COMPOSITION (create, read,
update, delete, versions), DIRECTORY, CONTRIBUTION, templates, stored queries;
canonical, FLAT and STRUCTURED format rows; negative cases; `partial` for
formats accepted only through canonical escape. Corpus shaped per the
specification (short/typical/long histories, repeated siblings, optional
paths, time zones, versions and deletions). Report and markdown. Acceptance:
running against `rps_dual` and `rps_dual_ibm` on the same corpus produces two
comparable runs; `compare` works.

**M3, the analytics operation pack and the CI gate.** `strategy_op` driver;
pack with promoted queries and projection agreement with authoritative
compositions; `compare`; the contract test running the openEHR suite against
the deterministic corpus and failing on any `failed` required scenario; MCP
read-only tools (`acceptance_suites`, `acceptance_runs`, `acceptance_report`)
and the documentation bundle entry.

Order within each milestone: models and fixtures first, then the driver, then
the routes. No route is added before its payload is produced by a unit test.

## Deferred

Everything in the specification's "Deferred" list, plus: FHIR suite
(`fhir.rest-search`, reusing `fhir_gen` schema conformance and the
implementation-guide registry), per-scenario re-run from HDL, run retention
policy UI, suite authoring tools for customers.

## Open points, decided in M1 (2026-12-24)

1. **Expected results.** A reference evaluator (`corpus.EVALUATORS`) computes
   them per run from the canonical corpus the generator wrote. The suite
   names the evaluator and its arguments; nothing is hand-authored against a
   particular generator output, so a generator change cannot silently make
   the fixtures stale. The five stored queries reference archetypes that the
   two reference templates do not contain, so they are optional "executes
   with HTTP 200" scenarios until the corpus gains matching templates.
2. **Corpus size.** 48 patients, two templates (the RPS Dual reference OPTs),
   about 288 compositions. Two more templates come with M2's corpus shaping.
3. **One run per store at a time**, any number per activation
   (`ACCEPTANCE_RUN_ACTIVE`). The sandbox must be empty when the run is planned.
4. **Seed.** `synthetic_generate_batch` accepts `seed` and seeds the process
   generator; identifiers stay random, which is why expectations are computed
   from the corpus rather than fixed. The corpus digest covers op, seed,
   payload and OPT digests: the recipe, not the bytes.

## First live run (2026-12-24, `openehr.rps_dual` on a local Atlas deployment)

Three judging rules were added after the first complete run, so that a
representation difference never hides a correct answer and a correct answer
never passes as spec-conformant:

- **Row shape.** An AQL RESULTSET whose `rows` are objects keyed by column
  name is compared by value after reordering into column order, and the
  scenario is `partial`, since the standard returns each row as an array.
- **Date-times by instant.** `2025-01-02T03:04:05` equals
  `2025-01-02T03:04:05+00:00` and `…Z`; a value without a zone is taken as
  UTC, as the generator wrote it.
- **Ties under `ORDER BY … LIMIT`.** The evaluator returns the whole ordered
  candidate list; any answer whose rows are all candidates and whose order
  values equal the expected cut is accepted. The generator now draws distinct
  timestamps (2018–2025, seeded), so ties are rare anyway.

Two suite mistakes were fixed by the run: COMPOSITION captures take the
version uid from the `ETag` header rather than the body, and the grammar
scenarios bind their archetypes and names to ones the corpus actually
contains. The reference immunization OPT declared a stray template id
("prova conf TST"); it now declares `sample_immunization_list_v0.5` like the
rest of the reference pack.

Result: 44 scenarios, 24 passed, 14 partial, 6 failed, none blocked. The
findings about the strategy, all honest and reproducible from the report:

| Scenario | Finding |
| --- | --- |
| `tpl-1`, `ehr-2` | Template list and EHR use `_id` where the spec names `template_id` / `ehr_id` (partial) |
| `aql-1` … `aql-10` | Correct answers, rows as objects instead of arrays (partial) |
| `comp-1`, `comp-3` | `Prefer: return=representation` answers `{uid, time_created, data}` instead of the COMPOSITION (partial) |
| `aql-11` | An unknown archetype predicate is ignored and returns rows instead of none |
| `aql-12`, `aql-g-negated` | `NOT CONTAINS` is refused unless `X-AQL-Feature-Mode: extended` is sent |
| `sq-get-all-diagnoses` | `FROM EHR CONTAINS …` without an alias is rejected |
| `comp-7` | A deleted composition answers 200 instead of 204 |
| `comp-9` | A malformed composition answers 422 instead of 400 |

A required scenario can be `partial`, so "required passed" reads 13 of 29
until these are addressed in the strategies, which is the point of the suite.

## M2 live runs (2026-12-25, `openehr.rps_dual` and `openehr.rps_dual_ibm`, same corpus)

Suite `openehr.rest-aql/1.0.4-2`: 83 scenarios on the specification base path
(`/openehr/v1`), covering templates, EHR and EHR_STATUS, AQL (JSON body, GET
`?q=`, `query_parameters`, `offset`/`fetch`, `ehr_id` query parameter),
versions and deletions, the grammar cases, stored queries, COMPOSITION,
DIRECTORY and CONTRIBUTION. The corpus is generated in-process from the four
OPTs and loaded through the native REST surface, then shaped: six
compositions updated through `PUT … If-Match` and six deleted, so
`versioned_composition`, `revision_history`, "deleted is excluded from AQL"
and "updated is reflected in AQL" are real scenarios rather than fixtures.

The runs fixed four engine mistakes: placeholders of any captured kind
(`{ehr_status:…}`, `{directory:…}`, `{contribution:…}`) resolve, and a
missing one blocks the scenario instead of leaking the literal; `row_count`
counts `items` (REVISION_HISTORY, FOLDER) as well as RESULTSET `rows`; the
contribution fixture no longer states an audit `system_id`, which the server
owns; and the ingestion runtime gate accepted only the default slot, so a
variant slot (`openehr:rps-dual-ibm`) answered 503 on every composition
write. The bulk generator operation (`synthetic_generate_batch`) is not used
by the corpus any more: it writes compositions that the REST surface cannot
address (ObjectId `_id`, no EHR record), which is itself a finding for the
strategy.

| Run | Strategy | passed | partial | failed | unsupported | blocked |
| --- | --- | --- | --- | --- | --- | --- |
| `run-144e0a094360` | `openehr.rps_dual` | 67 | 2 | 10 | 4 | 0 |
| `run-d4719463d4ee` | `openehr.rps_dual_ibm` | 57 | 2 | 20 | 4 | 0 |

Both runs carry corpus digest `sha256:95547faf…`, so `compare` accepts them
and lists ten scenarios that pass on `rps_dual` and fail on `rps_dual_ibm`.
Each run takes about five seconds end to end on the local deployment.

Findings common to both strategies (beyond those of the first live run,
which still hold):

| Scenario | Finding |
| --- | --- |
| `es-2` | `PUT ehr_status` creates the next version but ignores the submitted `name` (partial) |
| `aql-7` | The `ehr_id` query parameter of `POST /query/aql` is ignored: the count is for every EHR |
| `vd-5`, `comp-13` | `DELETE composition` answers 200 instead of 204 |
| `comp-15`, `con-3` | Malformed bodies answer 422 instead of 400 |
| `comp-10`, `comp-11` | FLAT and STRUCTURED formats answer 406 (unsupported, not failed) |
| `sqd-1`, `sqd-2`, `sqd-3` | Stored query definitions have no route; a stored query cannot be executed by name |

Findings specific to `openehr.rps_dual_ibm`:

| Scenario | Finding |
| --- | --- |
| `aql-3`, `aql-4`, `aql-5` | Archetype predicates on COMPOSITION return no rows, so counts and ordered lists are empty |
| eight `aql-g-*` | Queries with a nested CONTAINS and a WHERE on the nested item are refused: "Exact repeated-instance queries require full pi chains in a new collection" |

Everything the corpus shaping made observable passes on both strategies:
updated compositions have two versions in `revision_history`, deleted ones
are excluded from AQL and from `GET composition`, `versioned_composition`
and `version` lookups by version uid work, and `offset`/`fetch` paging
returns the expected cut. The planner and the report state the shaping
("6 updated and 6 deleted through the API") next to the corpus recipe.

## M3 live runs (2026-12-25, `openehr.analytics` operation pack and the CI gate)

Suite `openehr.analytics.operation-pack/0.1.0`: 25 scenarios, all on the
`strategy_op` driver, each advertised by the operation it exercises. Five
categories: rules and setup (`analytics_rules`, the business catalog,
`analytics_preview` state), projection agreement (counts per template and
per patient against the corpus inventory, timelines, the update and delete
paths), plans and jobs, authoring (`analytics_propose_rules` from the two
reference OPTs shipped as `text_files` fixtures) and rejections (malformed
payloads answer 400 with `OP_REJECTED`). Expected rows come from a corpus
evaluator (`analytics_group_count`) rather than from fixtures, so the suite
stays true when the seed or the shaping changes.

The corpus recipe is `template-generator/analytics-ingest`: the same
in-process generator as the REST suites, but each composition is wrapped in
the strategy's source envelope (`_id`, `ehr_id`, `template_id`,
`composition_version`, `composition_date`, `canonicalJSON`) and sent through
`analytics_ingest`, which must answer `projected`. Shaping is also an
operation: an update is the next `composition_version` with a shifted start
time, a delete is the same envelope with `deleted: true` and must answer
`deleted`. The corpus inventory keeps `envelope` so a scenario can replay a
record (`corpus:document:N`, `corpus:updated:document:N`,
`corpus:deleted:document:N`) and compare the strategy's answer with the
document it was given. Planning refuses with `ACCEPTANCE_RULES_MISSING`
when the activation's rules do not cover every template of the suite, and
counts the published corpus in the activity and projection-state
collections, not only in the acceptance corpus collection.

What the live runs found and fixed:

- `verify_artifacts` could not read a role-keyed plan: `collections` and
  `indexes` as dictionaries, index options (`unique`, `expireAfterSeconds`)
  next to the keys rather than under `options`. Verification now accepts both
  shapes and compares only MongoDB index options, never plan metadata such
  as `requirement` or `purpose` (the first attempt compared those too and
  failed every `rps_dual` verification).
- The analytics `storage` step answers `DATA_STORE_SETUP_INCOMPLETE` while
  the `business_facts` search index builds; the caller retries the step.
- Analytics queries need an indexed leading predicate (`template_time`,
  `patient_time`, `daily_activity`), so every suite query names a template
  or a whole-day window; a query over compositions is promoted to the daily
  rollups when it can be, and the rollup path requires the window too.
- Rows come back value-first (`{value, group}`); the judge orders keyed
  rows by the expectation's declared `columns`, and object rows are
  `partial` only for the REST driver, where the specification fixes the
  shape.
- `analytics_business_catalog` requires `as_of`; preview status lives under
  `state.status`. Both are the strategy's contract and the suite follows them.
- Activation `rules` reject a `_id` on each rule; the pack writes its rule
  fixtures without one.

| Run | Suite | passed | partial | failed | unsupported | gate |
| --- | --- | --- | --- | --- | --- | --- |
| `run-3f89e02660f6` | `openehr.analytics.operation-pack` | 25 | 0 | 0 | 0 | ok |
| `run-b9b2407ce8ac` | same, through `kehrnel acceptance run --wait --fail-on-required` | 25 | 0 | 0 | 0 | ok, exit 0 |
| `run-404b089a8b7f` | `openehr.rest-aql` on `openehr.rps_dual`, through `tests/contract/test_acceptance_gate.py` | 67 | 2 | 10 | 4 | fails: 7 required scenarios |

Corpus of the pack: 101 compositions generated, 97 live after shaping (four
updated, four deleted), 24 patients, two templates. A run takes about four
seconds. The gate verdict (`report.gate`) is the one object behind the CLI
exit code, the contract test and the MCP `acceptance_runs` summaries: `ok`
only when the run completed and no required scenario `failed`; required
scenarios that were `blocked` or never ran are reported as unverified so a
green gate cannot come from an interrupted run. The contract test fails
honestly on `rps_dual` today for the findings listed under M2 (`aql-7`,
`vd-5`, `comp-13`, `comp-15`, `con-3`, `sqd-*`); it is the strategy's
backlog, not the suite's.

MCP: three read-only tools (`acceptance_suites`, `acceptance_runs`,
`acceptance_report`) scoped to the activation of the request; starting a run
stays with the admin API and the CLI. The specification and this note are in
the documentation bundle.
