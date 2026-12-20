# MongoDB openEHR architecture page review

Reviewed 20 December 2026 against the current Kehrnel checkout.

Source: https://www.mongodb.com/docs/atlas/architecture/current/solutions-library/openehr-persistance-layer/

The page loads successfully. Its central architecture remains valid: one
semi-flattened composition document, reversed paths, reconstructable nodes,
optional slim search projection, and AQL compilation with workload routing.
Keep that explanation. The article is an RPS Dual solution, not the complete
Kehrnel platform manual. The external page was not edited.

## Updates needed in the walkthrough

- Add explicit named activation slots (`--variant clinical`) and per-request
  `--slot openehr:clinical --data-store store-1`. Domain-only examples still apply
  to a legacy single-slot/single-store activation, but become ambiguous when
  more stores or strategies are present.
- Inspect activation setup results and data-store readiness. Additional stores
  require storage, dictionaries and verify steps. Generating a Search definition
  is not proof that its index is installed/queryable; retry verification while
  Atlas builds. Do not use `--force` as the normal activation path.
- Describe MCP alongside API/CLI and point to the maintained setup/configuration
  guide. FHIR/other strategies are described as future scope even though these
  four strategy families now exist; the platform paragraph needs updating.
- Correct the PowerShell example: use `$env:MONGODB_URI = "..."` and
  `$env:MONGODB_DB = "openEHR_demo"`, not `set ...` followed by `exit`.
- Separate terminals: `./startKehrnel` runs in the foreground. Activate `.venv` in
  the CLI terminal; do not imply the following export runs while the server holds
  the first shell. Explain local launcher's auth defaults and server-side bindings
  for authenticated deployments instead of generalizing the plaintext example.
- The AQL illustration has no patient restriction, but the following MQL adds an
  `ehr_id` predicate. Either add that predicate to the illustrated AQL or label
  it as a different patient-scoped query. Its Search example also ends at
  2025-04-13 while the preceding AQL ends at 2026-02-13. Align these bounds.
- Set CLI domain and strategy context before `common generate` / `common validate`,
  or pass their `--domain` and `--strategy` flags. The article sets only the runtime
  URL, so these optional commands fail on a fresh CLI profile.
- The ingest paragraph refers to runtime-local file flags, while its own command
  correctly relies on CLI NDJSON expansion. Update the paragraph to match.

The referenced sample configuration, OPT, NDJSON and query files still exist in
this checkout. The CLI command families remain implemented. This was a live-page
and source review, not execution of the article against Atlas: no database was
created, overwritten or queried to validate it. The production-scale/performance
claims on the page were not independently re-measured.
