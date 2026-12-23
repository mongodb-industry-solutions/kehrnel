# Patient-query POC handoff

This release is suitable for continuing a patient-query POC after the paired
Kehrnel and HealthcareDataLab changes are deployed and the selected sandbox is
smoke-tested. This is not an assertion of complete AQL conformance or production
readiness. Multi-patient Atlas Search acceptance is outside the agreed scope.

Five representative stored queries are covered in
`tests/fixtures/stored-query-acceptance.json`. Tests execute them against canonical
synthetic data for both dot and colon storage paths, checking expected values,
order, EHR isolation, template filters and LIMIT. They explicitly require the
`mongo_pipeline` engine and prohibit `$search` stages. Full compositions and
locatables are reconstructed from the same query snapshot, with column order,
null cells and legitimate duplicate rows preserved in the public RESULTSET.

Keep the current `p`/`pi`/`kp` format. Inline occurrence encoding remains a test
prototype. Analytics/search mirrors retain occurrence identity during ingestion
and both rebuild entry points; local tests cover hydration but do not certify
live Atlas candidate selection. DISTINCT/grouping/sorting of full RM objects
remain explicitly unsupported; scalar variants are covered.

## Deployment and smoke check

1. Merge and deploy the Kehrnel change before the HealthcareDataLab change, using
   the repositories' normal staging-to-main promotion. Confirm the deployed build
   identities; a PR merge to staging alone does not establish production readiness.
2. Select a ready sandbox and confirm the visible database matches the intended
   ingestion and query destination. Configuration storage is separate.
3. Run the five stored queries using the intended EHR and template parameters.
   Compare the known patient's values/order, and confirm an unknown EHR yields no
   records. Empty results for templates with no data are expected, not validation
   of their positive case.
4. Check JSON/copy exports contain the openEHR `meta`, `q`, `columns`, `rows`
   payload, with full RM objects expanded. Diagnostics remain in their own UI.
5. In Compass use the exact selected sandbox database and `compositions_rps`.
   Scalar aggregations are directly inspectable. Full-object projections carry
   internal references that Kehrnel reconstructs after aggregation.

No database cleanup or schema migration is performed by these changes.

## PR validation on current staging

- Patient/result/identity suite: 57 passed; the final patient-only engine checks
  and full-object cases also passed all 16 checks.
- Additional AQL, temporal, ingestion, setup and catalog tests: 226 passed.
- Foundation/canonical catalog workflow: 245 passed.
- All openEHR compiler contracts plus occurrence tests: 86 passed.
- All openEHR strategy and analytics unit checks: 392 passed.
- Final canonical-result and stored-query integration subset: 33 passed.

Some checks overlap. The broader cross-strategy run was stopped after detecting
merge-integration failures; the affected openEHR failures were corrected and the
complete openEHR subsets above rerun. Full cross-strategy CI remains a merge gate.


The canonical RESULTSET applies to AQL-backed requests. Generic runtime IR requests
retain their rows and column metadata; they do not invent an AQL query string or a
standard AQL response. Search candidates are hydrated into source compositions
before the shared base pipeline applies exact projections, DISTINCT, scalar sort
and pagination. Local hydration tests do not certify live Search candidate coverage.
