# Clinical meaning: Kehrnel evaluation handoff

Kehrnel owns the native FHIR storage/search binding, source profile and portable synthetic cohort. HDL owns the example question, presentation and saved architecture journey. The existing server endpoint already executes the terminology-backed FHIR search in Core; it does not need another query engine.

## Exact scope

`GET /v1/architecture-resolution-inputs` publishes `fhir-r5-condition-resource-store`, whose semantic authority is `fhir-r5-condition`. It binds canonical R5 Condition resources to the existing resource-store preparation, FHIR Search compiler and executor, with the actual identity, system-qualified code, onset-date and subject indexes. The prior R4 Observation binding remains available. A published R5 binding used for another release or with altered paths fails closed.

`GET /v1/source-profiles` publishes `exchange.fhir-r5-json`, including declared Condition and Patient source fields. These are a bounded standard profile; customer-specific fields still require source inspection. R4 exchange stays distinct.

Read-only R5 Condition architectures also retain explicit projection and index preparation stages, plus maintenance/recovery plans. These point to existing `fhir_denormalize`, `fhir_ensure_indexes`, `fhir_index_manifest` and `fhir_stats` operations. Runtime readiness still needs a real receipt; resolving the design does not prepare a cluster.

## HDL integration for Claude

For the live **Clinical Meaning Search FHIR R5 Condition** example, pin the published binding and its `semanticAuthorityRef` from resolution inputs. The Builder currently invents a `builder-fhir-r5-capabilities` authority with `status: to-review`; that deliberately cannot match Core's reviewed authority. Keep any interface capability reference separate. Do not choose the Condition binding for every FHIR application simply because the strategy matches.

Use the R5 source profile on this example. Preserve release selection for R4 applications. Preparation/maintenance presentation and the Life sciences workspace redirect remain in Claude's journey worktree.

## Bring data and prove the answer

After activating `fhir.resource_store` with R5 on a **dedicated evaluation database**, preview `synthetic_generate_batch` with:

```json
{"cohort":{"blueprint_id":"heart-failure-evaluation"},"dry_run":true,"include_sample":true,"sample_limit":100}
```

Use the same cohort with `store_canonical: true` to persist through normal validation, projection, indexes and versioning. Nothing is loaded automatically during activation. Default generation creates ten patients and twenty Conditions: nine qualifying Conditions in seven distinct patients. Older diagnoses, unrelated codes and a same-number code in another system provide negative controls. Larger or modified cohorts have different expected results.

The packaged `specification/heart_failure_evaluation.json` contains the generation request, bounded query, pinned terminology selector and expected counts. Send its query to `POST /api/domains/fhir/semantic/terminology-query-executions` with the selected evaluation environment. Its local terminology provider must supply the exact pinned SNOMED release; the package does not bundle or fake a full terminology hierarchy. Existing projection-readiness and execution receipts remain the evidence for a live cluster.

This FHIR example uses native semantics and needs no ContextObject. Context Studio's semantic-map roundtrip remains part of the consolidated Healthcare Data Lab plan for applications that need inspection, derived semantics or composition.
