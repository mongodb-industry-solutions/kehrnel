# openEHR analytics workflow review — 20 November 2026

## Outcome

The reviewed code supports the configuration-to-publication workflow on synthetic data. The integration handoff is ready for a supervised implementation rehearsal. This is not a deployed customer acceptance or a billion-composition performance validation.

The most important finding is deployment alignment: the complete HDL workflow is present on `codex/hdl-analytics-integration` at `99d66613`, but the primary HDL checkout examined at `59d66bff` lacks the draft/release services and analytics configuration export route. Strategy Studio presentation fixes alone do not install this workflow. Kehrnel was reviewed from `e0b56f81` plus the local analytics implementation, with a source-file digest inventory in the delivery package.

## Findings and disposition

| Priority | Finding | Disposition |
|---|---|---|
| Before customer rehearsal | Primary HDL checkout does not contain the completed authoring/release/export flow. | Deploy the reviewed integration build with its matching Kehrnel package. No checkout switch, production deployment or merge was performed by this review. |
| Before customer activation | The environment connection was denied access to `openehr_analytics` in the preceding activation check. | Provide scoped destination privileges (`readWrite` and `dbAdmin` for setup), or an authorized environment connection. No credentials, grants or operational data were changed. |
| Fixed | Worker environment could disagree with the reviewed destination database or collection prefix. | `connections.connect()` now rejects a mismatch before opening MongoDB clients. Three targeted tests cover rejection and the matching configuration. |
| Clarified | The integration example assumed a particular execution platform. | The handoff now supplies `python_worker.py`, which accepts dictionary job specifications and reuses connections and the converter in a Python worker. Execution-platform selection remains with the integrator. |
| Fixed | Parallel integration notes still described release services as unimplemented. | Updated the handbook and companion guides to describe the implemented branch, deployment prerequisites, current API limits and external responsibilities. |
| Before widening template coverage | Manifest, bundle, history and delta export load the full retained release snapshot. | Documented limits: delta request 25 MiB, example download 64 MiB; paginated history responses do not bound the backing read. Measure configuration size/time; incremental per-template artifacts remain a separate improvement. |
| Before production | Capture, partition scheduling, secret distribution, retries, quarantine, reconciliation and worker installation acknowledgements belong to the integration service. | Added an explicit ownership table and ten-step first rehearsal. HDL has no external worker-acknowledgement API. |
| Before serving analytics | Native indexes are prepared by the library; Search/vector readiness and the serving application's connection are separate. | No automatic Atlas Search/vector provisioning or gallery reconnection is claimed. Validate those against the actual serving workload. |

## Workflow checked

1. Environment/strategy dispatch and exact OPT selection.
2. Fact-block and field authoring, conversions, retention and review decisions.
3. One-composition preview, structural coverage, held-content handling and revision-bound review.
4. Optimistic draft save, reopen, immutable approval and stale/concurrent request handling.
5. Developer-key environment scoping and approved-only configuration manifest/bundle/history/delta contracts.
6. Download validation, retained rule compilation and separation of credentials from portable configuration.
7. Canonical/private-source adapter boundary, dictionary pinning and reusable per-worker conversion.
8. Transactional facts/activity/source-reference publication, projection receipts and composition counters.
9. Bounded initial/historical processing, finite event batches, replay, updates and deletion semantics.
10. Patient snapshots, rule changes, retention, operational ownership and acceptance evidence.

## Verification

| Check | Result | Scope |
|---|---|---|
| Python analytics unit and Mongo integration suite | 120 passed | Includes the new destination-consistency tests; isolated MongoDB 8.0.17 replica set. |
| HDL authoring/release/key unit suites | 48 passed | Draft/release, configuration export, editor models, dispatch and key access. |
| HDL API/docs/activation suites | 25 passed | Integration API smoke/key/docs and activation status. |
| HDL live-release and Mongo concurrency tests | 2 passed | Real Kehrnel HTTP operations and real local MongoDB; HDL handlers invoked with test context. |
| HDL browser suites | 15 passed | Editor, business variables and strategy dispatch; recorded/mocked service responses. |
| Installed wheel offline walkthrough | Passed | Clinical pairing, replay, prospective/historical rule selection, TTL field, unit conversion and formula refusal. |
| Installed wheel with approved HDL output and MongoDB | Passed | Two approved epochs, six facts per version, retry unchanged, replacement succeeds, activity count remains one, patient snapshot linked; 11 collections and 22 native indexes including `_id`. |
| Offline HTML | Passed | 20 chapters, search, embedded example ZIP, 390 px layout and no page errors; desktop/mobile screenshots reviewed. |

The wheel was installed in a separate CPython 3.12.13 environment with pinned dependencies, without importing from the source checkout. The local release fixture was generated from synthetic OPT-based compositions. Test failures while assembling the verification harness were corrected before recording the final results; no customer data was used in this rehearsal.

These checks do not establish hosted tenant authentication, real-source clinical correctness, Atlas Search readiness, the chosen production execution platform, target authorization, sharding choices, production throughput or cost. The real HTTP connection in the release tests was to Kehrnel; they did not exercise a deployed customer's developer key end to end.

## Delivery and next acceptance

Use `docs/handbooks/openehr-analytics-integration.html` as the authoritative offline handoff. Its chapters 19 and 20 define the first integration rehearsal and ownership boundaries. The dated delivery package contains the reviewed Python wheel, pinned dependencies, synthetic examples, configuration downloader, Python worker example, source digests and verification results.

The next acceptance is one bounded real template: activate the authorized target, approve exact rules from a reviewed sample, download them using that environment's developer key, prepare collections, publish/replay/update the composition, and apply a second approved rule revision. Reconcile facts, activity, counters and lineage with the source. Then expand template coverage and test volume. Further demonstration UI is not a prerequisite for this acceptance.
