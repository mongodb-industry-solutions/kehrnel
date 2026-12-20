# openEHR analytics: implementation and deployment status

Reviewed 20 November 2026. The authoritative handoff is the [offline HTML handbook](handbooks/openehr-analytics-integration.html), especially chapters 16, 19 and 20.

The editor, one-composition preview/review, draft persistence, immutable approval and approved configuration export are implemented in Healthcare Data Lab on `codex/hdl-analytics-integration`, reviewed commit `99d66613`. The primary checkout examined in this review is older and lacks those routes. Strategy Studio presentation fixes applied to that primary checkout do not install the whole workflow.

## Deploy together

- A reviewed HDL integration build containing the Analytics editor, draft/release handlers, Business variables and developer-key configuration API.
- A matching Kehrnel package, with exact wheel and manifest digests retained.
- A dedicated analytics environment whose MongoDB connection can initialize the analytics target and persist configuration in its tenant database.
- Exact OPTs and explicitly approved per-template rules. Existing RPS field selections and generated proposals are not approvals.

The operator must confirm availability through the deployed UI/OpenAPI and an actual environment-scoped API-key rehearsal. No hosted customer deployment is claimed by the local tests.

## Responsibilities that remain outside HDL

Durable source capture, job orchestration, worker freshness/installation receipts, quarantine/replay, patient-feed design, historical reprocessing execution, cutover and reconciliation. These are integrator responsibilities, not missing buttons to add to the experimental workspace. Search/vector serving and a gallery connection to the new collections are also separate work.

Rule approval does not activate a strategy or switch worker configurations. Historical jobs are explicit. Source/target/decoder settings are separate from the approved rule bundle. See the [maintenance runbook](openehr-analytics-maintenance.md) and [current analytics API contract](openehr-analytics-integration-api.md).

This document supersedes the earlier proposed HDL delivery plan; the verified repository checkpoint preserves that history.
