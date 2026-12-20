# openEHR analytics: approved configuration API

Reviewed 20 November 2026 against the HDL integration implementation. Deploy the matching build before relying on a hosted URL. The primary HDL checkout examined in this review does not contain these routes.

Use `Authorization: Bearer <environment integration key>`. This key reads configuration; it is neither a MongoDB credential nor a Kehrnel administrative key. Verify the environment using `/api/integrations/v1/me`.

Base path: `/api/integrations/v1/strategies/openehr.analytics/configuration`.

| Request | Contract |
|---|---|
| `GET ?view=manifest` | Approved summaries, sequence, bundle digest; ETag supported |
| `GET ?view=bundle` | All approved compiled rules, including older and scheduled epochs |
| `GET ?view=history&unitId=template:<exact-id>` | Immutable releases; limit 1–200; follow nextSequence using afterSequence |
| `GET ?view=history&unitId=template:<exact-id>&atRevision=<release-or-rule-revision>` | One retained approved release |
| `POST /delta` with `{ "previous": <last applied full bundle> }` | New approvals and complete current bundle; no write or processing |

URL-encode identifiers. Drafts never appear. `latestReleases` is latest approval, not necessarily the effective rule. Preserve `bundle.rules` and use the converter's stable accepted-time selection. Analytics does not accept `includeDictionaries`. Legacy `/templates/{id}/analytics`, `analytics-config` and RPS exports are not substitutes for the approved clinical-rule bundle.

The supplied `approved_configuration.py` validates scope and immutable rules and writes a candidate configuration. It does not install, acknowledge, activate, start capture or run a backfill. Preserve downloaded and applied baselines separately. There is no supplied worker-acknowledgement endpoint; use the integration platform's receipts.

Current export reads a full retained snapshot. Delta requests have a 25 MiB body limit; the example client bounds downloads to 64 MiB. Paged history responses do not yet bound the backing snapshot read. Per-template incremental artifact delivery is a scaling improvement, not a present capability.

The complete authentication, retry, review, release and lifecycle contract is in [handbook chapters 14–20](handbooks/openehr-analytics-integration.html#chapter-14).
