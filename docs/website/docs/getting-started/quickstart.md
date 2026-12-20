---
sidebar_position: 2
---

# Quick start: select a strategy and an execution scope

Start Kehrnel with configured API keys and server-side database bindings. Use
[installation](/docs/getting-started/installation) for dependencies. The CLI
connects to the same HTTP runtime; it does not start an independent database.

```bash
export KEHRNEL_API_KEY='your-issued-key'
export RUNTIME_URL='http://localhost:8080'
kehrnel core health --runtime-url "$RUNTIME_URL"
kehrnel strategy list --runtime-url "$RUNTIME_URL"
```

Choose one of [the four documented strategies](/docs/strategies/overview). Read
its configuration and pack contract before activation. A normal environment can
hold operational openEHR and analytics simultaneously in different named slots.

```bash
kehrnel core env activate --env tenant --domain openehr --variant clinical \
  --strategy openehr.rps_dual --bindings-ref YOUR_BINDINGS_REFERENCE \
  --config clinical-config.json --runtime-url "$RUNTIME_URL"

kehrnel core env activate --env tenant --domain openehr --variant analytics \
  --strategy openehr.analytics --bindings-ref YOUR_BINDINGS_REFERENCE \
  --config analytics-config.json --runtime-url "$RUNTIME_URL"
```

Use real reviewed JSON configurations, with separate destination databases. Do
not paste credentials into those files. Plaintext bindings are only accepted in
explicit auth-disabled development mode, not authenticated deployments.

Activation runs the initial store's setup. Inspect the returned stages and
readiness before running data operations. Additional stores require registration
followed by storage, dictionary and verification steps, as described in
[the store lifecycle](/docs/runtime/context-and-stores).

```bash
kehrnel api request GET /environments/tenant/activations/openehr:analytics/data-stores \
  --env tenant --slot openehr:analytics --runtime-url "$RUNTIME_URL"
kehrnel run analytics_business_catalog --env tenant --slot openehr:analytics \
  --data-store store-1 --runtime-url "$RUNTIME_URL"
```

- [RPS Dual walkthrough](/docs/strategies/openehr/rps-dual/cli-workflows)
- [Analytics configuration and serving](/docs/strategies/openehr/analytics)
- [FHIR workflows](/docs/strategies/fhir/resource-store/cli-workflows)
- [SNOMED CT workflows](/docs/strategies/snomedct/mongodb/workflows)
- [Connect an MCP client](/docs/mcp/overview)
