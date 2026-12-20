---
sidebar_position: 5
---

# Domain CLI Layer

`domain list` reports built-in domain names; `domain openehr` wraps local openEHR
helpers. It is not a complete inventory of runtime activations. Discover those
with `core env endpoints` or `op capabilities`.

FHIR HTTP convenience commands are under `kehrnel fhir`; terminology commands are
under `kehrnel terminology`. There is no `domain snomedct` group. Inspect installed
commands rather than inferring an alias from a REST path:

```bash
kehrnel fhir --help
kehrnel terminology --help
kehrnel op schema snomed_lookup --strategy snomedct.mongodb
kehrnel op schema analytics_timeline --strategy openehr.analytics
```

All four strategies support the universal `run OP --env ENV --slot SLOT
--data-store STORE --payload request.json` interface. Use `api request` with the
same scope for domain endpoints, including raw template/import bodies. This keeps
multi-user requests independent even if a convenience command lacks a store flag.
