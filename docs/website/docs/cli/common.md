---
sidebar_position: 4
---

# Common CLI Layer

`common` runs local compatibility helpers: `transform`, `ingest`, `validate`,
`generate`, `map`, `map-skeleton`, `identify`, `bundles` and `validate-pack`.
Arguments after `--` are passed to the local helper. These helpers are not aliases
for selecting a runtime activation/store, and their inputs/configuration are local.

```bash
kehrnel common transform --strategy openehr.rps_dual --domain openehr -- --help
kehrnel common ingest --strategy openehr.rps_dual --domain openehr -- --help
kehrnel common map-skeleton -- --help
kehrnel common validate-pack -- --help
```

For strategy-aware ingestion of canonical compositions, use the HTTP runtime:

```bash
kehrnel run ingest --env tenant --slot openehr:clinical --data-store store-1 \
  --set file_path=src/kehrnel/engine/strategies/openehr/rps_dual/samples/reference/envelopes/all.ndjson
```

The CLI expands this local NDJSON into `documents` before sending it. It does not
ask the server to open that path. `common ingest`, by contrast, writes already
transformed NDJSON through its local driver and does not run the active strategy's
transform or store setup. Choose it only for that explicit local workflow.

See the [RPS Dual walkthrough](/docs/strategies/openehr/rps-dual/cli-workflows)
for template generation, validation and mapping examples.
