---
sidebar_position: 2
---

# Auth and Context

The CLI stores local defaults in `~/.kehrnel/config.json`: credentials, runtime URL,
environment/domain/strategy, optional data mode, source/sink references and resource
profiles. It attempts owner-only file permissions because the file can contain keys.

```bash
kehrnel auth login --runtime-url http://localhost:8080
kehrnel auth whoami
kehrnel context set --env tenant --domain openehr --strategy openehr.rps_dual
kehrnel context show
```

`auth login` prompts for the API key. `auth logout` clears the stored key;
`context clear` clears defaults. `kehrnel setup --runtime-url URL` is an interactive
alternative. Selecting CLI context does not activate a strategy or change another
user's session. `strategy use` changes local defaults, not shared runtime configuration.

Stored context is a convenience, not a store selection. Supply **`--env`, `--slot`
and `--data-store`** to `run`, `api request` and `mcp serve` when targeting data.
Legacy domain-only aliases may not support explicit multi-store selection; use the
universal scoped commands for those workflows.

```bash
kehrnel run compile_query --env tenant --slot openehr:clinical --data-store store-1 --payload query.json
```

A source/sink `resource` profile is not a runtime data store. Runtime stores belong
to activated slots and are managed through their data-store API. Keep MongoDB
credentials in server-side bindings and secret management rather than command
histories or committed files. See [configuration](/docs/getting-started/configuration).
