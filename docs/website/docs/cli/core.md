---
sidebar_position: 3
---

# Core CLI Layer

`core health` checks the process; `core api` starts the direct API. `core env`
contains `list`, `show`, `create`, `update`, `delete`, `endpoints`, `activate`, `op`,
`compile-query` and `query`. There is no `core env run` command: use `kehrnel run`.

```bash
kehrnel core env create --env tenant --name Development
kehrnel core env activate --env tenant --domain openehr --variant clinical \
  --strategy openehr.rps_dual --config clinical-config.json --bindings-ref YOUR_BINDINGS_REFERENCE
kehrnel op capabilities --env tenant
```

Activation registers `openehr:clinical`, creates its initial store and runs setup.
Inspect the response for storage/bootstrap/verification failures before using it.
Use an administrator key where required. Replacement with `--force` is an explicit
shared configuration change, not a normal query prerequisite.

```bash
kehrnel api request GET /environments/tenant/activations/openehr:clinical/data-stores --env tenant --slot openehr:clinical
kehrnel run compile_query --env tenant --slot openehr:clinical --data-store store-1 --payload query.json
kehrnel run query --env tenant --slot openehr:clinical --data-store store-1 --payload query.json
```

The legacy `core env query` / `compile-query` helpers accept AQL files or text;
prefer `run` when slots/stores must be explicit. Additional stores and releases use
`api request` with the [store lifecycle](/docs/runtime/context-and-stores). Data
operations never silently change another user's selected database.
