---
sidebar_position: 1
---

# Environments, slots, stores and releases

An environment is the tenant execution boundary. A slot identifies one active
strategy: `openehr:clinical`, `openehr:analytics`, `fhir:r4`, or a legacy domain-only
slot such as `openehr`. One environment can have more than one slot per domain.
A data store belongs to exactly one slot and selects a physical database.

| Context | HTTP | CLI | MCP |
| --- | --- | --- | --- |
| Environment | `x-kehrnel-env` | `--env` | connection header / stdio `--env` |
| Activation slot | `x-kehrnel-strategy` | `--slot` | `slot` argument |
| Data store | `x-kehrnel-data-store` | `--data-store` | `dataStore` argument |

Never infer the first store when several exist. Scope errors and missing/stale
setup fail closed. Selecting a store does not mutate activation configuration.

## Activation and setup

`POST /environments/{env}/activate` takes `strategy_id`, `domain`, optional
`variant`, version/configuration and a server-managed `bindings_ref`. The initial
store is created with activation. Inspect its returned setup result: registration
alone does not mean database setup succeeded. An existing activation conflict
requires an explicit administrative replacement; ordinary reads do not reactivate it.

`POST /environments/{env}/activations/{slot}/data-stores` registers another store.
Omitting a database derives a separate name, for example `ehr_store_2`. Registration
alone does not create a ready database. Run:

1. `POST .../data-stores/{store}/setup` with `{"step":"storage"}`: compile/apply the strategy's collection and index plan.
2. The same route with `{"step":"dictionaries"}`: perform declared bootstrap operations.
3. The same route with `{"step":"verify"}`: inspect required collections, B-tree semantics and Search/vector readiness.

`GET .../data-stores` returns `ready` and `setup`. A receipt is invalidated when its
configuration, manifest or release changes. A failed step records its error and
stops subsequent steps. Retry it after correcting the cause. A Search index that
is still building is not ready; retry verification without dropping the index.
Equivalent indexes under older names can satisfy the required key/options contract.

## Releases and destructive actions

`POST .../activations/{slot}/releases` compiles an immutable configuration release;
unchanged configuration reuses its digest. `POST .../data-stores/{store}/pin`
selects a release for that store. Unpinned stores follow activation configuration.
Factory artifacts use `factory_database`, normally `<database>_factory`.

Test stores accept synthetic data. Production stores reject synthetic generation;
empty/drop/purpose changes and pinning require the store ID confirmation where
specified by the endpoint. A failed MongoDB drop preserves the registration.
No read, CLI context switch or MCP connection silently empties a database.

## Reconciliation and concurrency

HDL's saved strategy links are its desired registrations. A missing-only
reconciliation endpoint can recreate an absent runtime activation; it does not
replace another activation's stores, configuration or release pins. Unsupported
saved strategies stay visible as issues instead of being silently migrated.

HDL development may offer a confirmed local runtime choice per signed-in browser
tab. Production does not auto-discover localhost. Shared configuration changes
remain administrative actions; per-request scope remains independent for
concurrent users and tabs.
