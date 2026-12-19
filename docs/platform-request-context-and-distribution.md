# Request context, private strategies and distribution

Status: proposal, 2026-12-19. Builds on the decisions in
`docs/strategy-factory-and-targets.md` (environment → activated strategies →
data stores). Section A is implemented in `api/core/request_context.py`; B and C
are not.

## Problems

1. **Shared selection.** The API already reads the environment from every
   request (`x-active-env`, `env_id`), but three things are still global:
   the `KEHRNEL_DEFAULT_ENV_ID` fallback, the CLI context file, and the
   per-process runtime cache. There is no request-level notion of tenant,
   activation slot or data store, so many sessions using different tenants,
   environments, strategies and data stores cannot share one Kehrnel safely.
2. **No tenant identity.** Access control maps an API key to environment
   IDs only. Every caller sees every strategy, so a customer-specific pack
   such as `openehr.rps_dual_ibm` (CatSalut) is visible to everyone.
3. **Monolithic distribution.** One package carries every standard, every
   strategy and the vendored FHIR libraries (87 MB on disk). A partner that
   needs only openEHR gets everything, a partner that wants to extend one
   strategy has to fork the repository, and integrators have no supported
   surface other than Python.

## A. Request context

### Principle

Kehrnel is stateless per request. Every call carries a `RequestContext`:

| Field | Source | Notes |
|---|---|---|
| `principal` | API key (later: registry-backed keys or JWT) | Resolves to `tenant`, `roles`, allowed `envs` |
| `env_id` | header `x-kehrnel-env` (alias `x-active-env`), query `env_id`, or path `/environments/{env}` | Required for every data or authoring operation |
| `slot` | header `x-kehrnel-strategy`, e.g. `fhir` or `fhir:r4` | Activation slot `<domain>[:<variant>]`; default: the only activation of the domain, else required |
| `dataStore` | header `x-kehrnel-data-store`, e.g. `store-1` | Default: the only data store of the activation, else `400 DATA_STORE_REQUIRED`; authoring operations ignore it and use the factory. The store's `purpose` (`test` or `production`) gates destructive and synthetic operations |

One FastAPI dependency, `require_context()`, resolves this once and every
router, including the standard protocol APIs, takes it as a parameter. It
is copied into `StrategyContext.meta` so strategies never read headers or
environment variables themselves.

### Why headers rather than path segments

The standard protocol APIs (openEHR REST, FHIR REST, DICOMweb) have paths
fixed by their specifications. A data store cannot be added to
`/api/domains/fhir/Patient/{id}` without breaking conformance. Headers work
for every router, and HDL already sends `x-active-env`, `x-kehrnel-env` and
`x-kehrnel-domain` on every call (`src/lib/kehrnel/KehrnelService.js`), so
adding `x-kehrnel-data-store` is one line there. The admin paths under
`/environments/{env}/...` keep the environment in the path and accept the
same headers for slot and data store.

### Changes

- Use the `_default_env_id()` fallback only in single-tenant deployments: no
  `KEHRNEL_API_KEY_ENV_SCOPES` policy, or `KEHRNEL_SINGLE_TENANT=true`. The
  openEHR REST compatibility path depends on a default environment for clients
  that cannot send headers, so it cannot be removed outright.
- Key the runtime cache by `(env_id, slot, data store)` instead of `env_id`.
  `StrategyRuntime._strategy_database` resolves factory or data store database
  from the activation record (`dataStores[]`).
- One auth default. `_auth_enabled()` in the SNOMED CT and DICOM routers
  defaults to `false`; `_is_env_access_allowed()` in the bridge defaults to
  `true`. Both move to `require_context()`, default `true`.
- The CLI context file (`kehrnel context set --env --strategy --data-store`)
  only chooses which headers to send. It is per user and stays as it is.

## B. Tenant identity and private strategies

### Principal

Extend the API-key scope map so a key carries a tenant and roles:

```json
{
  "key-abc": { "tenant": "catsalut", "envs": ["cat-prod", "cat-sbx"], "roles": ["operator"] },
  "key-hdl": { "tenant": "*", "envs": "*", "roles": ["admin"] }
}
```

The current list form (`"key": ["env-a"]`) stays valid and means "no
tenant, these environments". Later the map moves from an environment
variable to the registry so HDL can mint keys per environment. HDL maps an
environment's owner to the tenant when it mints the key; HDL itself has no
organization model today (`src/lib/environments/access.js`).

`EnvironmentRecord` gains a `tenant` field. A principal may only use
environments of its tenant (or any, for `tenant: "*"`).

### Strategy visibility

Every manifest gets a `distribution` block, default public:

```json
"distribution": {
  "visibility": "private",
  "owner": "catsalut",
  "sharedWith": ["partner-x"]
}
```

A pack source (see C) may set the block for all packs it contains, so a
private repository does not need to edit each manifest. Enforcement points:
strategy list and detail, per-strategy OpenAPI, activation, and op dispatch.
A caller that is not the owner or a `sharedWith` tenant receives `404`, not
`403`, so the pack's existence is not revealed.

### `openehr.rps_dual_ibm`

The IBM profile is the first private pack. Steps, in order:

1. Decouple the core. Seven places hard-code the id or import the class:
   `api/app.py` (router mount), `api/core/admin/routes.py`,
   `api/bridge/app/core/database.py`, `engine/core/deployment_configuration.py`,
   `engine/core/deployment_identity.py`,
   `engine/domains/openehr/analytics/source_environment.py`,
   `api/strategies/openehr/rps_dual/synthetic/context.py`. Replace them
   with a manifest field `"extends": "openehr.rps_dual"` and registry
   lookups, so the core knows the rps_dual family, not the IBM id.
2. Mark it `visibility: private, owner: catsalut`.
3. Move the pack (engine pack, API routes, tests, IBM tools, Docusaurus
   page) to a private repository, `kehrnel-packs-catsalut`, installed as
   its own distribution (see C). The CatSalut release pipeline installs it
   before the official package stops shipping it; otherwise the next
   release breaks their deployment.
4. Update HDL's `src/lib/agentic/dataLab/knowledge/release.json`, which
   lists manifest paths.

## C. Distribution

### Distributions

Split the single package into a uv workspace of distributions. Strategy
packs are discovered through the `kehrnel.strategies` entry-point group
instead of a filesystem glob, so installing a distribution is what makes
its strategies available:

| Distribution | Contents | Who installs it |
|---|---|---|
| `kehrnel-core` | `engine/core`, `strategy_sdk`, `persistence`, `contracts`, API core and admin, CLI core | Everyone |
| `kehrnel-openehr` | `engine/domains/openehr`, `api/domains/openehr`, `cli/openehr.py`, packs `rps_dual`, `analytics` | Tieto |
| `kehrnel-fhir` | FHIR domain, API, CLI, `resource_store` and its presets; depends on `fhir-gen` and `fhir-search-to-mql` as separate distributions without their test suites | |
| `kehrnel-dicom`, `kehrnel-snomedct`, `kehrnel-cdisc`, `kehrnel-contextobjects` | Same pattern | |
| `kehrnel` | Meta-package depending on all of the above | Current behaviour |
| `kehrnel-packs-catsalut` | `openehr.rps_dual_ibm` | CatSalut only, private index |

`KEHRNEL_STRATEGY_PATHS` stays for local development of a pack that is not
installed.

### Partner extensions without a fork

An extension is a pack whose manifest declares `extends: <base id>` and
whose strategy class subclasses the base. `rps_dual_ibm` already works this
way (one subclass, coerced config, no duplicated compiler). Formalize the
extension points so partners do not depend on private names:

- config schema merge (`schema.json` of the extension overlays the base);
- transform hooks (flattener, projection) and op overrides;
- additional ops and index or Search plan additions;
- the conformance suite runs against the extension as against any pack.

Private names such as `_bind_query_params` and `_build_canonical_generator_from_model`
that other packs import today become public SDK functions.

### Publishing

PR #131 (draft) already adds wheel and sdist builds, installed-wheel tests
and release uploads. Publish `kehrnel-core` and the domain distributions to
PyPI under the organization once the licence is confirmed
(`src/kehrnel/engine/strategies/LICENSE` exists). Private packs go to a
private index (GitHub Packages). Before publishing, move the vendored
libraries' tests and examples out of the package (`scripts/sync-fhir-libs.sh`
rsyncs upstream wholesale) and replace the `**/*.json` package-data glob
with explicit entries; today the wheel would be tens of MB for about 5 MB of
first-party code.

### Integrator surfaces

Keep three, each generated from what already exists, rather than
maintaining hand-written SDKs:

1. **Python package.** For embedding Kehrnel in a Python service. The pack
   author SDK (`strategy_sdk`) and a client SDK (`kehrnel.analytics.AnalyticsClient`
   in PR #131 is the first) are different audiences; keep them separate.
2. **Generated HTTP clients.** Per-domain OpenAPI already exists
   (`/openapi/domains/{d}.json`). Publish TypeScript and Java clients from
   it in CI. This is the surface for HDL and for most integrators.
3. **MCP server.** A thin server over the HTTP API. Every manifest op
   already has a JSON input schema, so MCP tools can be generated per
   strategy with no extra authoring. Each MCP session is bound to one
   request context (tenant, environment, slot, data store), which is why A has
   to exist first.

## Decisions requested

- **D5. Transport** for slot and data store: headers (`x-kehrnel-strategy`,
  `x-kehrnel-data-store`), as above.
- **D6. Tenant source:** API-key scope map now, registry-backed keys later.
- **D7. IBM destination:** private distribution `kehrnel-packs-catsalut`
  discovered by entry point, not a fork of the repository.
- **D8. Distribution split:** `kehrnel-core` plus one distribution per
  standard, `kehrnel` as the meta-package.
- **D9. Integrator surfaces:** Python package, generated OpenAPI clients,
  MCP server; no hand-written SDKs.
Already decided (2026-12-19, `strategy-factory-and-targets.md`):

- **Naming.** The per-strategy databases are *data stores* (`dataStores[]`,
  ids `store-1`, …), not sandboxes, because they sometimes hold production
  data. Each has a `purpose`: `test` stores can be dropped, recreated and
  receive synthetic data; `production` stores need a typed confirmation to
  drop and refuse synthetic generation.
- **D4.** Production is a separate environment with its own activated
  strategy, configuration and data stores. Promotion copies a configuration
  release between environments; data never moves.

## Delivery order

1. `require_context()` with env, slot, data store and the unified auth default;
   remove the default-environment fallback. Prerequisite for the data store
   runtime in `strategy-factory-and-targets.md` step 1.
2. Principal with tenant; `tenant` on environments; `distribution` block and
   its enforcement; conformance test that every pack declares it.
3. Decouple the IBM id from the core; `extends`; mark private.
4. Entry-point discovery; workspace split; vendored test exclusion; wheel
   publication (finish PR #131).
5. Move `rps_dual_ibm` to the private distribution; update CatSalut's
   pipeline and HDL's `release.json`.
6. Generated OpenAPI clients, then the MCP server.
