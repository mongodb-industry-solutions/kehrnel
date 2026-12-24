# openEHR `rps_dual` Manual

This runbook is specific to strategy `openehr/rps_dual` and follows the multi-strategy API layout.

## 0) Runtime + Docs

Start runtime:

```bash
uvicorn kehrnel.api.app:app --reload --host 0.0.0.0 --port 8000
```

Strategy docs:

- Swagger UI: `/docs/strategies/openehr/rps_dual`
- ReDoc: `/redoc/strategies/openehr/rps_dual`
- OpenAPI JSON: `/openapi/strategies/openehr/rps_dual.json`

Domain docs:

- Swagger UI: `/docs/domains/openehr`
- ReDoc: `/redoc/domains/openehr`

Core docs:

- Swagger UI: `/docs/core`
- ReDoc: `/redoc/core`

## 1) Generate 1 composition from template and save to disk (CLI)

```bash
kehrnel-generate \
  -t samples/templates/T-IGR-TUMOUR-SUMMARY.opt \
  -o samples/out/tumour/composition.json \
  --random
```

Notes:

- `kehrnel-generate` now creates missing output folders automatically.
- Validation warnings may appear; file is still written unless command fails.

Optional validation:

```bash
kehrnel-validate \
  -c samples/out/tumour/composition.json \
  -t samples/templates/T-IGR-TUMOUR-SUMMARY.opt
```

## 2) CLI path for local sample-pack ingestion (recommended)

Current CLI supports:

- ingest flattened NDJSON from file, or
- read canonical compositions from Mongo and flatten+write to target Mongo (`mongo-catchup`).

The strategy now ships with a neutral sample pack under:

- `src/kehrnel/engine/strategies/openehr/rps_dual/samples/reference/envelopes/all.ndjson`
- `src/kehrnel/engine/strategies/openehr/rps_dual/samples/reference/templates/sample_immunization_list_v0_5.opt`
- `src/kehrnel/engine/strategies/openehr/rps_dual/samples/reference/templates/sample_laboratory_v0_4.opt`
- `src/kehrnel/engine/strategies/openehr/rps_dual/samples/reference/queries/`

Run a local ingest against your own MongoDB target:

```bash
SAMPLES_ROOT="src/kehrnel/engine/strategies/openehr/rps_dual/samples/reference"

kehrnel run ingest \
  --env dev \
  --domain openehr \
  --strategy openehr.rps_dual \
  --set file_path="$SAMPLES_ROOT/envelopes/all.ndjson"
```

This route keeps the canonical envelope as input and lets the strategy create
the semi-flattened base document plus the optional slim search projection. Use
the local file access environment flags only when you want the runtime itself to
read a server-side path.
`common ingest` only for NDJSON that is already flattened.

Where to verify in MongoDB:

- Base docs: `hdl_user_test.compositions_rps`
- Search docs: `hdl_user_test.compositions_search`

Use `mongo-catchup` only when your canonical compositions already live in MongoDB and you want Kehrnel to flatten them into a target database.

## 3) API path with strategy-scoped endpoints

Base prefix:

- `/api/strategies/openehr/rps_dual`

Endpoints in this strategy:

- `POST /api/strategies/openehr/rps_dual/config`
- `POST /api/strategies/openehr/rps_dual/ingest/body`
- `POST /api/strategies/openehr/rps_dual/ingest/file`
- `POST /api/strategies/openehr/rps_dual/ingest/database`
- `POST /api/strategies/openehr/rps_dual/synthetic/generate`
- `GET /api/strategies/openehr/rps_dual/synthetic/stats`

Environment-scoped batch synthetic jobs (core API, strategy-agnostic orchestration):

- `POST /environments/{env_id}/synthetic/jobs`
- `GET /environments/{env_id}/synthetic/jobs`
- `GET /environments/{env_id}/synthetic/jobs/{job_id}`
- `POST /environments/{env_id}/synthetic/jobs/{job_id}/cancel`

For `openehr/rps_dual`, use `op=synthetic_generate_batch`.

Preferred payload (model catalog):

```json
{
  "patient_count": 1000,
  "generation_mode": "from_models",
  "store_canonical": true,
  "canonical_collection": "compositions_canonical_synthetic",
  "model_source": {
    "database_name": "hdl-team",
    "catalog_collection": "user-data-models",
    "links_collection": "semantic_links"
  },
  "models": [
    {
      "model_id": "opt.tumour_summary.v1",
      "min_per_patient": 1,
      "max_per_patient": 2,
      "sample_pool_size": 25
    }
  ],
  "links": [
    {
      "from": "opt.tumour_summary.v1",
      "to": "opt.followup.v1",
      "probability": 0.7,
      "min_to_per_patient": 1
    }
  ]
}
```

Compatibility payload still supported:

```json
{
  "patient_count": 1000,
  "source_collection": "samples",
  "templates": [
    { "template_id": "T-IGR-TUMOUR-SUMMARY", "min_per_patient": 1, "max_per_patient": 2 }
  ]
}
```

Source-instance payload (no model catalog; derive templates from existing data):

```json
{
  "patient_count": 1000,
  "generation_mode": "from_source",
  "source_collection": "samples",
  "source_database": "hdl-team-openehr",
  "source_sample_size": 200,
  "source_min_per_patient": 1,
  "source_max_per_patient": 2,
  "source_filter": { "domain": "openehr" }
}
```

Optional:
- `source_templates`: explicit template IDs to use instead of auto-discovery.

Optional flags:

- `dry_run=true`: run generation logic but skip inserts.
- `plan_only=true`: validate and return estimated plan without generating docs.
- `generation_mode=from_models`: generate canonical documents directly from model definitions (no `samples` collection required).
- `store_canonical=true`: also persist canonical generated compositions.
- `canonical_collection`: target collection for canonical docs when `store_canonical=true` (default: `compositions_canonical_synthetic`).
- `plan_only` also returns `estimated_canonical_bytes`, `estimated_base_bytes`, `estimated_search_bytes`, and `estimated_total_bytes` for capacity planning.
- generation result/progress includes `inserted_canonical` in addition to transformed document counters.

Security best practice:

- Use API key auth (`X-API-Key`) with `KEHRNEL_AUTH_ENABLED=true` and `KEHRNEL_API_KEYS=...`.
- Keep Mongo connection string server-side; do not send raw URIs from browser clients.
- If UI session auth is required, place auth in your gateway/backend and call these endpoints from that trusted backend.
- For HDL multi-environment (DEV/PROD): use `bindings_ref` in activation and configure `KEHRNEL_BINDINGS_RESOLVER=module:function` so Kehrnel resolves encrypted secrets server-side.

Production hardening (required):

- `KEHRNEL_AUTH_ENABLED=true`
- `KEHRNEL_API_KEYS` must be configured and non-empty
- `KEHRNEL_ALLOW_LOCAL_FILE_INPUTS=false`
- `KEHRNEL_ALLOW_ABSOLUTE_CONFIG_PATHS=false`

### HDL resolver setup (Kehrnel side)

Use built-in resolver:

```bash
export CORE_MONGODB_URL="mongodb+srv://..."
export CORE_DATABASE_NAME="hdl_core"
export ENV_SECRETS_KEY="base64_32_byte_key"
# KEHRNEL_BINDINGS_RESOLVER is auto-detected when the three vars above are set.
# To set it explicitly (optional):
# export KEHRNEL_BINDINGS_RESOLVER="kehrnel.engine.core.integrations.hdl.bindings_resolver:resolve_hdl_bindings"
```

Supported `bindings_ref` formats:

- `hdl:env:<env_id>`
- `hdl:env:<env_id>:mongo`

Notes:

- Resolver reads `environment_secrets` by `envId` and decrypts `sealedUri` (AES-256-GCM).
- The binding supplies MongoDB connectivity only. Set the required strategy-owned database in activation `config.database`; it must not reuse the HDL environment core/shared database.
- A legacy `hdl:env:<env_id>:mongo:<database_name>` reference is accepted only when its database exactly matches `config.database`.

## Simplified composition formats

STRUCTURED and FLAT input is normalized against the registered OPT before RPS projection.
See [the API and runtime compatibility guide](../../../../../../docs/openehr-simplified-formats.md) for negotiation, metadata, revision checks and rollout.

### New named stores and reusable domain examples

For a replacement configured instance, use the explicit
`kehrnel.engine.domains.openehr.testing` bundle's `config/new-store.json`:
compact-prefix AT identifiers with the leading-zero convention, a separate named
data database, and its own dictionary. Keep the previous configured instance
available until reconstruction, query and Search rebuild acceptance succeeds.
The wheel bundle contains canonical compositions, distinct OPT contents and the
supported patient/multi-patient AQL matrix; export it with
`python -m kehrnel.engine.domains.openehr.testing --export ./openehr-examples`.
