---
sidebar_position: 3
---

# Configuration

\{kehrnel\} uses environment variables for configuration. This guide covers all available options.

## Environment Variables

### MongoDB Connection

| Variable | Description | Default |
|----------|-------------|---------|
| `CORE_MONGODB_URL` | MongoDB connection string | `mongodb://localhost:27017` |
| `CORE_DATABASE_NAME` | Database name | `kehrnel_db` |
| `KEHRNEL_MONGO_TLS_ALLOW_INVALID_CERTS` | Allow invalid TLS certificates | `false` |
| `KEHRNEL_MONGO_TLS_CA_FILE` | Path to CA certificate file | - |

### API Server

| Variable | Description | Default |
|----------|-------------|---------|
| `KEHRNEL_API_HOST` | API server host | `0.0.0.0` |
| `KEHRNEL_API_PORT` | API server port | `8000` |
| `KEHRNEL_API_RELOAD` | Enable auto-reload for development | `false` |
| `KEHRNEL_DEBUG` | Enable debug mode | `false` |

### Security

| Variable | Description | Default |
|----------|-------------|---------|
| `KEHRNEL_AUTH_ENABLED` | Enable API key authentication | `true` |
| `KEHRNEL_API_KEYS` | Comma-separated list of valid API keys | - |
| `KEHRNEL_ADMIN_API_KEYS` | Comma-separated list of admin API keys | - |
| `KEHRNEL_API_KEY_ENV_SCOPES` | JSON mapping of API keys to environment scopes | - |
| `KEHRNEL_CORS_ORIGINS` | Comma-separated list of allowed CORS origins (`*` allows any origin; use it only in development) | none (same-origin only) |
| `ENV_SECRETS_KEY` | Encryption key for environment secrets | - |

### Rate Limiting

| Variable | Description | Default |
|----------|-------------|---------|
| `KEHRNEL_RATE_LIMIT` | Requests per minute per client | `60` |
| `KEHRNEL_RATE_LIMIT_MAX_CLIENTS` | Maximum tracked clients | `5000` |

### Query Limits

| Variable | Description | Default |
|----------|-------------|---------|
| `KEHRNEL_MAX_QUERY_RESULTS` | Maximum rows returned per query | `1000` |
| `KEHRNEL_MAX_QUERY_TIME_MS` | Query timeout in milliseconds | `15000` |
| `KEHRNEL_MAX_STORED_QUERY_LIST` | Maximum stored queries | `500` |

### File Handling

| Variable | Description | Default |
|----------|-------------|---------|
| `KEHRNEL_ALLOW_LOCAL_FILE_INPUTS` | Allow local file paths in API | `false` |
| `KEHRNEL_ALLOW_ABSOLUTE_CONFIG_PATHS` | Allow absolute paths in config | `false` |
| `KEHRNEL_MAX_UPLOAD_BYTES` | Maximum upload size | `10485760` (10MB) |
| `KEHRNEL_MAX_OPT_BYTES` | Maximum OPT template size | `5242880` (5MB) |

### Strategy Runtime

| Variable | Description | Default |
|----------|-------------|---------|
| `KEHRNEL_REGISTRY_PATH` | Path to activation registry file; mount its containing directory for container deployments | `.kehrnel_registry.json` |
| `KEHRNEL_STRATEGY_PATHS` | Additional strategy pack locations (`:` or `,` separated) | - |
| `KEHRNEL_ENABLE_STRATEGY_LOAD` | Enable dynamic strategy loading | `true` |

## Configuration File

Create a `.env.local` file in your project root:

```bash
# .env.local

# MongoDB
CORE_MONGODB_URL=mongodb+srv://<username>:<password>@cluster.mongodb.net
CORE_DATABASE_NAME=my_cdr

# API
KEHRNEL_API_HOST=0.0.0.0
KEHRNEL_API_PORT=8000

# Security
KEHRNEL_AUTH_ENABLED=true
KEHRNEL_API_KEYS=<comma-separated-api-keys>
KEHRNEL_CORS_ORIGINS=http://localhost:3000,https://app.example.org

# Limits
KEHRNEL_MAX_QUERY_RESULTS=5000
KEHRNEL_MAX_QUERY_TIME_MS=30000
KEHRNEL_RATE_LIMIT=120
```

## Strategy Configuration

Each strategy has its own configuration schema. For the openEHR RPS Dual strategy:

### Schema (`schema.json`)

```json
{
  "$schema": "http://json-schema.org/draft-07/schema#",
  "type": "object",
  "properties": {
    "collections": {
      "type": "object",
      "properties": {
        "compositions": {
          "type": "object",
          "properties": {
            "name": { "type": "string", "default": "compositions_rps" },
            "encodingProfile": {
              "type": "string",
              "enum": ["profile.codedpath", "profile.search_shortcuts"],
              "default": "profile.codedpath"
            }
          }
        },
        "search": {
          "type": "object",
          "properties": {
            "name": { "type": "string", "default": "compositions_search" },
            "encodingProfile": {
              "type": "string",
              "enum": ["profile.codedpath", "profile.search_shortcuts"],
              "default": "profile.search_shortcuts"
            },
            "enabled": { "type": "boolean", "default": true },
            "atlasIndex": {
              "type": "object",
              "properties": {
                "name": { "type": "string", "default": "search_nodes_index" }
              }
            }
          }
        }
      }
    },
    "paths": {
      "type": "object",
      "properties": {
        "separator": { "type": "string", "enum": ["."], "default": "." }
      }
    }
  }
}
```

The full strategy contract lives in the strategy pack itself. Use the dedicated
[RPS Dual configuration guide](/docs/strategies/openehr/rps-dual/configuration)
for the complete, current reference.

### Defaults (`defaults.json`)

```json
{
  "collections": {
    "compositions": {
      "name": "compositions_rps",
      "encodingProfile": "profile.codedpath"
    },
    "search": {
      "name": "compositions_search",
      "encodingProfile": "profile.search_shortcuts",
      "enabled": true,
      "atlasIndex": {
        "name": "search_nodes_index",
        "definition": "file://bundles/searchIndex/searchIndex.json"
      }
    },
    "codes": { "name": "_codes", "seed": "file://bundles/dictionaries/_codes.json" },
    "shortcuts": { "name": "_shortcuts", "seed": "file://bundles/shortcuts/shortcuts.json" }
  },
  "fields": {
    "document": {
      "ehr_id": "ehr_id",
      "comp_id": "comp_id",
      "tid": "tid",
      "v": "v",
      "time_committed": "time_c",
      "sort_time": "sort_time",
      "cn": "cn",
      "sn": "sn"
    }
  },
  "transform": {
    "apply_shortcuts": true,
    "coding": {
      "arcodes": { "strategy": "sequential" },
      "atcodes": { "strategy": "negative_int" }
    }
  }
}
```

## API Key Scopes

You can restrict API keys to specific environments:

```bash
KEHRNEL_API_KEY_ENV_SCOPES='{"key1": ["dev", "staging"], "key2": ["production"]}'
```

## Durable registry storage

The file registry contains environment, activation and data-store registrations.
Storing it only in a container's writable layer loses those settings when the
container is replaced, even when the clinical databases remain intact.

`docker-compose.registry.yml` mounts a dedicated host directory and sets the
registry path to `/var/lib/kehrnel-state/registry.json`. Set
`KEHRNEL_STATE_HOST_PATH` to choose the host directory; restrict it to the service
operator. Mount the directory, rather than an individual file, so atomic registry
file replacements remain durable.

The EC2 release workflow includes this overlay and runs
`scripts/check_registry_persistence.py` before replacing the backend. The check
refuses temporary storage and an unreviewed change of registry volume, relative
file location, MongoDB URI or database. It only inspects configuration; it does
not migrate or delete state.

For the first migration, preserve the complete current registry and verify its
activation and store registrations using the current image before introducing
code changes. A new empty registry is not a migration. Immutable strategy package
identities must remain valid; do not overwrite their digests to force an upgrade.

## Next Steps

- [CLI Reference](/docs/cli/overview) - Command-line tools
- [Strategy Configuration](/docs/strategies/openehr/rps-dual/configuration) - Deep dive into strategy settings
