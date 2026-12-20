---
sidebar_position: 1
---

# Docker deployment

Build the repository's maintained image rather than relying on an undocumented
registry image or an example Dockerfile. `Dockerfile.backend` includes the API,
vendored FHIR dependencies and the built documentation site.

```bash
docker build -f Dockerfile.backend -t kehrnel:local .
docker run --name kehrnel --env-file .env.local -p 8080:8080 kehrnel:local
```

Prepare the environment file from [runtime configuration](/docs/getting-started/configuration):
authentication, API/admin keys, explicit environment scopes, registry persistence
and server-side bindings. Container defaults are direct API defaults, not the local
launcher's auth-disabled defaults. `/health` tests process availability; setup
verification tests each data store.

The supplied `docker-compose.yml` has `api`, `fhir` and `all` profiles. It loads
`.env` and maps host port **8000** to container **8080**:

```bash
docker compose --profile all up --build kehrnel-all
```

Run one selected profile on that port. `docker/Dockerfile.kehrnel-api` and
`docker/Dockerfile.kehrnel-fhir` provide narrower images. Use the all-in-one image
when all four strategies and `/guide` must be available.

Secrets belong in your deployment's secret manager or protected environment file.
The runtime does not automatically implement `CORE_MONGODB_URL_FILE` or
`KEHRNEL_API_KEYS_FILE`; a deployment wrapper must explicitly read mounted secrets
and supply the supported variables. Do not bake credentials into an image.

Use persistent MongoDB registry storage for a shared deployment; a file registry
inside an ephemeral container is not durable state. The registry, factory artifacts
and strategy data stores are different databases/concerns. See
[production deployment](./production) and [Atlas setup](./atlas).
