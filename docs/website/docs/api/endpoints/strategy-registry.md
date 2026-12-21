# Strategy Registry Endpoints

- `GET /strategies`
- `GET /strategies/{strategy_id}`
- `GET /strategies/{strategy_id}/spec`
- `GET /strategies/{strategy_id}/assets/{asset_path}`
- `GET /ops`
- `POST /ops`

Registry endpoints let clients discover strategy packs, inspect specs, and retrieve strategy assets.

## Detaching a data store

`POST /environments/{env_id}/activations/{slot}/data-stores/{store_id}/detach`
removes only the named store's registration from that activation. It requires
an admin key authorized for the environment and leaves the physical database,
other environments, and the remaining stores' releases and setup unchanged.
The activation must retain at least one store. The existing `DELETE` store
endpoint drops the database and is a different operation.

A successful detach returns `removed: true` and `database_preserved: true`.
Clients can send `{"expected_database": "previously-reviewed-target"}` to reject
a registration whose target changed since it was reviewed (`409 DATA_STORE_CHANGED`).
When one store remains, callers can use it without a data-store header. Clients
should clear any selection of the detached ID and update saved workspace targets
to the retained store. Registration persistence across container replacement
requires a durable Kehrnel registry backend or a mounted registry directory.

## Portable deployment compilation

`POST /strategies/{strategy_id}/deployment-config/compile` compiles supplied configuration, analytics and dictionary snapshots into portable B-tree and Atlas Search definitions plus a projection contract. It supports the openEHR RPS Dual profiles without activation or target bindings. See `docs/deployment-configuration.md` for the request and release semantics.
