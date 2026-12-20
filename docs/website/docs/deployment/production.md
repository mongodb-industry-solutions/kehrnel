---
sidebar_position: 3
---

# Production deployment

Deploy a tested Kehrnel revision and use its matching guide and strategy contracts.
A strategy's declared maturity or a passing offline test is not a measurement of
your database's permissions, throughput or clinical configuration.

## Runtime and tenant boundaries

Enable `KEHRNEL_AUTH_ENABLED=true`, configure API keys and administrator keys, and
set explicit `KEHRNEL_API_KEY_ENV_SCOPES`. Set exact browser origins and terminate
HTTPS at the deployment ingress. Supply bindings and decryption keys server-side;
do not copy the local launcher's auth-disabled defaults into shared deployments.

Use a persistent MongoDB activation registry (`KEHRNEL_REGISTRY_BACKEND=mongodb`,
`KEHRNEL_REGISTRY_MONGODB_URI`, `KEHRNEL_REGISTRY_DATABASE`). Each request selects
its own environment/slot/store; selecting context must not update shared activation
configuration. Shared configuration changes and releases are administrative actions.

## Deploy and verify

1. Build the maintained [container](./docker), or install the locked source
   dependencies described in [installation](/docs/getting-started/installation).
2. Verify runtime health, credentials and environment authorization.
3. Inspect loaded manifests for the four strategies. Resolve the intended bindings,
   activate named slots, and finish storage/bootstrap/verification for each store.
4. Verify actual B-tree/Search/vector readiness and source permissions. Check
   representative bounded queries with the workload owner before accepting traffic.
5. Compile reviewed configuration releases and pin stores when reproducibility is
   required. A configuration or release change can invalidate a setup receipt.

Do not run multiple replicas with independent ephemeral file registries. MongoDB
registry persistence does not itself provide distributed job scheduling or make
all long-running workers safe to duplicate: validate the selected job execution
mode before scaling it horizontally.

## MCP, limits and operations

Documentation and reviewed reads are available by default through MCP. Enable
`KEHRNEL_MCP_ALLOW_WRITES` only for native connections requiring administrative or
write operations; HDL agent connections remain read-only. Existing API permissions
still apply. [MCP budgets](/docs/mcp/overview) are smaller than some direct API
upload/export paths; use bounded pages and asynchronous job polling.

Monitor failures, job progress and index readiness. Back up the activation registry,
factory/release artifacts, strategy databases and required secrets using your
MongoDB/deployment backup policy; test restoration without replacing live stores.
Keep clinical-record handling and retention consistent across API/CLI/MCP clients.
