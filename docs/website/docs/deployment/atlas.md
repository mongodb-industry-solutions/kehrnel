---
sidebar_position: 2
---

# MongoDB Atlas setup

Choose a cluster sized for your workload and configured for the strategy features
you need. B-tree indexes work on ordinary MongoDB deployments. Atlas Search/vector
features require the corresponding deployment support; the strategy's verified
capabilities determine whether they can run.

1. Configure network access for the Kehrnel runtime (private connectivity or
   reviewed source addresses) and TLS.
2. Issue a database identity with access to the intended registry, factory and
   strategy databases. Include the collection/index permissions needed by setup;
   do not assume data read/write alone proves index creation permission.
3. Store the connection server-side and issue the correct `bindings_ref`. For
   example, the built-in `env://NAME` resolver reads a protected server environment
   variable containing a MongoDB URI or full binding JSON. HDL deployments can
   use the encrypted HDL resolver.
4. Activate a named slot with its reviewed configuration and destination database.
   Run setup and inspect its storage/bootstrap/verification outcome.

The environment's core database is not automatically every strategy's data store.
Keep operational openEHR and Analytics destinations separate. Source indexes for
Analytics belong to the source operator; inspect the source requirements before
processing clinical documents.

## Index creation and readiness

Use the strategy's plan and setup endpoints to create collections and B-tree/Search
indexes. Do not paste one RPS index definition into another strategy's database.
Where a strategy provides `build_search_index_definition`, its output is an index
**definition**, not readiness evidence. Setup's verify step checks the installed
indexes and their semantics. Search indexes can remain building after creation.
Retry verification once queryable; do not repeatedly drop them to force readiness.

Inspect [RPS Dual indexing](/docs/strategies/openehr/rps-dual/configuration),
[Analytics setup](/docs/strategies/openehr/analytics),
[SNOMED configuration](/docs/strategies/snomedct/mongodb/configuration), and
[FHIR indexes](/docs/strategies/fhir/resource-store/configuration).

See [stores and releases](/docs/runtime/context-and-stores) for additional stores,
production purpose, pinning and typed destructive confirmations.
