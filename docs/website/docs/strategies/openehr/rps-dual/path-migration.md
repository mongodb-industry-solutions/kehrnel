---
sidebar_position: 12
---

# Migrate stored reverse paths

RPS Dual supports colon-separated reverse paths for exact and Atlas Search queries. Existing environments retain their configured encoding. A deployment does not migrate any tenant automatically: select one environment and its database explicitly.

Colon is literal in both MongoDB and Lucene regular expressions and does not collide with the standard numeric codes. A dot requires escaping, `@` is reserved in Lucene regex, and a hyphen collides with negative AT codes. Slash remains supported for compatibility profiles. Keyword indexing treats the whole path as one term; punctuation alone is not a demonstrated performance improvement.

## Preserve token identities

Changing `paths.separator` only changes new writes and compiled queries. Reprocess the stored RPS and Search paths before activating it. Keep each rebuilt collection paired with the dictionary that describes its tokens.

A separator change and a dictionary change are separate operations. If different generations reused numeric codes with different meanings, simple string replacement is insufficient. Reconcile retained dictionaries or independently verified template evidence into an explicit mapping. Stop on unresolved or ambiguous identities. Do not infer an archetype from a numeric value alone. Preserve and report opaque placeholders; do not give them invented clinical meanings.

For `transform.coding.atcodes.strategy: compact_prefix`, pin `compact_prefix_convention` before changing the delimiter:

| Convention | `at0001` token | Intended use |
| --- | --- | --- |
| `legacy` (default) | `D1` with slash, `A1` otherwise | Existing configurations |
| `significant_digits` | `D1` | Preserve the slash profile's AT encoding with any separator |
| `leading_zeros` | `A1` | Preserve the other compact encoding with any separator |

Ingestion and query compilation use the same explicit convention. Existing defaults and compatibility profiles retain their behavior.

## Prepare and verify shadow collections

1. Checkpoint the selected database's source collections, BSON types, dictionaries, shortcuts, standard indexes, Atlas Search definitions and activation configuration. Verify backup hashes and decoded counts. Keep credentials and source data outside Git.
2. Stop competing migration writers. Allocate empty, separately named RPS, Search and dictionary collections owned by this migration. Keep the source collections intact.
3. Rebuild from canonical data when available. For synthetic stores without canonical copies, the migration helpers can rewrite validated token sequences while preserving every other stored field. `recode_document` also updates encoded selectors and ancestor tokens when an explicit dictionary map is required. It preserves clinical values, IDs, timestamps, version metadata, node order, PI and key paths.
4. Use `migrate_collection` from `kehrnel.engine.strategies.openehr.rps_dual.migration` with the verified transform. It copies in bounded batches, limits buffered BSON bytes, retains standard indexes and verifies the entire destination against a second source read. Repeated copies replace the same IDs. Unexpected destination IDs or changing source content fail verification. Namespace ownership and the restorable checkpoint are operator prerequisites; the helper does not activate or delete collections.
5. Build Atlas Search indexes separately on the new Search collection and wait until queryable. Standard index copying does not copy Atlas Search indexes. Verify keyword path analyzers and instance correlation.
6. Test known UID `MATCHES` queries, optional metadata projections, ordering, sibling/repeated-node correlation, patient-filtered queries and cross-patient queries. A successful parse or reversible token transform alone does not establish semantic query parity.

## Cut over one environment

Deploy and validate the supporting code through staging before production. Pause both authoring and runtime ingestion, account for in-flight jobs, catch up the shadow data and rerun full verification. Switch collection bindings, dictionary bindings and encoding together for the selected environment. Re-activate it so cached codecs and compiled plans use the new activation. Resume writes after REST and AQL acceptance checks.

Keep the old collections and configuration through the acceptance window. Before rollback, pause writes and reconcile changes made after cutover. Switching to a stale source would lose those changes. Other tenants require their own inventory, checkpoint, verification and explicit cutover.
