# A separately configured RPS Dual store

Use `src/kehrnel/engine/domains/openehr/testing/data/config/new-store.json` as the activation configuration for a **new**, named store.
Replace `clinical_integrity_store_v1` with the database name visible in Compass.
The configuration database remains separate from this clinical data database.
Create a new configured instance of `openehr.rps_dual`; keep the current instance
and its store available until the replacement passes acceptance.

This configuration pins `compact_prefix / leading_zeros`, `:` paths, string IDs,
and exact MongoDB patient queries. `at029` and `at0029` remain distinct (`C29` and
`B29`). The new store owns its `_codes` dictionary and `_shortcuts` collection.
Initialize them through the normal strategy plan/apply and store setup workflow;
`codes: ensure` creates an empty dictionary instead of importing legacy codes.
Register the exact OPTs and analytics selections for this instance before
rebuilding the Search mirror. Do not copy the old compressed compositions or
old dictionary into the new store.

Replay original canonical compositions or original STRUCTURED/FLAT inputs with
their exact registered OPTs. Verify full reconstruction, AQL occurrence values
and multiplicity, patient isolation, and BSON equality of live/rebuilt Search
projections. Mark the old **configured instance** retired after cutover; its
encoding remains supported for reads and collision rejection remains enabled.
Delete the old store only after the operator verifies acceptance and retention.

See `docs/rps-data-integrity.md` for ambiguous historical values, rollback, and
validation limits. This example creates no database by itself and contains no
customer or environment information.
