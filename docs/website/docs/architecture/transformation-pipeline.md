---
sidebar_position: 2
---

# Transformation Pipeline

RPS Dual normalizes an input composition, then encodes its nodes for storage.
The active configuration and dictionaries govern both ingestion and queries.

## Input formats

Canonical openEHR JSON carries RM structure directly. Better-style `STRUCTURED`
and `FLAT` are template-dependent simplified formats: register the exact OPT
and supply its template identifier before converting or ingesting them. They
are not canonical RM JSON. Unsupported or ambiguous producer/template shapes
return errors rather than silently losing values.

See [composition endpoints](/docs/api/endpoints/openehr-composition-directory)
and [CLI workflows](/docs/strategies/openehr/rps-dual/cli-workflows).

## Encoding and persistence

1. Normalize the declared input format and validate the required template context.
2. Traverse canonical nodes, retaining RM edges and positional ancestry.
3. Encode leaf-first ancestry `p` with the active dictionaries and separator.
   Preserve `kp` for reconstruction and full `pi` for repeated-node identity.
   `p` is an encoded ancestry key, not an openEHR path.
4. Preserve temporal lexical values according to the coercion configuration.
   Existing BSON dates retain MongoDB's millisecond precision.
5. Register dictionary allocations with revision checks before persisting
   compositions. Concurrent writers retry conflicts; previews stay read-only.
6. Persist the primary document and, when enabled and mapped, its slim Search
   projection. The sidecar may cover only selected templates.

The [data model](/docs/strategies/openehr/rps-dual/data-model) documents storage.
Use [configuration](/docs/strategies/openehr/rps-dual/configuration) and packaged
defaults rather than illustrative compaction algorithms.

## Operational boundaries

Preserve existing delimiters and dictionary allocations when upgrading. New
collections default to colon separators. Existing IBM scalar instance identifiers
do not provide full ancestry; validate migration before enabling dependent queries.

Generate Search definitions from the active mappings. Enabling a sidecar does
not establish complete query coverage. Exact AQL reads the base store; indexed
Search requires the [coverage contract](/docs/strategies/openehr/rps-dual/query-translation).

Stop old dictionary writers before introducing the revision protocol and audit
existing dictionaries and indexes. Deploying code does not migrate documents,
regenerate WebTemplates or refresh all Search projections.
