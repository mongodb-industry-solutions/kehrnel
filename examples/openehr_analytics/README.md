# openEHR analytics configurations

## Start with the complete default drafts

| File | Contents |
|---|---|
| [config.canonical.defaults.draft.json](config.canonical.defaults.draft.json) | All 73 executable CTTI template mappings, for canonical compositions. |
| [config.ctti.defaults.draft.json](config.ctti.defaults.draft.json) | The same 73 mappings, with the IBM compact source decoder/profile. |
| [catalog-20261118/template-mapping.json](catalog-20261118/template-mapping.json) | Inventory of all 261 source template names, including unavailable or blocked mappings. |
| [catalog-20261118/proposals/index.json](catalog-20261118/proposals/index.json) | Exact proposal files selected for the complete drafts. |

Both full configurations embed every selected rule under `rules`; ingestion does
not need to find or expand other files at runtime. A rule contains business variables,
clinical block boundaries, selected field bindings, subject/time policies, retention
and its immutable revision. Source decoding differs; clinical rules are identical.

These are **drafts for review**, not approved production releases. They retain the
previously generated epoch 1 and 2026-11-18 activation timestamps. Verify subject
identity, clinical time, source conflicts, coverage, target settings and activation
scope before deployment. No MongoDB connection is made by assembling them.

The canonical draft expects the canonicalJSON envelope with template_name,
composition_version, composition_date and ehr_id; it uses namespace `ctti-canonical`.
The IBM draft uses template, version and creation_date and namespace `ctti-ibm-pre`.
The selected source namespace must agree with ANALYTICS_SOURCE_NAMESPACE in the
local environment. Choose a stable namespace for the logical source, preserving it
across representations when they identify the same source. A change in namespace
changes analytical identifiers; it is not a display label.

## Why there are 73 rules rather than 151

The source inventory has 261 names: 73 executable default drafts, 33 names with
competing OPT definitions, 19 with configuration/compiler decisions, and 136 whose
exact OPT was not found in accessible material. **151 is a separate count:** templates
whose sampled source compositions contained contradictory archetype declarations.
Those sets overlap. A rule cannot repair a contradictory source automatically.

The full draft configs include only the 73 finalized candidates. The other available
proposals remain in the catalog for review. No placeholder or guessed rule is used to
inflate coverage. See the [coverage report](../../docs/validation/openehr-template-coverage-2026-11-18.md).

## Small examples

- [config.canonical.json](config.canonical.json) is the deliberately small **one-template
  blood-pressure example**, also used by tests and the offline integration walkthrough.
- [config.ctti.json](config.ctti.json) is the **IBM source-profile skeleton** with an empty
  rule list. It is useful for inspecting and pinning decoding, not full clinical ingestion.

## Rebuild a complete configuration

The assembler replaces the base file's example rules with exactly those in the
executable proposal index. It verifies each template identifier, finalizes the selected
fields and validates all rules together. Existing output files are never overwritten.

```sh
PYTHONPATH=src .venv/bin/python scripts/assemble_analytics_config.py \
  --base examples/openehr_analytics/config.ctti.json \
  --proposals examples/openehr_analytics/catalog-20261118/proposals \
  --output /private/tmp/config.ctti.defaults.new-draft.json
```

For a canonical source, use `config.canonical.json` as the base and supply the intended
`--source-namespace`. This packaging step preserves existing rule revisions; publishing
changes requires the normal versioned rule-release process.
