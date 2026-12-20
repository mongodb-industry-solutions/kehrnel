# Source-discovered template drafts — 18 November 2026

`proposals/index.json` lists 73 unambiguous executable draft candidates. All
193 proposal files are review artifacts; candidates not in the executable index
require an authoritative OPT choice or a representation/correlation decision.
Seven additional names fail the current ordinal catalog compiler before a
proposal can be generated. `template-mapping.json` includes all 261 source names,
exact matches, variant provenance and blocking reasons. `aliases.json` preserves
the shared semantic-to-business-name registry used for this batch.

No rule is approved or activated by inclusion here. Review subject identity,
clinical time, units, terminology, path coverage and source exceptions, then
choose activation epoch/date and backfill scope. Do not apply drafts blindly to
the live CDR. Keep the source untouched.

The [coverage report](../../../docs/validation/openehr-template-coverage-2026-11-18.md)
records the sample outcomes, including accepted records with coverage gaps.
The earlier `default-proposals` directory remains an independent historical
10-template validation pack; two of those names now have competing definitions
in the newly supplied archive, so they are not auto-selected in this pack.

For ingestion configuration review, the complete rules are also embedded in
[canonical defaults](../config.canonical.defaults.draft.json) and
[IBM defaults](../config.ctti.defaults.draft.json). These are self-contained draft
strategy configs; see the [configuration guide](../README.md).
