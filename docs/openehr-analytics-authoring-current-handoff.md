# Analytics authoring: current handoff for Healthcare Data Lab

19 November 2026. This supersedes the backend blocker in Claude's `14ad240d`
Business variables report. Backend changes are integrated locally in the main
Kehrnel checkout; they are not a production deployment or an approved rule release.

## 1. Business variables can now have two real template bindings

Use `edits.reuse_variables` in `analytics_validate_draft`, `analytics_preview_draft`
and `analytics_review_draft`. The old `aliases` path still cannot make unrelated
source identities equal. See [the business reuse contract](openehr-analytics-business-reuse.md).

The delivered example uses the real sample laboratory and T-IGR-BIOLOGY OPTs:

```sh
PYTHONPATH=src python examples/openehr_analytics/reuse_business_variable.py \
  --output /tmp/business-reuse.recorded.json
```

Regenerate HDL fixtures against the current Kehrnel tree. Preserve source binding
identity, show each binding's `value_shape` (one value versus an array), and retain
the explicit reuse reason. This is reviewed reuse of the same versioned archetype
element with a compatible value representation. It is not automatic clinical
synonym detection or permission to merge equal labels.

The T-IGR-BIOLOGY protocol correlation review item still requires an explicit
choice. Reuse does not bypass this review.

## 2. Show extension points and structural coverage in the editor

The default proposal now includes `slots`: exact paths, RM types, occurrence
constraints, include/exclude expressions and closure information where present.
Show these as extension points. An unexpanded slot is not a selectable fact or an
invented list of fields.

New OPT-derived rules retain an immutable `source_coverage` inventory under their
catalog template. No new request parameter is needed for the preview operations.
A draft preview returns `preview.source_coverage`:

- `status: covered`: the observed structures/ELEMENTs matched the explicit inventory.
- `status: unmodelled_content`: unexpected structures or a source template identity
  mismatch were observed. `counts`, bounded `issues`, `issue_count` and
  `issues_truncated` explain the result.
- `status: not_checked`: a retained legacy rule has no inventory. Never show this
  as a successful coverage check. Deleted records have no clinical coverage check.

`counts.selected_elements` counts observed source ELEMENT instances bound by the
rules; it does not count facts or prove a non-null clinical value was emitted.
`not_selected_elements` includes explicitly modelled context fields and deliberately
excluded fields. Missing optional values produce no coverage issue.

On `unmodelled_content`, `preview.state.status` is `needs_rules`, clinical facts are
withheld for this composition, and activity/source_ref remain visible. Show the
reason: **New source content needs rule review**. Distinguish this from an entirely
missing template rule. The source reference stores bounded evidence once; ordinary
facts carry no coverage payload. `analytics_coverage` uses the existing needs_rules
queue. No new collection is required.

`analytics_review_draft` refuses a held preview even if all acknowledgement topics
are ticked. Display the evidence and require a new validated preview. Do not replace
the existing revision-bound acknowledgement checks with a frontend-only checkbox.

## 3. Do not overstate validation

A candidate slot location is a diagnostic hint, not proof that its filler is valid.
The response explicitly says `slot_validity: not_evaluated` and
`conformance_validated: false`. This check does not implement full ADL include/exclude,
cardinality, value constraints, terminology or RM conformance validation. It catches
source structures outside the projection inventory, including valid CDR extensions.

There is no automatic extension binding, runtime archetype download or permissive
partial-output switch. To include a newly observed filler, obtain the authoritative
expanded OPT / modelling definition, review its fact boundary and fields, create a
new rule revision, and preview the affected compositions again. Supporting standalone
slot-filler definitions without an expanded OPT remains separate authoring work.

## 4. Releases and existing records

Existing retained rules are not rewritten automatically. The Python helper
`source_coverage.upgrade_rule(rule, opt_xml, epoch=..., effective_at=...)` prepares a
new epoch with the inventory while preserving field selections, conversions,
retention and metadata policy. The supplied OPT must match the exact template.
It does not approve, activate or replay anything.

Use the existing draft → validate/preview → review → release workflow. Explicitly
plan a template-scoped historical replay if old records need this check. A newer
source version with unexpected content replaces previous clinical output with the
held activity/source-reference state; retries remain idempotent. Activity counts
still count compositions, not completeness of their clinical projection.

## 5. UI review follow-ups

Continue the editor body; no need to wait for a broader clinical equivalence system.
Use the actual proposal/review response, including protocol review items. In Business
variables: page all bindings rather than silently stopping at 100, scope/reset
selection when environments change, discard stale requests, and avoid presenting
page-local same-label matches as a global absence of duplicates.

Test with clean samples, known exclusions, the synthetic open-slot extension and
both actual shared-variable bindings. These are correctness fixtures, not evidence
of billion-composition performance. No live database or active generation was
changed for this implementation.
