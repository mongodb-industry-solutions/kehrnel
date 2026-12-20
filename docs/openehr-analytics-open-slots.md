# Open slots and analytics coverage

Updated: 19 November 2026. Structural coverage enforcement is implemented locally
for new OPT-derived rules. Full slot-constraint / CDR conformance validation and
a standalone slot-filler authoring workflow remain outside this implementation.

## Evidence and scope

The [openEHR community discussion](https://discourse.openehr.org/t/17506) reports
EHRbase accepting clusters in unfilled slots retained by the generated OPT. A
FerroEHR implementer reports a similar behaviour and explains that an open slot
cannot communicate the modeller's unstated intention to prohibit content. David
Moner recommends zero occurrences when the slot should be prohibited and identifies
a possible modelling-tool issue.

The [ADL 2.3 slot semantics](https://specifications.openehr.org/releases/AM/Release-2.3.0/ADL2.html#_formal_semantics_of_include_and_exclude_constraints)
distinguish include/exclude recommendations from binding constraints. ADL2 also
supports explicit slot closure. Adding fillers does not by itself necessarily close
a slot: see [slot filling and redefinition](https://specifications.openehr.org/releases/AM/Release-2.3.0/ADL2.html#_slot_filling_and_redefinition).
These ADL2 rules must not be applied mechanically to a deployed ADL1.4 OPT and CDR;
validate that exact model version, emitted constraints and implementation behaviour.

This is different from the copied COMPOSITION archetype metadata case. A correctly
identified CLUSTER that occupies a permitted slot may be a legitimate extension.
It should not be labelled invalid merely because it is absent from the explicitly
expanded OPT field inventory. Nor does this explain conflicting archetype IDs
within one source object.

## Reproduced locally

The repository's `samples/templates/T-IGR-BIOLOGY.opt` contains **11 retained
ARCHETYPE_SLOT declarations**. One CLUSTER slot under the laboratory analyte is:

```
/content[openEHR-EHR-OBSERVATION.laboratory_test_result.v1]
/data[at0001]/events[at0002]/data[at0003]
/items[openEHR-EHR-CLUSTER.laboratory_test_analyte.v1]/items[at0014]
```

Its include pattern is `.*`. A local synthetic test inserted a CLUSTER with a new
ELEMENT at that extension location, using consistent node/archetype metadata. The
original projector returned `projected`, two facts and no diagnostics, while the
new element was not projected. The regression test now produces `needs_rules`,
withholds all clinical facts for that composition and retains its activity and
source reference with bounded structural evidence. The pre-existing protocol review issue was explicitly
excluded in the test configuration, as in the business-reuse fixture.

This tests the analytics projector's coverage behaviour only. The synthetic extension
was not submitted to EHRbase or another CDR and is not evidence of full RM/OPT or
archetype conformance. No database reads or writes were needed.

## Consequence for the model

An OPT remains an authoritative constraint/configuration input, but its expanded
field tree is not necessarily an exhaustive inventory of all structures that can
appear at runtime. Therefore "project every field in the OPT" cannot be presented
as "capture every clinical value in every composition".

The current maximum default means all eligible, explicitly modelled clinical fields,
subject to the declared fact-boundary and interpretation rules. Template-name
coverage from headers also does not prove structural coverage of compositions.
Missing optional values are not a coverage defect. New observed clinical nodes that
have no rule are a different state from a user deliberately excluding a known field.

## Implemented boundary

New rules generated from an OPT contain `source_coverage` under their catalog
template: an exact OPT digest, explicit structural node paths/types and retained
slot declarations. The runtime compiles a path index once per rule and checks the
composition during the traversal already used for source metadata validation.
There is no network request, OPT parsing or full catalog scan per fact.

The check distinguishes observed ELEMENTs selected by the rules, known ELEMENTs
not selected (including modelled composition context), and unmodelled structures.
Missing optional nodes are not reported. Serializers may omit a concrete RM type
tag; the checker infers it only at a uniquely matched explicit OPT path. An explicit
conflicting type is not replaced. The source itself is never modified.

If unexpected content is found, the converter returns `needs_rules` and no clinical
facts for that composition. An unknown cluster can contain interpretation qualifiers
for neighbouring values, so this first version does not offer silent partial output.
Activity remains one record per composition; its lineage says `needs_rule_extension`.
Source-reference evidence has up to 50 issues, with a total count and truncation flag.
Evidence contains structural locations/identifiers, not clinical values. It is not
repeated on individual facts. The existing needs_rules coverage queue includes
these compositions; `SOURCE_COVERAGE_INCOMPLETE` distinguishes them from missing
whole-template rules.

Draft preview exposes `source_coverage`; review refuses an unsuccessful/held
projection even when acknowledgements are supplied. A `covered` result means
observed structural coverage only. It does not validate every RM attribute, datatype
constraint, terminology, cardinality, or include/exclude expression. Candidate slot
locations are hints and explicitly carry `slot_validity: not_evaluated`.

## Upgrade and remaining work

Retained rules without an inventory remain usable and preview reports `not_checked`.
Use `source_coverage.upgrade_rule(rule, opt_xml, epoch=..., effective_at=...)` to
prepare a new epoch preserving mapping choices, conversions and retention. Validate,
review and release it through the normal lifecycle. Historical application requires
an explicitly scoped replay; no retained releases are rewritten automatically.

A new observed filler needs its authoritative definition and reviewed containing
ENTRY, slot, subject and time. An expanded OPT can produce a new rule through the
existing authoring path. Accepting separate filler definitions without an expanded
OPT, or resolving full ADL conformance, remains separate work. Labels and local node
codes alone cannot establish clinical meaning.

The implementation and tests do not establish billion-composition overhead, CDR
acceptance or production template completeness. These require the volume pilot and
representative production data.

## Guidance for Healthcare Data Lab

The [current authoring handoff](openehr-analytics-authoring-current-handoff.md)
combines the shared-business-variable contract and this coverage change. Claude can
continue the block/field editor with actual slot and preview evidence. Do not render
unexpanded slots as selectable fields, or label a coverage acknowledgement as full
openEHR conformance validation.
