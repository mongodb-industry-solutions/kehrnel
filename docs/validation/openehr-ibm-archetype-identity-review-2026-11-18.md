# openEHR archetype identities: self-reported compositions and PROM observations

Research date: 18 November 2026. This review checks the exact RM 1.0.4 declared by
the sampled source, RM 1.1.0 for comparison, the supplied self-reported-data archetype,
and the cached source records. No source repair or converter relaxation was applied.

## Conclusion

A `COMPOSITION.self_reported_data.v1` containing `OBSERVATION.bristol.v0`,
`OBSERVATION.act.v0` or another questionnaire/measurement is valid openEHR modelling.
Different questionnaires can share the composition archetype while retaining distinct
ENTRY archetypes. These are separate archetyped objects in a containment hierarchy,
not an OBSERVATION inheriting from a COMPOSITION.

The observation's own `archetype_details.archetype_id` has a different role: in canonical
openEHR it identifies **that observation's** archetype. It is not an attribute naming
the containing composition. Directly expanding IBM's fields currently places the
composition's identifier into that observation attribute in the reported examples.

This establishes a difference from the canonical RM representation. It does **not**
establish that the clinical values are wrong, nor that IBM's private MongoDB format
must use canonical field semantics internally. A documented source-adapter convention
may account for the repetition. The intended convention and canonical export are the
remaining evidence needed before enabling normalization.

## 1. What the reference model actually says

The official [RM 1.0.4 LOCATABLE definition](https://specifications.openehr.org/releases/RM/Release-1.0.4/common.html#_locatable_class)
says of `archetype_node_id`:

> At an archetype root point, the value of this attribute is always the stringified form of the archetype_id found in the archetype_details object.

It defines `archetype_details` as “Details of archetyping used on this node.” The
[ARCHETYPED definition](https://specifications.openehr.org/releases/RM/Release-1.0.4/common.html#_archetyped_class)
then distinguishes `archetype_id` from `template_id`. A template ID identifies the
active template; it does not replace the archetype ID of each nested archetype root.
The same semantics appear in [RM 1.1.0](https://specifications.openehr.org/releases/RM/Release-1.1.0/common.html#_locatable_class).

For an internal node, `archetype_node_id` can be an `at...` code whose meaning comes
from its containing archetype. Such a code is not itself an `ARCHETYPE_ID`. It must
not be copied into `archetype_details.archetype_id` as a generic mismatch repair.
At archetype roots the IDs match; ordinary internal nodes do not acquire a new
archetype identity simply because they are CLUSTERs.

These are semantic requirements in the RM specification. A permissive serializer or
JSON-shape validator accepting a payload would not by itself establish RM conformance.

## 2. The self-reported-data archetype confirms the intended hierarchy

The supplied `openEHR-EHR-COMPOSITION.self_reported_data.v1.adl` describes a generic
container for information provided by an individual. Its use section explicitly covers
questionnaires (including PROMs and PREMs), diaries and self-monitoring measurements.
Its content is deliberately left open for the SECTION or ENTRY archetypes chosen in
a template. Therefore “self-reported data” is broader than “PROM”. It does not prove
that every contained measurement is a patient-reported outcome questionnaire.

Local evidence: `testDataSets/All-CDR-Arquetipos&Templates/Fileset_Protocol_finals_v2/DHI_v2/Archetypes/openEHR-EHR-COMPOSITION.self_reported_data.v1.adl`,
English purpose/use and definition sections, supplied revision 1.0.1, openEHR Foundation.
Other copies are also present in the supplied dataset. This verifies the container's
meaning, not the missing exact Bristol or ACT OPT definitions.

```text
Template: Bristol_v1
└── COMPOSITION — self_reported_data.v1
    ├── archetype_node_id                   = …COMPOSITION.self_reported_data.v1
    ├── archetype_details.archetype_id      = …COMPOSITION.self_reported_data.v1
    └── content
        └── OBSERVATION — bristol.v0
            ├── archetype_node_id              = …OBSERVATION.bristol.v0
            ├── archetype_details.archetype_id = …OBSERVATION.bristol.v0
            └── data → events → clinical values
```

This is an explanatory identity sketch, not a complete valid composition. An ACT
template can use the same composition archetype with an ACT observation. Sharing a
container does not make Bristol and ACT interchangeable business facts; keep their
measurement identities and approved semantic mappings distinct.

## 3. What the source evidence shows

These counts describe the cached audit, not a new whole-database enumeration.
A fresh source connection attempt during this review timed out; no claim about the
current full population follows from this comparison.

| Exact template | Cached records | Observed child identity metadata |
|---|---:|---|
| `Bristol_v1` | 4 | All four: child `ani=100603` (Bristol), child `ad.ai.v=34` (self-reported composition); child `ad` equals root `ad`; reversed path `34/34` |
| `ACT_v1` | 7 | Six: child `ani=98701` (ACT), child `ad.ai.v=34`; child `ad` equals root `ad`; reversed path `34/34` |
| `ACT_v1`, remaining record | 1 | Child `ani=98701`, child `ad.ai.v=98701`; reversed path `98701/34`, while root remains `34` |

The last ACT record passes this identity check but remains `needs_rules` in the audit;
it is not being presented as a successfully projected composition. Having both forms
under the same exact template weakens the claim that repeating the composition ID is
an invariant requirement of that template. It does not identify which producer or
conversion stage introduced the difference.

The private evidence contains the corresponding UUIDs and full compact-field excerpts:
[conflict explorer](http://127.0.0.1:4327/conflicts). The cached conforming ACT example
and all four Bristol examples are recorded in the private research evidence linked
from the local review; record identifiers are kept outside this Git document.

Among the **158 representative template-specific patterns** already collected:

- 149 are OBSERVATION nodes whose complete raw `ad` object equals the composition's
  raw `ad` object. This supports a repeated parent-metadata pattern in these examples.
- The other nine are internal CLUSTER nodes with `at...` node IDs and an archetype ID
  naming their containing clinical CLUSTER. They need a separate non-root rule.
- These are counts of representative patterns, not affected-record percentages or
  proof that every record in each template has the same representation.

The repeated reverse-path segment is further evidence that `p` and `ad` may have been
constructed together. It is not independent confirmation of the observation's identity.
The local Kehrnel RPS flattener also prefers `archetype_details` when deriving an
archetype identifier, but that code is not evidence of which encoder IBM actually ran.

## Completed consistency check across the full cached sample

The [full self-reported-data check](openehr-ibm-self-reported-coherence-2026-11-18.md)
finds 1,321 compositions across 104 templates: 1,129 with repeated composition metadata,
184 with matching identity fields and eight without a comparable child pair. **27 exact
templates contain both forms**; this is not restricted to ACT or Bristol. Across all
5,634 cached compositions, 1,503 identity-rejected records repeat composition metadata,
and 25 carry containing-archetype metadata on internal CLUSTERs. These account for all
1,528 identity rejections; related-subject/repeat mappings and missing OPTs are separate.
This does not establish the situation in production.

## 4. Recommended handling in the analytics strategy

Keep canonical-input identity validation. Add an explicit, versioned IBM normalization
profile **only after validating its contract**, with a constrained set of cases:

1. **Nested archetype root:** recognize the repeated ancestor metadata pattern; require
   a resolvable child `ani` with an archetype RM type matching the child object and the
   expected location in the authoritative OPT. Reconstruct the child's canonical
   archetype identity without changing the composition's identity or clinical values.
2. **Internal node:** verify the `at...` node under its containing archetype/OPT. If `ad`
   is IBM's repeated owner metadata, omit that inherited object from the canonical
   internal node; do not replace its archetype ID with an `at...` code.
3. Preserve the original IBM document and source fingerprint. Record the adapter rule
   version and normalization decision in shared trace/receipt metadata. Do not add
   a repeated explanation to every fact or write repairs to the operational CDR.
4. Reconstruct and validate parent/repeat attachment before changing any path-derived
   identity. Rewriting `ad` or `p` alone is not enough when repeated structures exist.
5. Keep unrecognized disagreements as held records. A blanket “always prefer ani” rule
   would silently normalize cases that do not match the verified convention.

This is a candidate adapter design, not an enabled feature or a claim that source
normalization has been clinically validated. Missing exact OPTs for `Bristol_v1` and
`ACT_v1` are separate coverage gaps in the current inventory; normalizing identity
metadata alone would not provide their full clinical mapping.

For analytics, preserve the two meanings where they belong: the composition's
self-reported origin/type in activity/source trace, and the specific observation
identity and selected values in the fact's mapping. Do not merge different PROMs into
one measure merely because they share a composition archetype.

## 5. Narrow the question to IBM

Request the compact-format definition of `ad.ai.v` on nested roots and internal nodes,
and canonical exports of the paired ACT examples plus one Bristol example. Ask whether
both ACT representations are expected and, if so, which producer/profile/version
selects the reconstruction convention. Include the `p` differences in the question.

The question is about deterministic reconstruction of a source encoding. It should
not be framed as “151 templates have clinically incorrect data”. If the convention
is confirmed, one or a few explicit adapter rules may cover many templates, followed
by exact-OPT validation and a bounded re-run of the held audit cases.
