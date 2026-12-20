# IBM analytics source validation — 18 November 2026

The corrected decoder reconstructed all **4,131 sampled compositions** from
**213 template names**, preserving the expanded payloads of **179,498 source
nodes**. Clinical conversion is **not yet approved for an unrestricted migration**:
source metadata conflicts and incomplete reference mappings were found.

## Scope and method

The source was `PRE.Compositions`, read-only. The audit loaded `ArchetypeCodes`
and `CodedValues` once, then used the existing `_id_` and
`template_1_creation_date_-1` indexes. It read 32 UUID windows of 32 records and
up to 12 oldest and 12 newest records for each discovered template. It deduplicated
records in memory. Template enumeration stopped at its 200-seek cap; combined with
the UUID windows this covered 213 names, **not every template in the database**.
There was no full collection scan, source write, or publication of customer data.
This deliberately varied sample is not a representative distribution estimate.

The audit walked reconstructed structural addresses independently of the decoder's
parent lookup. It checked preservation of scalar values and types, wrapper data,
list contents and every emitted payload. It detected duplicate attachment addresses
and input mutation. Clinical payloads and patient/composition identifiers were kept
in memory and are absent from the saved report.

## Results

| Check | Result |
|---|---:|
| Compositions decoded | 4,131 / 4,131 |
| Emitted-node payloads preserved | 179,498 / 179,498 |
| Compositions containing repeated source paths | 1,107 |
| Largest sampled composition | 643 emitted nodes |
| ENTRY types encountered | All five |
| DV types encountered | 16 |
| Local node IDs compared with exact-version OPTs | 4,690 matches; 0 mismatches |
| Exact matching template versions with local OPTs | 9 |
| IBM/canonical projection comparisons | 400 passed |
| New and existing analytics unit tests | 31 passed |
| Selected strategy contracts and encoding regressions | 28 passed |
| Synthetic Atlas publication/lifecycle tests | 8 passed |

The OPT checks compare node IDs within the owning archetype. They are **not full
OPT validation** of cardinality, terminology, value constraints or every clinical
field. The projection comparison checks fact IDs, clinical payloads and contexts
through both input routes; it uses the same rule interpreter, so it is not an
independent clinical reference.

A supplementary pass encoded 603 reconstructed compositions with the existing RPS
writer and decoded them again: 382 were equal; 221 differed. This is not claimed as
a successful round-trip for all source variants. For example, the writer selects
an archetype from `archetype_details`, revealing the contradictory metadata below.
The new IBM decoder preserves the stored payload rather than using the old writer
to repair it. That writer was not changed.

## Corrections and source findings

1. **Specialized local codes.** Six older puerperium records exposed `B.0.2`.
   Prefix substitution gives `at0.0.2`. The decoder previously demanded digits
   immediately after `B`; it now validates the complete expanded node identifier.
   Ordinary `D4 → at0004` and `C23 → at0023` remain unchanged. Tests cover valid
   specialized identifiers and malformed suffixes. The older template's full OPT
   is not locally available; the specialized expansion follows the explicit prefix
   contract, not an independent clinical validation of that template.
2. **Paths and payloads can disagree.** The sample contains 1,049 node-level
   disagreements. The path remains the structural attachment key; the payload's
   `archetype_node_id` is preserved. Regression tests prevent replacing a payload
   identifier merely because the path contains a different token.
3. **Internal source identities can also conflict.** 1,032 compositions were
   rejected by the new shared canonical/IBM validation. For example, an
   `OBSERVATION` payload names `openEHR-EHR-OBSERVATION.act.v0`, while its
   `archetype_details.archetype_id` names
   `openEHR-EHR-COMPOSITION.self_reported_data.v1`. These are contradictory source
   declarations, not a missing archetype dictionary. The converter refuses to
   publish them and does not rewrite either declaration. This narrow check is
   not a complete openEHR RM validator.

## Mapping outcomes

These outcomes use the **14 review candidates** in `config.hdl-reference.json`.
They do not approve those candidates for clinical production.

| Outcome | Compositions |
|---|---:|
| Reference-rule conversion completed | 606 |
| Valid source, no rule available (`needs_rules`) | 2,460 |
| Conflicting source archetype declarations | 1,032 |
| Related clinical subject requires an identity binding | 22 |
| Selected field crosses a repeated structure | 11 |
| Total | 4,131 |

The completed conversions produced 1,148 facts **in memory only**. Of the 606
completed conversions, 106 produced no facts from the selected fields. Optional
fields may be absent, but each such case needs a coverage review before accepting
the mapping: successful execution alone does not prove that every intended value
was projected. `needs_rules` occurred across 134 distinct template names.

The 11 repeat rejections include six delivery records and five allergy records.
They need a reviewed finer block boundary or an explicit repeated value design;
selecting the first match would lose information. The 22 related-subject cases
need an explicit identity binding; substituting the EHR owner would be unsafe.

No mapping protections were relaxed. A failing conversion returns no partial
projection. The backfill worker records an issue and stops before acknowledging
that batch; it does not silently skip the record. Operator review and replay are
required. Synthetic Atlas tests used isolated `validation_*` collections in the
configured analytics destination and removed only their exact collection names.

## Reproduce

From the Kehrnel checkout, with the existing private environment file:

```sh
PYTHONPATH=src .venv/bin/python scripts/validate_ibm_analytics_source.py \
  --env .env.analytics.local \
  --config examples/openehr_analytics/config.hdl-reference.json \
  --opt-index ../openehr-analytics-lab/config/templates/index.json \
  --report /private/tmp/ibm-analytics-validation.json
```

The audit has fixed read caps and requires the named source indexes. It does not
fall back to an unindexed scan. Read the report's `errors`, mapping coverage and
OPT coverage, not only the process exit status. The source is mutable, so another
run need not select identical records at date ties or reproduce identical counts.
The companion JSON records dictionary and rule revisions and per-template counts.

## Before migration

- Resolve contradictory metadata with the source owner or an explicitly reviewed
  correction policy; do not infer source repairs from labels.
- Complete mappings for the intended template versions, including subject identity,
  repeated blocks, units and deliberately excluded values. Reconcile expected
  fact counts and clinical values with an independent canonical/reference result.
- Validate extraction query plans separately. This audit's template/date queries
  use existing indexes; the migration worker's template plus `_id` pagination has
  a different access pattern. It needs a suitable source-copy index or a reviewed
  partition plan before volume testing. No indexes were added to the CDR here.
- Qualify source-version ordering, capture, recovery and rule changes on the actual
  integration. Then measure throughput, index size and operational cost at volume.

These sample counts establish coverage and expose concrete cases; they do not
predict production prevalence or prove billion-composition performance.
