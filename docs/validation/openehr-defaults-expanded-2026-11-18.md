# Expanded validation of generated openEHR defaults

A bounded read-only review of `PRE.Compositions` on 18 November 2026 tested up to
1,000 compositions per exact configured template. The sampler uses the existing
`template_1_creation_date_-1` index at ten recorded-date positions, deduplicates
composition IDs and fills sparse windows with another bounded indexed read.
Five templates had fewer than 1,000 records available during this run.
This was not a random sample, a transactional snapshot, or a scale benchmark.

**8,176 compositions reviewed; 6,892 converted; 27,074 facts generated locally.**

Of the successful conversions, 322 produced zero facts. All 322 had zero populated
clinical ELEMENTs in the source. These are distinct from the 1,284 rejected
compositions, for which the review reports no accepted fact count or partial output.

| Exact template | Sampled | Converted | Facts | Zero facts | Rejected |
|---|---:|---:|---:|---:|---:|
| PO_Attention_to_the_mother_during_labour_v0.19_FORMULARIS | 576 | 335 | 868 | 47 | 241 |
| PO_Care_of_newborn_and_fetus_1-n_during_childbirth_v0.13_FORMULARIS | 666 | 388 | 3,649 | 15 | 278 |
| PO_Foetus_pregnancy_follow_up_v0.15_FORMULARIS | 1,000 | 975 | 2,487 | 16 | 25 |
| PO_Mothers_Puerperium_v0.21_FORMULARIS | 942 | 737 | 5,497 | 104 | 205 |
| PO_Newborn_Puerperium_v0.23_FORMULARIS | 428 | 290 | 1,116 | 18 | 138 |
| PO_Obstetric_process_v0.8_FORMULARIS | 1,000 | 861 | 1,403 | 1 | 139 |
| PO_Pregnancy_End_v0.10_FORMULARIS | 564 | 312 | 284 | 94 | 252 |
| PO_Pregnancy_onset_and mother_follow_up_v.0.16_FORMULARIS | 1,000 | 997 | 4,366 | 26 | 3 |
| air_adverse_reaction_record_v1 | 1,000 | 997 | 5,552 | 0 | 3 |
| air_known_allergies_v1 | 1,000 | 1,000 | 1,852 | 1 | 0 |

## Findings

- 1,144 compositions were rejected for conflicting source archetype metadata.
- 140 were rejected because the related clinical subject requires explicit mapping.
- No new rejection category, repeated-container error, or unmapped populated clinical path occurred.
- All 127,862 populated source clinical ELEMENTs matched the selected OPT paths; 104,202 belonged to accepted conversions. This is path coverage, not independent clinical reconciliation.
- The private review contains 27,074 fact documents with no duplicate fact IDs. Non-empty accepted compositions produced between 1 and 41 facts in this sample; this is not a production cardinality estimate.
- Defaults cover the ten provided exact OPTs, preserving complete populated DV values. This does not cover every template in the source database, every RM attribute, or unreviewed subject semantics.

## Review and verification

The composition table supports exact template/status filters, identifier search,
date/fact-count ordering and pagination. Open a composition to inspect paginated
fact documents, its activity document, shared source reference and rule revision.
The cache is local and private, outside Git. Serving the review never connects
to MongoDB. No customer projection was published and no source document changed.

Validation: 88 relevant unit/contract tests passed, including five review tests.
Browser checks passed for row and fact pagination (including 41 facts), rejected
versus zero-fact rows, reset, 390px layout and absence of JavaScript errors.

The next useful validation is targeted subject-rule review and an explicit source
metadata resolution policy, followed by additional template families. This
maternity/allergy-heavy sample does not qualify the model at billion-composition scale.

[Machine-readable aggregate report](openehr-defaults-expanded-2026-11-18.json).
[How to build and open a private review](../openehr-analytics-defaults.md#per-composition-review).
