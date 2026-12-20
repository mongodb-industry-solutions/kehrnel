# Self-reported-data identity consistency — 18 November 2026

This is a complete pass over the **5,634 cached records** from the bounded PRE.Compositions audit, not a census of PRE or a production validation. Source code `34` was resolved as `openEHR-EHR-COMPOSITION.self_reported_data.v1` in the audit dictionary. The pass inspects all stored identity metadata, including nested payload objects, independently of template-rule availability.

## Self-reported compositions

The sample contains **1,321 self-reported-data compositions across 104 exact template names**.

| Identity result | Compositions |
|---|---:|
| Child observation repeats the composition metadata | 1,129 |
| Comparable identity fields match, with no identity mismatch found | 184 |
| No comparable child archetype-root pair | 8 |

“Matching” is limited to this identity check. It does not certify complete RM/OPT conformance, clinical correctness or successful analytics projection. The eight records are not counted as either form.

At the template level, **27 have both forms**, **75 show only the repeated form** in their sample, and **two show matching fields only**: `EQ-5D-5L.v3` (11 records) and `SOD_EO_v1` (16 records). Some of the 27 mixed templates also contain records without a comparable child pair. Thus the repeated form is not universal, even within an exact template.

## All identity mismatches, including other composition archetypes

| Pattern | Compositions | Mismatching nodes |
|---|---:|---:|
| OBSERVATION repeats complete composition `ad` object | 1,503 | 1,503 |
| Internal CLUSTER has `at...` node ID plus containing CLUSTER archetype metadata | 25 | 47 |
| Other identity mismatch detected in this pass | 0 | 0 |

These two categories account for exactly the same **1,528 record IDs** rejected for identity metadata in the previous audit. They are mutually exclusive in this sample. Of the 1,503 repeated-composition cases, 1,129 use the self-reported composition archetype; the other 374 use other composition archetypes. Repeated metadata is therefore broader than PROMs. No other identity pattern was found by this check; that is not proof of absence of other source defects.

The separate first-failure outcomes remain **68 related-subject mappings** and **11 repeated-container mappings**. In addition, **1,688 records await executable rules**. These are different problems, not extra examples of the repeated metadata convention. Some records can have multiple issues; conversion stops at its first failure. Missing/competing OPTs and the unmatched selected fields are documented in the [coverage audit](openehr-template-coverage-2026-11-18.md).

## Question for IBM

Both identity representations occur under the same exact template in PRE. Please confirm whether this reflects different producers, encoding versions, migrations or deliberate conventions; provide the canonical reconstruction rule for each form. Does production contain both forms too, or is the repeated metadata restricted to PRE or particular periods? Supply matched PRE/production checks and representative canonical exports before concluding that production is affected or exempt.

See the [reference-model explanation](openehr-ibm-archetype-identity-review-2026-11-18.md) and [IBM questions](openehr-ibm-metadata-questions-2026-11-18.md). Full record-level evidence and paired UUIDs are kept in the private local report, outside Git. No source writes or normalization were performed.

## Results by exact self-reported template

| Template | Sampled | Matching fields | Repeated composition metadata | No comparable child | Both forms |
|---|---:|---:|---:|---:|---|
| ACT_v1 | 7 | 1 | 6 | 0 | Yes |
| ARMS | 12 | 0 | 12 | 0 | — |
| ASSIST_V1 | 32 | 0 | 32 | 0 | — |
| AUDIT | 8 | 1 | 7 | 0 | Yes |
| AUDIT_embaràs | 32 | 2 | 30 | 0 | Yes |
| BASDAI_v1 | 8 | 0 | 8 | 0 | — |
| BASFI_v1 | 28 | 1 | 27 | 0 | Yes |
| BITE_v1 | 11 | 0 | 11 | 0 | — |
| Bristol_v1 | 4 | 0 | 4 | 0 | — |
| CAM | 3 | 0 | 3 | 0 | — |
| CAMBRA05 | 2 | 0 | 2 | 0 | — |
| CAMBRA_6_v2 | 5 | 0 | 5 | 0 | — |
| COPD_v1 | 5 | 0 | 5 | 0 | — |
| CalidadDieta_v1 | 5 | 1 | 4 | 0 | Yes |
| ConstantMurley_v1 | 11 | 0 | 11 | 0 | — |
| DHI | 1 | 0 | 1 | 0 | — |
| DHI_v2 | 5 | 0 | 5 | 0 | — |
| DME-C_v3 | 15 | 0 | 15 | 0 | — |
| DME-E_v3 | 32 | 5 | 27 | 0 | Yes |
| DSMQ_v2 | 16 | 0 | 16 | 0 | — |
| EAT10_v1 | 23 | 0 | 23 | 0 | — |
| EDACS_v1 | 18 | 0 | 18 | 0 | — |
| EEAG_v1 | 1 | 0 | 1 | 0 | — |
| EEAG_v2 | 6 | 0 | 6 | 0 | — |
| EII-Control_v2 | 12 | 0 | 12 | 0 | — |
| EPIC-26 | 3 | 0 | 3 | 0 | — |
| EQ-5D-5L.v3 | 11 | 11 | 0 | 0 | — |
| ESAS-r_v2 | 8 | 1 | 7 | 0 | Yes |
| ESE_v1 | 5 | 0 | 5 | 0 | — |
| Edimburgo postparto | 32 | 0 | 32 | 0 | — |
| Escala Berg_2 | 8 | 0 | 8 | 0 | — |
| Escala Edimburg Embaràs | 32 | 2 | 30 | 0 | Yes |
| Escala Lawton-Brody | 32 | 28 | 4 | 0 | Yes |
| EscalaCervantes_v1 | 4 | 0 | 4 | 0 | — |
| FISI_v1 | 7 | 0 | 7 | 0 | — |
| Fagerstrom_curt_v2 | 9 | 1 | 8 | 0 | Yes |
| Fagerstrom_curt_v3 | 32 | 3 | 29 | 0 | Yes |
| Fagerstrom_llarg_v2 | 14 | 0 | 14 | 0 | — |
| Fagerstrom_llarg_v3 | 3 | 0 | 3 | 0 | — |
| GAQ-P_v1 | 11 | 0 | 11 | 0 | — |
| Gérontopôle | 2 | 0 | 2 | 0 | — |
| IIEF-5.v1 | 1 | 0 | 1 | 0 | — |
| IIEF-5_v3 | 16 | 0 | 16 | 0 | — |
| IKDC_v1 | 1 | 0 | 1 | 0 | — |
| IKDC_v2 | 6 | 0 | 6 | 0 | — |
| IPAQ_majors_65a_v1 | 22 | 4 | 18 | 0 | Yes |
| ISI_v1 | 21 | 1 | 20 | 0 | Yes |
| KIDSCREEN_10_nens_v1 | 7 | 0 | 7 | 0 | — |
| KIDSCREEN_10_pares_v1 | 8 | 0 | 8 | 0 | — |
| KOOS_PS_v1 | 3 | 0 | 3 | 0 | — |
| LATCH_v1 | 32 | 2 | 30 | 0 | Yes |
| MGg_v1 | 4 | 0 | 4 | 0 | — |
| MNA curt | 1 | 0 | 1 | 0 | — |
| MSQOL_v1 | 2 | 0 | 2 | 0 | — |
| MSQOL_v2 | 15 | 0 | 15 | 0 | — |
| Martinelli_V1 | 14 | 0 | 14 | 0 | — |
| MiniSleep_v1 | 10 | 0 | 10 | 0 | — |
| NDS_v2 | 1 | 0 | 1 | 0 | — |
| NPQ_v2 | 12 | 0 | 12 | 0 | — |
| NSS_v2 | 3 | 0 | 3 | 0 | — |
| Nu_DESC_v1 | 2 | 0 | 2 | 0 | — |
| OSA-18_v1 | 3 | 0 | 3 | 0 | — |
| OSLO_3_v2 | 13 | 1 | 12 | 0 | Yes |
| OSLO_3_v3 | 32 | 3 | 29 | 0 | Yes |
| PAINAD_v1 | 14 | 0 | 14 | 0 | — |
| PALCOM_v1 | 24 | 0 | 24 | 0 | — |
| PHQ-9_v2 | 26 | 5 | 21 | 0 | Yes |
| PVS_1 | 32 | 16 | 16 | 0 | Yes |
| Pfeiffer | 32 | 16 | 15 | 1 | Yes |
| Protocol_rvd_bcn_v2 | 5 | 0 | 5 | 0 | — |
| Protocol_rvd_bcn_v4 | 32 | 5 | 27 | 0 | Yes |
| Rankin_v1 | 12 | 0 | 12 | 0 | — |
| Roland-Morris | 2 | 0 | 2 | 0 | — |
| Roland-Morris_v2 | 7 | 0 | 7 | 0 | — |
| SANDVIK_v1 | 13 | 0 | 13 | 0 | — |
| SMAQ_v1 | 3 | 0 | 3 | 0 | — |
| SOD_EO_v1 | 16 | 16 | 0 | 0 | — |
| SPADI_v2 | 6 | 0 | 6 | 0 | — |
| SRS_22_v1 | 3 | 0 | 3 | 0 | — |
| SUMD_v1 | 4 | 0 | 4 | 0 | — |
| SUMD_v2 | 15 | 0 | 15 | 0 | — |
| StomaQoL_v3 | 9 | 0 | 9 | 0 | — |
| TABBY_V1 | 14 | 0 | 14 | 0 | — |
| TAM_v1 | 15 | 0 | 15 | 0 | — |
| TSO | 27 | 11 | 15 | 1 | Yes |
| Tinetti_v1 | 28 | 0 | 28 | 0 | — |
| VIG-express_v2 | 32 | 16 | 16 | 0 | Yes |
| WOMAC_v2 | 6 | 1 | 5 | 0 | Yes |
| Wexner_v1 | 6 | 0 | 6 | 0 | — |
| Whooley_v1 | 32 | 6 | 26 | 0 | Yes |
| Zarit_v2 | 9 | 0 | 9 | 0 | — |
| audit_c_embaras_v1 | 7 | 0 | 7 | 0 | — |
| audit_c_embaras_v2 | 32 | 11 | 21 | 0 | Yes |
| audit_c_general_v1 | 7 | 0 | 7 | 0 | — |
| audit_c_general_v2 | 14 | 1 | 13 | 0 | Yes |
| autocontrol_insuf_cardiaca_v1 | 32 | 12 | 14 | 6 | Yes |
| didp_v1 | 7 | 0 | 7 | 0 | — |
| didp_v2 | 9 | 0 | 9 | 0 | — |
| hfs_v2 | 6 | 0 | 6 | 0 | — |
| incont_anal_v1 | 1 | 0 | 1 | 0 | — |
| incont_anal_v2 | 8 | 0 | 8 | 0 | — |
| mMRC_v1 | 5 | 0 | 5 | 0 | — |
| minnesota_v1 | 16 | 0 | 16 | 0 | — |
| who_5_v1 | 9 | 0 | 9 | 0 | — |
