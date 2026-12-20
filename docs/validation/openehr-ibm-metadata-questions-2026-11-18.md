# Questions for IBM: source archetype metadata — 18 November 2026

Please confirm the authoritative interpretation of contradictory archetype identifiers in the IBM MongoDB representation. This is a request for source-format clarification and provenance, not a request to modify the operational CDR during this assessment.

In a bounded sample of 5,634 compositions covering 261 exact template names, **1,528 compositions across 151 templates** were rejected because a node declares different archetypes in `archetype_node_id` and `archetype_details.archetype_id.value` after deterministic decoding. These are not restricted to one template. The sample was deliberately spread across templates and dates; these counts must not be extrapolated to a population error rate.

## Reference-model clarification after further research

A self-reported-data COMPOSITION containing a Bristol/ACT or other PROM OBSERVATION
is **valid modelling**. The RM requires each nested archetype root's own
`archetype_node_id` and `archetype_details.archetype_id` to identify the same archetype.
The reported issue is how IBM's compact fields reconstruct that identity, not the
fact that a composition and its contained observations have different archetypes.

The [reference-model review](openehr-ibm-archetype-identity-review-2026-11-18.md)
quotes RM 1.0.4 and examines the supplied self-reported-data archetype. All four cached
Bristol examples share the repeated composition-metadata pattern. The same `ACT_v1`
template has six examples with repeated composition metadata and one with the child's
own archetype metadata. Of the 158 representative patterns, 149 have the complete
composition `ad` object on an OBSERVATION; nine concern internal CLUSTER nodes.

This may be a source-encoding/normalization convention. Direct expansion does not
produce the canonical identities required by the RM, but this is **not evidence that
clinical values are incorrect**. Request the encoder contract and canonical exports
before selecting an explicit adapter rule. These findings do not change the original
audit rejection counts or enable automatic source normalization.

## Completed consistency check across the full cached sample

The [full self-reported-data check](openehr-ibm-self-reported-coherence-2026-11-18.md)
finds 1,321 compositions across 104 templates: 1,129 with repeated composition metadata,
184 with matching identity fields and eight without a comparable child pair. **27 exact
templates contain both forms**; this is not restricted to ACT or Bristol. Across all
5,634 cached compositions, 1,503 identity-rejected records repeat composition metadata,
and 25 carry containing-archetype metadata on internal CLUSTERs. These account for all
1,528 identity rejections; related-subject/repeat mappings and missing OPTs are separate.
This does not establish the situation in production.

## Inspect a source composition for every conflict

A private companion report contains **one composition UUID for each of the 151 affected
templates**, plus examples for all **158 template-specific conflict patterns** (114
unique identity mismatches across templates). Each example includes the exact source
version, original `cn` array position, raw compact field names/codes, decoded identities
and a copyable Compass filter for `PRE.Compositions`.

- [Open the private local conflict explorer](http://127.0.0.1:4327/conflicts)
- [Private Markdown evidence](/Users/francesc.mateu/.codex/visualizations/2026/11/13/01a1d567-1fe9-79f3-b5fb-16514c1866db/private-reviews/template-coverage-20261118/expanded-catalog/ibm-conflict-examples.md)
- [Private structured JSON evidence](/Users/francesc.mateu/.codex/visualizations/2026/11/13/01a1d567-1fe9-79f3-b5fb-16514c1866db/private-reviews/template-coverage-20261118/expanded-catalog/ibm-conflict-examples.json)

These links point to the analyst's local evidence, outside Git. Record IDs are intentionally
not embedded in this shareable aggregate note. The companion report contains structural
metadata only, with no clinical values. Evidence was checked against the cached audit
records and the audit dictionary revision; confirm the displayed source version when
opening a live record. A single composition can exhibit more than one pattern. The
151-template selector offers one starting example per template; use the full-pattern
selector when investigating every mismatch within a template.

In Compass, `_id` is a **BSON UUID**, not a string: use the report's `UUID(...)` filter
or its Extended JSON equivalent. Inspect the indicated original array position without
first slicing/reordering `cn`. The separate mapping/OPT questions below are not classified
as these source-identity conflicts.

## Structural example

An OBSERVATION declares `openEHR-EHR-OBSERVATION.act.v0` as its `archetype_node_id`, while the same node declares `openEHR-EHR-COMPOSITION.self_reported_data.v1` in `archetype_details.archetype_id.value`. Similar patterns recur across multiple templates. No patient identifiers or clinical values are included in this note.

1. Does compact `ad.ai.v` intentionally carry an ancestor archetype on nested roots or internal nodes? The cached ACT sample has both `ani=98701, ad.ai.v=98701, p=98701/34` and `ani=98701, ad.ai.v=34, p=34/34` under the same exact template. Please define both representations, their producer/profile versions, and the canonical reconstruction rule.
2. Which source field is authoritative when the reverse-path/node archetype conflicts with `archetype_details`? Can you provide a canonical export for a representative record through an approved secure channel?
3. Was this introduced by ingestion, migration or template changes? Which versions/templates are affected, and should the source be corrected?
4. If analytics should normalize it, please approve an exact, versioned normalization rule and its scope. We would preserve the original source, the normalization decision and its version in traceability.
5. For template names with multiple OPT definitions, which exact definition/digest was active for each source template UUID and period? Can you supply the missing 136 exact OPTs listed in the companion report?

Kehrnel currently rejects these contradictory declarations. It does not silently replace either field. An analytics-side normalization may be possible after clarification; blindly selecting the value that allows conversion would conceal an unverified source assumption.

## Separate questions, not evidence of the same IBM issue

- Repeated clinical containers and related subjects need explicit analytical mappings; these are different from contradictory source identifiers.
- Some OPT exports reuse an internal template name with different definitions. Confirm authoritative exports before activation.
- Seven template names trigger the current semantic compiler’s ordinal-score uniqueness check. This needs compiler/openEHR validation; it is not established as a source-data defect.
- Six accepted compositions contained 18 clinical ELEMENT instances outside selected OPT paths. The coverage report gives their exact structural paths for source/OPT reconciliation.

## Conflicts by exact template name

| Template | Sampled | Rejected for metadata |
|---|---:|---:|
| ACT_v1 | 7 | 6 |
| ARMS | 12 | 12 |
| ASSIST_V1 | 32 | 32 |
| AUDIT | 8 | 7 |
| AUDIT_embaràs | 32 | 30 |
| BASDAI_v1 | 8 | 8 |
| BASFI_v1 | 28 | 27 |
| BITE_v1 | 11 | 11 |
| Bristol_v1 | 4 | 4 |
| CAM | 3 | 3 |
| CAMBRA05 | 2 | 2 |
| CAMBRA_6_v2 | 5 | 5 |
| COPD_v1 | 5 | 5 |
| CalidadDieta_v1 | 5 | 4 |
| Colposcopy_FORMULARIS_v0.1 | 9 | 8 |
| Colposcopy_FORMULARIS_v0.4 | 15 | 15 |
| Colposcopy_FORMULARIS_v0.6 | 28 | 17 |
| ConstantMurley_v1 | 11 | 11 |
| DDS17_v3 | 7 | 5 |
| DHI | 1 | 1 |
| DHI_v2 | 5 | 5 |
| DME-C_v3 | 15 | 15 |
| DME-E_v3 | 32 | 27 |
| DSMQ_v2 | 16 | 16 |
| Downton | 5 | 5 |
| EAT10_v1 | 23 | 23 |
| EDACS_v1 | 18 | 18 |
| EEAG_v1 | 1 | 1 |
| EEAG_v2 | 6 | 6 |
| EII-Control_v2 | 12 | 12 |
| EPIC-26 | 3 | 3 |
| EQ-5D-5L.v2 | 32 | 23 |
| ESAS-r_v2 | 8 | 7 |
| ESE_v1 | 5 | 5 |
| Edimburgo postparto | 32 | 32 |
| Escala Berg_2 | 8 | 8 |
| Escala Edimburg Embaràs | 32 | 30 |
| Escala Lawton-Brody | 32 | 4 |
| Escala WARWICK-EDIMBURG sobre benestar mental (WEMWBS) | 1 | 1 |
| EscalaCervantes_v1 | 4 | 4 |
| Escala_WARWICK-EDIMBURG_v2 | 13 | 5 |
| FISI_v1 | 7 | 7 |
| Fagerstrom_curt_v2 | 9 | 8 |
| Fagerstrom_curt_v3 | 32 | 29 |
| Fagerstrom_llarg_v2 | 14 | 14 |
| Fagerstrom_llarg_v3 | 3 | 3 |
| GAD-7_v2 | 32 | 29 |
| GAQ-P_v1 | 11 | 11 |
| Gérontopôle | 2 | 2 |
| ICIQ_v3 | 1 | 1 |
| ICIQ_v4 | 4 | 4 |
| IIEF-5.v1 | 1 | 1 |
| IIEF-5_v3 | 16 | 16 |
| IKDC_v1 | 1 | 1 |
| IKDC_v2 | 6 | 6 |
| IPAQ_V3 | 18 | 15 |
| IPAQ_majors_65a_v1 | 22 | 18 |
| IPSS_v2 | 32 | 16 |
| ISI_v1 | 21 | 20 |
| KIDSCREEN_10_nens_v1 | 7 | 7 |
| KIDSCREEN_10_pares_v1 | 8 | 8 |
| KOOS_PS_v1 | 3 | 3 |
| LATCH_v1 | 32 | 30 |
| MGg_v1 | 4 | 4 |
| MNA curt | 1 | 1 |
| MSQOL_v1 | 2 | 2 |
| MSQOL_v2 | 15 | 15 |
| Martinelli_V1 | 14 | 14 |
| McGill_v2 | 8 | 8 |
| MiniSleep_v1 | 10 | 10 |
| NDS_v2 | 1 | 1 |
| NECPAL_V2 | 12 | 10 |
| NPQ_v2 | 12 | 12 |
| NSS_v2 | 3 | 3 |
| Nu_DESC_v1 | 2 | 2 |
| OSA-18_v1 | 3 | 3 |
| OSLO_3_v2 | 13 | 12 |
| OSLO_3_v3 | 32 | 29 |
| PAINAD_v1 | 14 | 14 |
| PALCOM_v1 | 24 | 24 |
| PHQ-9_v2 | 26 | 21 |
| PO_Attention_to_the_mother_during_labour_v0.11_FORMULARIS | 14 | 5 |
| PO_Attention_to_the_mother_during_labour_v0.16_FORMULARIS | 21 | 6 |
| PO_Attention_to_the_mother_during_labour_v0.17_FORMULARIS | 24 | 2 |
| PO_Attention_to_the_mother_during_labour_v0.18_FORMULARIS | 7 | 1 |
| PO_Attention_to_the_mother_during_labour_v0.19_FORMULARIS | 32 | 1 |
| PO_Care_of_newborn_and_fetus_1-n_during_childbirth_v0.12_FORMULARIS | 15 | 1 |
| PO_Foetus_pregnancy_follow_up_v0.14_FORMULARIS | 31 | 3 |
| PO_Mothers_Puerperium_v0.17_FORMULARIS | 27 | 1 |
| PO_Mothers_Puerperium_v0.18_FORMULARIS | 32 | 1 |
| PO_Mothers_Puerperium_v0.20_FORMULARIS | 1 | 1 |
| PO_Newborn_Puerperium_v0.11_FORMULARIS | 2 | 2 |
| PO_Newborn_Puerperium_v0.13_FORMULARIS | 2 | 2 |
| PO_Newborn_Puerperium_v0.15_FORMULARIS | 2 | 1 |
| PO_Newborn_Puerperium_v0.16_FORMULARIS | 10 | 9 |
| PO_Newborn_Puerperium_v0.20_FORMULARIS | 32 | 1 |
| PO_Newborn_Puerperium_v0.21_FORMULARIS | 19 | 1 |
| PO_Newborn_Puerperium_v0.23_FORMULARIS | 32 | 13 |
| PO_Obstetric_process_v0.6_FORMULARIS | 27 | 2 |
| PO_Pregnancy_End_v0.10_FORMULARIS | 32 | 2 |
| PO_Pregnancy_End_v0.8_FORMULARIS | 11 | 3 |
| PO_Pregnancy_End_v0.9_FORMULARIS | 14 | 1 |
| PO_Pregnancy_onset_and mother_follow_up_v.0.11_FORMULARIS | 32 | 9 |
| PO_Pregnancy_onset_and mother_follow_up_v.0.15_FORMULARIS | 32 | 1 |
| PREDIMED_V2 | 12 | 10 |
| PURE-4_v2 | 32 | 28 |
| PVS_1 | 32 | 16 |
| Pfeiffer | 32 | 15 |
| Protocol_rvd_bcn_v2 | 5 | 5 |
| Protocol_rvd_bcn_v4 | 32 | 27 |
| Rankin_v1 | 12 | 12 |
| Risc_suicidi | 32 | 29 |
| Roland-Morris | 2 | 2 |
| Roland-Morris_v2 | 7 | 7 |
| SANDVIK_v1 | 13 | 13 |
| SMAQ_v1 | 3 | 3 |
| SPADI_v2 | 6 | 6 |
| SRS_22_v1 | 3 | 3 |
| SUMD_v1 | 4 | 4 |
| SUMD_v2 | 15 | 15 |
| SWEMWBS_7_v2 | 27 | 9 |
| StomaQoL_v3 | 9 | 9 |
| TABBY_V1 | 14 | 14 |
| TAM_v1 | 15 | 15 |
| TSO | 27 | 15 |
| Tinetti_v1 | 28 | 28 |
| VIG-express_v2 | 32 | 16 |
| WEMWBS-7 preguntes | 11 | 11 |
| WOMAC_v2 | 6 | 5 |
| Wexner_v1 | 6 | 6 |
| Whooley_v1 | 32 | 26 |
| Yesavage-15 | 2 | 2 |
| Yesavage-5 | 7 | 7 |
| Zarit_v2 | 9 | 9 |
| air_adverse_reaction_record_v0.0.99 | 32 | 21 |
| audit_c_embaras_v1 | 7 | 7 |
| audit_c_embaras_v2 | 32 | 21 |
| audit_c_general_v1 | 7 | 7 |
| audit_c_general_v2 | 14 | 13 |
| autocontrol_insuf_cardiaca_v1 | 32 | 14 |
| didp_v1 | 7 | 7 |
| didp_v2 | 9 | 9 |
| hfs_v2 | 6 | 6 |
| incont_anal_v1 | 1 | 1 |
| incont_anal_v2 | 8 | 8 |
| informe_amb_1_arquetip_OBS | 32 | 32 |
| informe_amb_1_arquetip_OBS_v3 | 32 | 16 |
| mMRC_v1 | 5 | 5 |
| minnesota_v1 | 16 | 16 |
| rorcat_radiotherapy | 32 | 3 |
| who_5_v1 | 9 | 9 |
