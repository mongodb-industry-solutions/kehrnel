# Source-driven template coverage — 18 November 2026

Discovery started from the IBM source, independently of the ten configured templates. It found **261 distinct string template names/versions** through ordered, covered index seeks. This is an inventory at the time of the reads, without snapshot isolation; it is not a full-population quality census.

## Available configurations

| Outcome | Template names |
|---|---:|
| Exact OPT found, executable default draft generated | 73 |
| Exact name found, competing exported OPT definitions | 33 |
| One definition found, configuration/compiler review required | 19 |
| Exact OPT not found in accessible material | 136 |

Combined sources: CatSalut Informational-DEV, the supplied CTTI research folder, and `testDataSets/All-CDR-Arquetipos&Templates`. The last folder contained 440 OPT copies across 176 internal names; 117 matched the source. The combined match is **125 names**, including 113 beyond the earlier 12-template audit. TestJuan and TestJuanPro remained unreachable. “Not found” does not establish absence from those environments or another customer archive.

The [exact missing-OPT list](openehr-missing-opts-2026-11-18.txt) is ready to request from the customer. Request the **exact internal identifier and deployed definition**, not a similarly named newer version. Matching ignores neither case nor spaces nor punctuation.

## Default draft pack

The [executable index](../../examples/openehr_analytics/catalog-20261118/proposals/index.json) contains **73 drafts, 4,041 selected clinical field definitions and 702 block definitions**. These are configuration counts, not source fact cardinalities. The same directory contains 193 generated variant proposals across 118 names, including unresolved candidates; [the catalog manifest](../../examples/openehr_analytics/catalog-20261118/template-mapping.json) identifies which can be used and why others are blocked. Seven names fail the existing ordinal catalog compiler before a proposal can be emitted.

Every candidate preserves the complete recorded DV objects for selected clinical ELEMENTs. No fields were silently excluded to obtain a successful compilation. A shared semantic alias registry was used; all 73 executable rules compile together. They remain **drafts**: no HDL configuration was activated and no MongoDB projection was published.

For repeated protocols or binary/multimedia values, the proposal explicitly asks for a correlation or representation decision. The ordinal compiler rejects a numeric score reused with different coded symbols; that is a **compiler/template compatibility question**, not proof that those templates are invalid. Do not conflate this with contradictory metadata in source compositions.

Authoring `description` and `uid` are ignored only when comparing duplicate OPT exports. Definition, language, ontology and annotations remain in that comparison. Distinct resulting fingerprints are retained as competing candidates; some may be equivalent after review. Do not silently choose by filename, export timestamp or number of fields.

The research file `Templates&Composicions 2/HC3 Immunization List v0.5.opt` internally identifies itself as `prova conf TST`. It was not used for HC3. The matching HC3 OPT was found in `HC3 Immunization List v0.5 (1)/Templates/HC3 Immunization List v0.5.txt`.

## Bounded source validation

Up to 32 unique oldest/newest compositions per discovered name, with 500 each for `hc3_laboratory_v0.4` and `HC3 Immunization List v0.5`. The 5,634 IDs were reread using bounded indexed requests after adding the new catalog. No source versions changed and no selected source records were missing. Counts below replace the earlier 12-rule result for this same sample; do not add the runs. The separate 8,176-record review also overlaps and must not be summed.

| Result | Count |
|---|---:|
| Sampled compositions | 5,634 |
| Converted using executable drafts | 2,339 |
| Facts generated | 27,155 |
| Converted with no populated clinical values and zero facts | 87 |
| Rejected: contradictory source archetype metadata | 1,528 |
| Rejected: related-subject identity needs a mapping | 68 |
| Rejected: repeated containers need a finer binding | 11 |
| Decoded sources awaiting an executable rule | 1,688 |

Metadata conflicts appeared in **151 template names**. Missing rules and source metadata are independent: a source can have both problems. The outcome table records the error that prevented conversion; the template catalog independently records OPT availability. See the [IBM questions](openehr-ibm-metadata-questions-2026-11-18.md).

| Focused check | Compositions converted | Facts | Rejections | Unmatched clinical elements |
|---|---:|---:|---:|---:|
| HC3 Immunization List v0.5 | 500 | 1,955 | 0 | 0 |
| hc3_laboratory_v0.4 | 500 | 18,889 | 0 | 0 |

Across accepted conversions, 51,524 populated clinical ELEMENT instances were examined. **18 elements in six accepted compositions, across five templates, did not match selected OPT paths.** They were not invented or added from source labels. These templates need coverage reconciliation before activation. A syntactically executable rule is not proof of complete clinical coverage. Accepted fact counts range up to 273 in this sample; none of these counts estimates production distributions, storage ratios or billion-document performance.

### Unmatched source paths requiring review

**PO_Attention_to_the_mother_during_labour_v0.10_FORMULARIS**

- `/content[openEHR-EHR-OBSERVATION.probs_base_observation.v0]/data/events[at0002]/data/items[openEHR-EHR-CLUSTER.birth_summary_attention_mother.v0]/items[at0004]/items[at0001]` — 2 sampled ELEMENT instance(s).
- `/content[openEHR-EHR-OBSERVATION.probs_base_observation.v0]/data/events[at0002]/data/items[openEHR-EHR-CLUSTER.birth_summary_attention_mother.v0]/items[at0004]/items[at0002]` — 2 sampled ELEMENT instance(s).

**PO_Mothers_Puerperium_v0.4**

- `/content[openEHR-EHR-SECTION.adhoc.v1]/items[openEHR-EHR-OBSERVATION.medication_screening.v1]/data/events[at0023]/data/items[at0026]/items[at0026]` — 1 sampled ELEMENT instance(s).

**PO_Pregnancy_onset_and mother_follow_up_v.0.3_FORMULARIS**

- `/content[openEHR-EHR-OBSERVATION.probs_base_observation.v0]/data/events[at0002]/data/items[openEHR-EHR-CLUSTER.mothers_pregnancy_follow_up_tests.v0]/items[at0011]` — 1 sampled ELEMENT instance(s).
- `/content[openEHR-EHR-OBSERVATION.probs_base_observation.v0]/data/events[at0002]/data/items[openEHR-EHR-CLUSTER.mothers_pregnancy_follow_up_tests.v0]/items[at0012]` — 1 sampled ELEMENT instance(s).

**hc3_reports_v0.2**

- `/content[openEHR-EHR-ACTION.procedure.v1]/description/items[at0066]` — 10 sampled ELEMENT instance(s).

**inmunization_e2e_v0.1**

- `/content[openEHR-EHR-SECTION.immunisation_list.v0]/items[openEHR-EHR-ACTION.medication.v1]/protocol/items[openEHR-EHR-CLUSTER.product_origin.v0]/items[at0001]` — 1 sampled ELEMENT instance(s).

## Definition and configuration questions

### Multiple definitions with the same internal name

| Template | Distinct exported definitions |
|---|---:|
| ASSIST_V1 | 4 |
| DHI_v2 | 6 |
| EAT10_v1 | 2 |
| EEAG_v1 | 2 |
| EEAG_v2 | 2 |
| ESAS-r_v2 | 6 |
| Escala Berg_2 | 6 |
| Escala_WARWICK-EDIMBURG_v2 | 6 |
| Fagerstrom_curt_v3 | 2 |
| Fagerstrom_llarg_v3 | 2 |
| GAQ-P_v1 | 4 |
| ICIQ_v3 | 6 |
| ICIQ_v4 | 2 |
| IIEF-5_v3 | 2 |
| IPAQ_majors_65a_v1 | 2 |
| ISI_v1 | 4 |
| KIDSCREEN_10_nens_v1 | 2 |
| KIDSCREEN_10_pares_v1 | 2 |
| McGill_v2 | 6 |
| NPQ_v2 | 6 |
| OSLO_3_v3 | 2 |
| PAINAD_v1 | 3 |
| PALCOM_v1 | 4 |
| PO_Foetus_pregnancy_follow_up_v0.15_FORMULARIS | 2 |
| PO_Obstetric_process_v0.8_FORMULARIS | 2 |
| Roland-Morris_v2 | 6 |
| SUMD_v1 | 2 |
| SUMD_v2 | 4 |
| Tinetti_v1 | 2 |
| audit_c_embaras_v2 | 2 |
| audit_c_general_v2 | 2 |
| hc3_clinical_variables_and_scales_v0.4 | 2 |
| hfs_v2 | 3 |

### Single-definition candidates needing review

| Template | Reason |
|---|---|
| DSMQ_v2 | Conflicting DV_ORDINAL value 0 |
| EII-Control_v2 | PROTOCOL_CORRELATION_REVIEW |
| FISI_v1 | PROTOCOL_CORRELATION_REVIEW |
| PVS_1 | PROTOCOL_CORRELATION_REVIEW |
| Protocol_rvd_bcn_v2 | Conflicting DV_ORDINAL value 0 |
| Protocol_rvd_bcn_v4 | Conflicting DV_ORDINAL value 0 |
| Rankin_v1 | PROTOCOL_CORRELATION_REVIEW |
| SANDVIK_v1 | PROTOCOL_CORRELATION_REVIEW |
| StomaQoL_v3 | PROTOCOL_CORRELATION_REVIEW |
| TAM_v1 | PROTOCOL_CORRELATION_REVIEW |
| VIG-express_v2 | PROTOCOL_CORRELATION_REVIEW |
| Whooley_v1 | PROTOCOL_CORRELATION_REVIEW |
| audit_c_embaras_v1 | Conflicting DV_ORDINAL value 0 |
| audit_c_general_v1 | Conflicting DV_ORDINAL value 0 |
| didp_v1 | PROTOCOL_CORRELATION_REVIEW |
| didp_v2 | PROTOCOL_CORRELATION_REVIEW |
| hc3_imaging_test_result_v0.4 | PROTOCOL_CORRELATION_REVIEW |
| hc3_spirometry_test_result_v0.10 | PROTOCOL_CORRELATION_REVIEW, VALUE_REPRESENTATION_REVIEW |
| who_5_v1 | PROTOCOL_CORRELATION_REVIEW |

## Reproduce the catalog and inspect records

The new `scripts/catalog_analytics_templates.py` scans OPT files and OPT members inside ZIPs, reads internal template identifiers, fingerprints variants and generates draft proposals. It does not read patient exports, contact MongoDB, choose between conflicting definitions or activate rules. Use a source inventory JSON containing `templates: [{"template": "exact name"}]`, then:

```sh
PYTHONPATH=src .venv/bin/python scripts/catalog_analytics_templates.py \
  --source-inventory docs/validation/openehr-template-coverage-2026-11-18.json \
  --opt-dir /path/to/OPTs \
  --seed-proposals examples/openehr_analytics/default-proposals \
  --effective-at 2026-11-18T00:00:00Z \
  --output /private/review/new-catalog
```

Keep all known OPT sources and prior approved aliases when regenerating a complete catalog. `--opt-dir` and `--seed-proposals` can be repeated. Select an appropriate activation timestamp and epoch before release; the example timestamp is a draft, not an operational schedule. Each generated `proposals/index.json` includes only unambiguous finalized candidates. Other variants remain in the manifest for review.

The local [composition review](http://127.0.0.1:4327/) shows every sampled composition, status, fact count and generated documents, with paginated facts. It also distinguishes missing OPTs, competing definitions and configuration decisions in the per-template summary. Its private SQLite cache stays outside Git. The earlier review remains at port 4326.

## Every discovered source template

| Exact source template | OPT/rule status | Sampled | Converted | Rejected | Needs rules | Facts |
|---|---|---:|---:|---:|---:|---:|
| ACT_v1 | Exact OPT not found | 7 | 0 | 6 | 1 | 0 |
| ARMS | Exact OPT not found | 12 | 0 | 12 | 0 | 0 |
| ASSIST_V1 | Choose OPT definition | 32 | 0 | 32 | 0 | 0 |
| AUDIT | Exact OPT not found | 8 | 0 | 7 | 1 | 0 |
| AUDIT_embaràs | Exact OPT not found | 32 | 0 | 30 | 2 | 0 |
| AiR_Adverse_Reaction_Record_v0.7.3 | Exact OPT not found | 1 | 0 | 0 | 1 | 0 |
| BASDAI_v1 | Exact OPT not found | 8 | 0 | 8 | 0 | 0 |
| BASFI_v1 | Exact OPT not found | 28 | 0 | 27 | 1 | 0 |
| BITE_v1 | Exact OPT not found | 11 | 0 | 11 | 0 | 0 |
| BST Donation_v0.2 | Exact OPT not found | 1 | 0 | 0 | 1 | 0 |
| BST_Transfusion_v0.10 | Exact OPT not found | 1 | 0 | 0 | 1 | 0 |
| BST_Transfusion_v0.5 | Exact OPT not found | 8 | 0 | 0 | 8 | 0 |
| Bristol_v1 | Exact OPT not found | 4 | 0 | 4 | 0 | 0 |
| CAM | Exact OPT not found | 3 | 0 | 3 | 0 | 0 |
| CAMBRA05 | Exact OPT not found | 2 | 0 | 2 | 0 | 0 |
| CAMBRA_6_v2 | Exact OPT not found | 5 | 0 | 5 | 0 | 0 |
| CMDIC_ICAP_v1 | Exact OPT not found | 32 | 0 | 0 | 32 | 0 |
| CMDIC_ICA_v1 | Exact OPT not found | 32 | 0 | 0 | 32 | 0 |
| CMDIC_ICCE_alta_v1 | Exact OPT not found | 32 | 0 | 0 | 32 | 0 |
| CMDIC_ICCE_primera_v1 | Exact OPT not found | 9 | 0 | 0 | 9 | 0 |
| CMDIC_ICCE_seguiment_v1 | Exact OPT not found | 3 | 0 | 0 | 3 | 0 |
| CMDIC_ICE_v1 | Exact OPT not found | 32 | 0 | 0 | 32 | 0 |
| CMDIC_ICU_v1 | Exact OPT not found | 32 | 0 | 0 | 32 | 0 |
| CMDIC_IRPD_v1 | Exact OPT not found | 32 | 0 | 0 | 32 | 0 |
| CMDIC_IRPL_v0.15 | Exact OPT not found | 32 | 0 | 0 | 32 | 0 |
| CMDIC_IRPL_v1 | Exact OPT not found | 32 | 0 | 0 | 32 | 0 |
| COPD_v1 | Exact OPT not found | 5 | 0 | 5 | 0 | 0 |
| CalidadDieta_v1 | Exact OPT not found | 5 | 0 | 4 | 1 | 0 |
| Colposcopy_FORMULARIS_v0.1 | Exact OPT not found | 9 | 0 | 8 | 1 | 0 |
| Colposcopy_FORMULARIS_v0.4 | Exact OPT not found | 15 | 0 | 15 | 0 | 0 |
| Colposcopy_FORMULARIS_v0.6 | Exact OPT not found | 28 | 0 | 17 | 11 | 0 |
| ConstantMurley_v1 | Exact OPT not found | 11 | 0 | 11 | 0 | 0 |
| DDS17_v3 | Exact OPT not found | 7 | 0 | 5 | 2 | 0 |
| DHI | Exact OPT not found | 1 | 0 | 1 | 0 | 0 |
| DHI_v2 | Choose OPT definition | 5 | 0 | 5 | 0 | 0 |
| DME-C_v3 | Exact OPT not found | 15 | 0 | 15 | 0 | 0 |
| DME-E_v3 | Exact OPT not found | 32 | 0 | 27 | 5 | 0 |
| DSMQ_v2 | Rule/compiler review | 16 | 0 | 16 | 0 | 0 |
| Downton | Exact OPT not found | 5 | 0 | 5 | 0 | 0 |
| EAT10_v1 | Choose OPT definition | 23 | 0 | 23 | 0 | 0 |
| EDACS_v1 | Exact OPT not found | 18 | 0 | 18 | 0 | 0 |
| EEAG_v1 | Choose OPT definition | 1 | 0 | 1 | 0 | 0 |
| EEAG_v2 | Choose OPT definition | 6 | 0 | 6 | 0 | 0 |
| EII-Control_v2 | Rule/compiler review | 12 | 0 | 12 | 0 | 0 |
| EPIC-26 | Exact OPT not found | 3 | 0 | 3 | 0 | 0 |
| EQ-5D-5L.v2 | Exact OPT not found | 32 | 0 | 23 | 9 | 0 |
| EQ-5D-5L.v3 | Exact OPT not found | 11 | 0 | 0 | 11 | 0 |
| EQ-5D-5L_v2 | Exact OPT not found | 32 | 0 | 0 | 32 | 0 |
| ESAS-r_v2 | Choose OPT definition | 8 | 0 | 7 | 1 | 0 |
| ESE_v1 | Exact OPT not found | 5 | 0 | 5 | 0 | 0 |
| Edimburgo postparto | Exact OPT not found | 32 | 0 | 32 | 0 | 0 |
| Escala Berg_2 | Choose OPT definition | 8 | 0 | 8 | 0 | 0 |
| Escala Edimburg Embaràs | Exact OPT not found | 32 | 0 | 30 | 2 | 0 |
| Escala Lawton-Brody | Exact OPT not found | 32 | 0 | 4 | 28 | 0 |
| Escala WARWICK-EDIMBURG sobre benestar mental (WEMWBS) | Exact OPT not found | 1 | 0 | 1 | 0 | 0 |
| EscalaCervantes_v1 | Exact OPT not found | 4 | 0 | 4 | 0 | 0 |
| Escala_WARWICK-EDIMBURG_v2 | Choose OPT definition | 13 | 0 | 5 | 8 | 0 |
| FISI_v1 | Rule/compiler review | 7 | 0 | 7 | 0 | 0 |
| FORMS Test template | Exact OPT not found | 32 | 0 | 0 | 32 | 0 |
| Fagerstrom_curt_v2 | Exact OPT not found | 9 | 0 | 8 | 1 | 0 |
| Fagerstrom_curt_v3 | Choose OPT definition | 32 | 0 | 29 | 3 | 0 |
| Fagerstrom_llarg_v2 | Exact OPT not found | 14 | 0 | 14 | 0 | 0 |
| Fagerstrom_llarg_v3 | Choose OPT definition | 3 | 0 | 3 | 0 | 0 |
| GAD-7_v2 | Exact OPT not found | 32 | 0 | 29 | 3 | 0 |
| GAQ-P_v1 | Choose OPT definition | 11 | 0 | 11 | 0 | 0 |
| Gérontopôle | Exact OPT not found | 2 | 0 | 2 | 0 | 0 |
| HC3 Immunization List v0.4 | Exact OPT not found | 32 | 0 | 0 | 32 | 0 |
| HC3 Immunization List v0.5 | Executable draft | 500 | 500 | 0 | 0 | 1955 |
| HES_Connecta_Hemodialysis_v0 | Exact OPT not found | 3 | 0 | 0 | 3 | 0 |
| HES_Connecta_Home_Care_v0 | Exact OPT not found | 8 | 0 | 0 | 8 | 0 |
| HES_Connecta_Service_Request_v0 | Exact OPT not found | 32 | 0 | 0 | 32 | 0 |
| HES_Connecta_ambulance_monitoring_v0 | Exact OPT not found | 2 | 0 | 0 | 2 | 0 |
| HES_Connecta_glucose_monitoring_v0 | Exact OPT not found | 32 | 0 | 0 | 32 | 0 |
| HES_Connecta_spirometry_results_v0 | Exact OPT not found | 7 | 0 | 0 | 7 | 0 |
| HES_informes_v1 | Exact OPT not found | 32 | 0 | 0 | 32 | 0 |
| ICIQ_v3 | Choose OPT definition | 1 | 0 | 1 | 0 | 0 |
| ICIQ_v4 | Choose OPT definition | 4 | 0 | 4 | 0 | 0 |
| IIEF-5.v1 | Exact OPT not found | 1 | 0 | 1 | 0 | 0 |
| IIEF-5_v3 | Choose OPT definition | 16 | 0 | 16 | 0 | 0 |
| IKDC_v1 | Exact OPT not found | 1 | 0 | 1 | 0 | 0 |
| IKDC_v2 | Exact OPT not found | 6 | 0 | 6 | 0 | 0 |
| IPAQ_V3 | Exact OPT not found | 18 | 0 | 15 | 3 | 0 |
| IPAQ_majors_65a_v1 | Choose OPT definition | 22 | 0 | 18 | 4 | 0 |
| IPSS_v2 | Exact OPT not found | 32 | 0 | 16 | 16 | 0 |
| ISI_v1 | Choose OPT definition | 21 | 0 | 20 | 1 | 0 |
| KIDSCREEN_10_nens_v1 | Choose OPT definition | 7 | 0 | 7 | 0 | 0 |
| KIDSCREEN_10_pares_v1 | Choose OPT definition | 8 | 0 | 8 | 0 | 0 |
| KOOS_PS_v1 | Exact OPT not found | 3 | 0 | 3 | 0 | 0 |
| LATCH_v1 | Executable draft | 32 | 0 | 32 | 0 | 0 |
| Lumbalgia_Checklist_CD_v0.3 | Exact OPT not found | 8 | 0 | 0 | 8 | 0 |
| Lumbalgia_Checklist_CD_v0.4 | Exact OPT not found | 32 | 0 | 0 | 32 | 0 |
| MGg_v1 | Exact OPT not found | 4 | 0 | 4 | 0 | 0 |
| MNA curt | Exact OPT not found | 1 | 0 | 1 | 0 | 0 |
| MSQOL_v1 | Exact OPT not found | 2 | 0 | 2 | 0 | 0 |
| MSQOL_v2 | Exact OPT not found | 15 | 0 | 15 | 0 | 0 |
| Martinelli_V1 | Exact OPT not found | 14 | 0 | 14 | 0 | 0 |
| McGill_v2 | Choose OPT definition | 8 | 0 | 8 | 0 | 0 |
| MiniSleep_v1 | Exact OPT not found | 10 | 0 | 10 | 0 | 0 |
| NDS_v2 | Exact OPT not found | 1 | 0 | 1 | 0 | 0 |
| NECPAL_V2 | Exact OPT not found | 12 | 0 | 10 | 2 | 0 |
| NPQ_v2 | Choose OPT definition | 12 | 0 | 12 | 0 | 0 |
| NSS_v2 | Exact OPT not found | 3 | 0 | 3 | 0 | 0 |
| Nu_DESC_v1 | Exact OPT not found | 2 | 0 | 2 | 0 | 0 |
| OSA-18_v1 | Exact OPT not found | 3 | 0 | 3 | 0 | 0 |
| OSLO_3_v2 | Exact OPT not found | 13 | 0 | 12 | 1 | 0 |
| OSLO_3_v3 | Choose OPT definition | 32 | 0 | 29 | 3 | 0 |
| PAINAD_v1 | Choose OPT definition | 14 | 0 | 14 | 0 | 0 |
| PALCOM_v1 | Choose OPT definition | 24 | 0 | 24 | 0 | 0 |
| PHQ-9_v2 | Exact OPT not found | 26 | 0 | 21 | 5 | 0 |
| PO Attention to the fetus during the labour v0.1 | Exact OPT not found | 9 | 0 | 0 | 9 | 0 |
| POC_Care_Process_Orchestration_Record_v0.10 | Exact OPT not found | 32 | 0 | 0 | 32 | 0 |
| POS_Service_Request_v0 | Exact OPT not found | 32 | 0 | 0 | 32 | 0 |
| PO_Attention_to_the_mother_during_labour_v0.10_FORMULARIS | Executable draft | 30 | 30 | 0 | 0 | 351 |
| PO_Attention_to_the_mother_during_labour_v0.11_FORMULARIS | Executable draft | 14 | 9 | 5 | 0 | 128 |
| PO_Attention_to_the_mother_during_labour_v0.13_FORMULARIS | Executable draft | 5 | 5 | 0 | 0 | 28 |
| PO_Attention_to_the_mother_during_labour_v0.14_FORMULARIS | Executable draft | 4 | 4 | 0 | 0 | 14 |
| PO_Attention_to_the_mother_during_labour_v0.16_FORMULARIS | Executable draft | 21 | 15 | 6 | 0 | 80 |
| PO_Attention_to_the_mother_during_labour_v0.17_FORMULARIS | Executable draft | 24 | 22 | 2 | 0 | 74 |
| PO_Attention_to_the_mother_during_labour_v0.18_FORMULARIS | Exact OPT not found | 7 | 0 | 1 | 6 | 0 |
| PO_Attention_to_the_mother_during_labour_v0.19_FORMULARIS | Executable draft | 32 | 21 | 11 | 0 | 43 |
| PO_Attention_to_the_mother_during_the_labour_v0.3 | Executable draft | 7 | 7 | 0 | 0 | 43 |
| PO_Care_of_newborn_and_fetus_1-n_during_childbirth_v0.10_FORMULARIS | Executable draft | 1 | 1 | 0 | 0 | 9 |
| PO_Care_of_newborn_and_fetus_1-n_during_childbirth_v0.11_FORMULARIS | Executable draft | 32 | 32 | 0 | 0 | 156 |
| PO_Care_of_newborn_and_fetus_1-n_during_childbirth_v0.12_FORMULARIS | Exact OPT not found | 15 | 0 | 1 | 14 | 0 |
| PO_Care_of_newborn_and_fetus_1-n_during_childbirth_v0.13_FORMULARIS | Executable draft | 32 | 21 | 11 | 0 | 120 |
| PO_Care_of_newborn_and_fetus_1-n_during_childbirth_v0.5_FORMULARIS | Exact OPT not found | 17 | 0 | 0 | 17 | 0 |
| PO_Care_of_newborn_and_fetus_1-n_during_childbirth_v0.7_FORMULARIS | Executable draft | 18 | 18 | 0 | 0 | 106 |
| PO_Care_of_newborn_and_fetus_1-n_during_childbirth_v0.8_FORMULARIS | Executable draft | 7 | 7 | 0 | 0 | 48 |
| PO_Care_of_newborn_and_fetus_1-n_during_childbirth_v0.9_FORMULARIS | Executable draft | 32 | 32 | 0 | 0 | 151 |
| PO_Foetus_pregnancy_follow_up_v0.12_FORMULARIS | Executable draft | 9 | 9 | 0 | 0 | 23 |
| PO_Foetus_pregnancy_follow_up_v0.13_FORMULARIS | Executable draft | 15 | 15 | 0 | 0 | 51 |
| PO_Foetus_pregnancy_follow_up_v0.14_FORMULARIS | Executable draft | 31 | 28 | 3 | 0 | 71 |
| PO_Foetus_pregnancy_follow_up_v0.15_FORMULARIS | Choose OPT definition | 32 | 0 | 0 | 32 | 0 |
| PO_Foetus_pregnancy_follow_up_v0.8_FORMULARIS | Executable draft | 32 | 32 | 0 | 0 | 141 |
| PO_Mothers_Puerperium_v0.12_FORMULARIS | Executable draft | 6 | 6 | 0 | 0 | 32 |
| PO_Mothers_Puerperium_v0.15_FORMULARIS | Executable draft | 32 | 32 | 0 | 0 | 174 |
| PO_Mothers_Puerperium_v0.16_FORMULARIS | Executable draft | 32 | 32 | 0 | 0 | 282 |
| PO_Mothers_Puerperium_v0.17_FORMULARIS | Executable draft | 27 | 26 | 1 | 0 | 177 |
| PO_Mothers_Puerperium_v0.18_FORMULARIS | Executable draft | 32 | 31 | 1 | 0 | 109 |
| PO_Mothers_Puerperium_v0.19_FORMULARIS | Exact OPT not found | 32 | 0 | 0 | 32 | 0 |
| PO_Mothers_Puerperium_v0.20_FORMULARIS | Exact OPT not found | 1 | 0 | 1 | 0 | 0 |
| PO_Mothers_Puerperium_v0.21_FORMULARIS | Executable draft | 32 | 27 | 5 | 0 | 41 |
| PO_Mothers_Puerperium_v0.4 | Executable draft | 20 | 15 | 5 | 0 | 684 |
| PO_Mothers_Puerperium_v0.9_FORMULARIS | Executable draft | 4 | 4 | 0 | 0 | 139 |
| PO_Newborn_Puerperium_v0.11_FORMULARIS | Executable draft | 2 | 0 | 2 | 0 | 0 |
| PO_Newborn_Puerperium_v0.13_FORMULARIS | Executable draft | 2 | 0 | 2 | 0 | 0 |
| PO_Newborn_Puerperium_v0.15_FORMULARIS | Executable draft | 2 | 1 | 1 | 0 | 12 |
| PO_Newborn_Puerperium_v0.16_FORMULARIS | Executable draft | 10 | 1 | 9 | 0 | 0 |
| PO_Newborn_Puerperium_v0.18_FORMULARIS | Executable draft | 3 | 3 | 0 | 0 | 6 |
| PO_Newborn_Puerperium_v0.19_FORMULARIS | Executable draft | 4 | 4 | 0 | 0 | 12 |
| PO_Newborn_Puerperium_v0.20_FORMULARIS | Executable draft | 32 | 31 | 1 | 0 | 59 |
| PO_Newborn_Puerperium_v0.21_FORMULARIS | Exact OPT not found | 19 | 0 | 1 | 18 | 0 |
| PO_Newborn_Puerperium_v0.22_FORMULARIS | Exact OPT not found | 32 | 0 | 0 | 32 | 0 |
| PO_Newborn_Puerperium_v0.23_FORMULARIS | Executable draft | 32 | 9 | 23 | 0 | 0 |
| PO_Obstetric_process_v0.4_FORMULARIS | Executable draft | 32 | 32 | 0 | 0 | 54 |
| PO_Obstetric_process_v0.6_FORMULARIS | Executable draft | 27 | 25 | 2 | 0 | 46 |
| PO_Obstetric_process_v0.7_FORMULARIS | Executable draft | 32 | 32 | 0 | 0 | 44 |
| PO_Obstetric_process_v0.8_FORMULARIS | Choose OPT definition | 32 | 0 | 0 | 32 | 0 |
| PO_Pregnancy_End_v0.10_FORMULARIS | Executable draft | 32 | 19 | 13 | 0 | 15 |
| PO_Pregnancy_End_v0.5_FORMULARIS | Executable draft | 32 | 32 | 0 | 0 | 163 |
| PO_Pregnancy_End_v0.6_FORMULARIS | Executable draft | 4 | 4 | 0 | 0 | 8 |
| PO_Pregnancy_End_v0.7_FORMULARIS | Executable draft | 3 | 3 | 0 | 0 | 5 |
| PO_Pregnancy_End_v0.8_FORMULARIS | Executable draft | 11 | 8 | 3 | 0 | 13 |
| PO_Pregnancy_End_v0.9_FORMULARIS | Executable draft | 14 | 13 | 1 | 0 | 13 |
| PO_Pregnancy_onset_and mother_follow_up_v.0.10_FORMULARIS | Executable draft | 3 | 3 | 0 | 0 | 153 |
| PO_Pregnancy_onset_and mother_follow_up_v.0.11_FORMULARIS | Executable draft | 32 | 23 | 9 | 0 | 143 |
| PO_Pregnancy_onset_and mother_follow_up_v.0.12_FORMULARIS | Executable draft | 32 | 32 | 0 | 0 | 83 |
| PO_Pregnancy_onset_and mother_follow_up_v.0.13_FORMULARIS | Executable draft | 32 | 32 | 0 | 0 | 52 |
| PO_Pregnancy_onset_and mother_follow_up_v.0.15_FORMULARIS | Exact OPT not found | 32 | 0 | 1 | 31 | 0 |
| PO_Pregnancy_onset_and mother_follow_up_v.0.16_FORMULARIS | Executable draft | 32 | 32 | 0 | 0 | 114 |
| PO_Pregnancy_onset_and mother_follow_up_v.0.1_FORMULARIS | Executable draft | 32 | 32 | 0 | 0 | 119 |
| PO_Pregnancy_onset_and mother_follow_up_v.0.2_FORMULARIS | Executable draft | 5 | 5 | 0 | 0 | 10 |
| PO_Pregnancy_onset_and mother_follow_up_v.0.3_FORMULARIS | Executable draft | 7 | 7 | 0 | 0 | 85 |
| PO_Pregnancy_onset_and mother_follow_up_v.0.4_FORMULARIS | Executable draft | 32 | 32 | 0 | 0 | 295 |
| PO_Pregnancy_onset_and mother_follow_up_v.0.5_FORMULARIS | Executable draft | 8 | 8 | 0 | 0 | 250 |
| PO_Pregnancy_onset_and mother_follow_up_v.0.6_FORMULARIS | Executable draft | 32 | 32 | 0 | 0 | 143 |
| PO_Pregnancy_onset_and mother_follow_up_v.0.8_FORMULARIS | Executable draft | 14 | 14 | 0 | 0 | 51 |
| PO_Pregnancy_onset_and mother_follow_up_v.0.9_FORMULARIS | Executable draft | 32 | 32 | 0 | 0 | 112 |
| PREDIMED_V2 | Exact OPT not found | 12 | 0 | 10 | 2 | 0 |
| PROBS_SalutMental.v0 | Exact OPT not found | 25 | 0 | 0 | 25 | 0 |
| PROM DTSQc | Exact OPT not found | 9 | 0 | 0 | 9 | 0 |
| PURE-4_v2 | Exact OPT not found | 32 | 0 | 28 | 4 | 0 |
| PVS_1 | Rule/compiler review | 32 | 0 | 16 | 16 | 0 |
| Pfeiffer | Exact OPT not found | 32 | 0 | 15 | 17 | 0 |
| Processes_v0.1 | Exact OPT not found | 32 | 0 | 0 | 32 | 0 |
| Protocol_rvd_bcn_v2 | Rule/compiler review | 5 | 0 | 5 | 0 | 0 |
| Protocol_rvd_bcn_v4 | Rule/compiler review | 32 | 0 | 27 | 5 | 0 |
| Pruebas Herramienta Formularios | Executable draft | 2 | 2 | 0 | 0 | 10 |
| Radiotherapy_Varian_v0.1 | Exact OPT not found | 32 | 0 | 0 | 32 | 0 |
| Radiotherapy_Varian_v0.4 | Exact OPT not found | 32 | 0 | 0 | 32 | 0 |
| Rankin_v1 | Rule/compiler review | 12 | 0 | 12 | 0 | 0 |
| Risc_suicidi | Exact OPT not found | 32 | 0 | 29 | 3 | 0 |
| Roland-Morris | Exact OPT not found | 2 | 0 | 2 | 0 | 0 |
| Roland-Morris_v2 | Choose OPT definition | 7 | 0 | 7 | 0 | 0 |
| SANDVIK_v1 | Rule/compiler review | 13 | 0 | 13 | 0 | 0 |
| SMAQ_v1 | Exact OPT not found | 3 | 0 | 3 | 0 | 0 |
| SOD_EO_v1 | Exact OPT not found | 16 | 0 | 0 | 16 | 0 |
| SPADI_v2 | Exact OPT not found | 6 | 0 | 6 | 0 | 0 |
| SRS_22_v1 | Exact OPT not found | 3 | 0 | 3 | 0 | 0 |
| SUMD_v1 | Choose OPT definition | 4 | 0 | 4 | 0 | 0 |
| SUMD_v2 | Choose OPT definition | 15 | 0 | 15 | 0 | 0 |
| SWEMWBS_7_v2 | Exact OPT not found | 27 | 0 | 9 | 18 | 0 |
| StomaQoL_v3 | Rule/compiler review | 9 | 0 | 9 | 0 | 0 |
| TABBY_V1 | Exact OPT not found | 14 | 0 | 14 | 0 | 0 |
| TAM_v1 | Rule/compiler review | 15 | 0 | 15 | 0 | 0 |
| TSO | Exact OPT not found | 27 | 0 | 15 | 12 | 0 |
| Tinetti_v1 | Choose OPT definition | 28 | 0 | 28 | 0 | 0 |
| VIG-express_v2 | Rule/compiler review | 32 | 0 | 16 | 16 | 0 |
| Visit_generic_v0.2 | Exact OPT not found | 32 | 0 | 0 | 32 | 0 |
| Visit_generic_v0.3 | Exact OPT not found | 32 | 0 | 0 | 32 | 0 |
| Visita_Ambulatoria_v0.1 | Executable draft | 32 | 29 | 3 | 0 | 45 |
| Visita_Ambulatoria_v0.2 | Exact OPT not found | 32 | 0 | 0 | 32 | 0 |
| Visita_Ambulatoria_v0.3 | Exact OPT not found | 32 | 0 | 0 | 32 | 0 |
| WEMWBS-7 preguntes | Exact OPT not found | 11 | 0 | 11 | 0 | 0 |
| WOMAC_v2 | Exact OPT not found | 6 | 0 | 5 | 1 | 0 |
| Wexner_v1 | Exact OPT not found | 6 | 0 | 6 | 0 | 0 |
| Whooley_v1 | Rule/compiler review | 32 | 0 | 26 | 6 | 0 |
| Yesavage-15 | Exact OPT not found | 2 | 0 | 2 | 0 | 0 |
| Yesavage-5 | Exact OPT not found | 7 | 0 | 7 | 0 | 0 |
| Zarit_v2 | Exact OPT not found | 9 | 0 | 9 | 0 | 0 |
| air_adverse_reaction_record_v0.0.99 | Exact OPT not found | 32 | 0 | 21 | 11 | 0 |
| air_adverse_reaction_record_v0.7.5 | Executable draft | 32 | 32 | 0 | 0 | 142 |
| air_adverse_reaction_record_v1 | Executable draft | 32 | 32 | 0 | 0 | 115 |
| air_known_allergies_v0.3 | Executable draft | 32 | 32 | 0 | 0 | 32 |
| air_known_allergies_v1 | Executable draft | 32 | 32 | 0 | 0 | 44 |
| audit_c_embaras_v1 | Rule/compiler review | 7 | 0 | 7 | 0 | 0 |
| audit_c_embaras_v2 | Choose OPT definition | 32 | 0 | 21 | 11 | 0 |
| audit_c_general_v1 | Rule/compiler review | 7 | 0 | 7 | 0 | 0 |
| audit_c_general_v2 | Choose OPT definition | 14 | 0 | 13 | 1 | 0 |
| autocontrol_insuf_cardiaca_v1 | Exact OPT not found | 32 | 0 | 14 | 18 | 0 |
| didp_v1 | Rule/compiler review | 7 | 0 | 7 | 0 | 0 |
| didp_v2 | Rule/compiler review | 9 | 0 | 9 | 0 | 0 |
| hc3_anatomical_pathology_test_result_v0.2 | Executable draft | 32 | 32 | 0 | 0 | 2 |
| hc3_clinical_course_v0.3 | Executable draft | 32 | 32 | 0 | 0 | 149 |
| hc3_clinical_variables_and_scales_v0.4 | Choose OPT definition | 32 | 0 | 0 | 32 | 0 |
| hc3_diagnosis_list_v0.3 | Executable draft | 32 | 32 | 0 | 0 | 92 |
| hc3_imaging_test_result_v0.4 | Rule/compiler review | 32 | 0 | 0 | 32 | 0 |
| hc3_laboratory_alerts_v0.3 | Exact OPT not found | 4 | 0 | 0 | 4 | 0 |
| hc3_laboratory_v0.4 | Executable draft | 500 | 500 | 0 | 0 | 18889 |
| hc3_reports_v0.2 | Executable draft | 32 | 32 | 0 | 0 | 54 |
| hc3_spirometry_test_result_v0.10 | Rule/compiler review | 32 | 0 | 0 | 32 | 0 |
| hfs_v2 | Choose OPT definition | 6 | 0 | 6 | 0 | 0 |
| incont_anal_v1 | Exact OPT not found | 1 | 0 | 1 | 0 | 0 |
| incont_anal_v2 | Exact OPT not found | 8 | 0 | 8 | 0 | 0 |
| informe_amb_1_arquetip_OBS | Exact OPT not found | 32 | 0 | 32 | 0 | 0 |
| informe_amb_1_arquetip_OBS_v3 | Executable draft | 32 | 0 | 32 | 0 | 0 |
| inmunization_e2e_v0.1 | Executable draft | 32 | 32 | 0 | 0 | 109 |
| inmunization_e2e_v0.6 | Executable draft | 12 | 6 | 6 | 0 | 26 |
| inmunization_e2e_v0.7 | Executable draft | 32 | 32 | 0 | 0 | 156 |
| inmunization_e2e_v1 | Exact OPT not found | 32 | 0 | 0 | 32 | 0 |
| inmunization_e2e_v2 | Exact OPT not found | 32 | 0 | 0 | 32 | 0 |
| inmunization_prof_v1 | Exact OPT not found | 32 | 0 | 0 | 32 | 0 |
| mMRC_v1 | Exact OPT not found | 5 | 0 | 5 | 0 | 0 |
| minnesota_v1 | Exact OPT not found | 16 | 0 | 16 | 0 | 0 |
| prova probs_onset_pro | Exact OPT not found | 7 | 0 | 0 | 7 | 0 |
| rcd_testing_basic | Exact OPT not found | 32 | 0 | 0 | 32 | 0 |
| rorcat_diagnosis | Exact OPT not found | 32 | 0 | 0 | 32 | 0 |
| rorcat_followup | Exact OPT not found | 32 | 0 | 0 | 32 | 0 |
| rorcat_radiotherapy | Exact OPT not found | 32 | 0 | 3 | 29 | 0 |
| test_vitals.en.v0 | Exact OPT not found | 1 | 0 | 0 | 1 | 0 |
| who_5_v1 | Rule/compiler review | 9 | 0 | 9 | 0 | 0 |

## Validation of the delivery

- 53 selected unit and strategy-contract tests passed, including the new tests for
  internal template IDs, conflicting exports, metadata-only duplicates and safe ZIP/XML handling.
- The reusable catalog command independently reproduced the 73 / 33 / 19 / 136
  outcome counts, with no OPT input parsing errors.
- All 27,155 accepted fact IDs are unique in this sample. The decoder revision
  matched the earlier run, and source version checks detected no changes.
- The offline integration walkthrough passed paired-measurement, retry, prospective
  activation, historical revision, deselection, unit conversion and retention checks.
- Browser checks passed composition/fact pagination, rejection versus zero, missing-rule
  explanations, reset and mobile layout at 390 px, with no JavaScript errors.

No source data, target projections or Healthcare Data Lab activations were changed.
