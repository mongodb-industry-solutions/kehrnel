# fhir-gen CLI command reference — FHIR R4

Practical commands for generating **interlinked, terminology-aware** FHIR **R4** synthetic data, including the R4-only **US Core** profile pack. This is the R4 counterpart of [CLI_COMMANDS.md](CLI_COMMANDS.md), which documents the same CLI as it behaves on R5.

**R4 is opt-in.** The default release is `R5` (`fhir_gen/cli/main.py:100`), so *every* command on this page passes `--schema-version R4`. Omit it and you get R5 output with R5 field shapes.

**Prerequisites**

```powershell
# From repo root (Windows PowerShell)
python -m venv .venv
.\.venv\Scripts\Activate.ps1
pip install -e ".[dev]"
Copy-Item .env.example .env
```

Ensure MongoDB is running when using `--save` (default). Use `--no-save` with `--output` or stdout for JSON only — every read-only example below carries `--no-save`.

---

## Table of contents

1. [Global options](#global-options-prefix-every-command)
2. [Selecting R4](#selecting-r4---schema-version)
3. [Discovery & inspection](#discovery--inspection)
4. [Resource inventory (R4)](#resource-inventory-r4)
5. [US Core profile pack (R4 only)](#us-core-profile-pack-r4-only)
6. [What differs on R4](#what-differs-on-r4)
7. [R4-only resource types](#r4-only-resource-types)
8. [Generation scenarios](#generation-scenarios)
9. [Healthcare workflow scenarios](#healthcare-workflow-scenarios)
10. [Industrial & enterprise scenarios](#industrial--enterprise-scenarios)
11. [Single-resource generation](#single-resource-generation-generate)
12. [Multi-resource bundles](#multi-resource-bundles-generate-many)
13. [MongoDB operations](#mongodb-operations)
14. [Reproducible regression datasets](#reproducible-regression-datasets)
15. [Quick troubleshooting](#quick-troubleshooting)
16. [Development & test commands](#development--test-commands)
17. [See also](#see-also)

---

## Global options (prefix every command)

All six options below are declared on the **`cli` group**, not on the subcommands (`fhir_gen/cli/main.py:95-131`). Click therefore binds them **before** the subcommand token:

```
fhir-gen --schema-version R4 [--profile-pack us-core] <subcommand> [subcommand options]
```

`fhir-gen generate Patient --schema-version R4` is **not** a valid form — Click rejects the option because `generate` does not declare it.

| Option | Env variable | Purpose |
|--------|----------------|---------|
| `--seed N` | `FHIR_GEN_SEED` (settings-level, not a Click `envvar`) | Reproducible IDs, codes, and references |
| `--schema-version {R4,R5,R6}` | `FHIR_GEN_SCHEMA_VERSION` | FHIR release for JSON Schema (**default: R5** — pass `R4` explicitly) |
| `--schema-path PATH` | *(none declared)* | **Advanced**, `hidden=True` — overrides the bundled schema file and ignores `--schema-version` |
| `--mongo-uri URI` | `FHIR_GEN_MONGODB_URI` | MongoDB connection |
| `--db NAME` | `FHIR_GEN_MONGODB_DB` | Database name |
| `--profile-pack us-core` | `FHIR_GEN_PROFILE_PACK` | Apply the US Core profile pack — **valid only with `--schema-version R4`** |

`--seed`, `--schema-version` and `--profile-pack` take their env-var values from different layers: `--schema-version`, `--mongo-uri`, `--db` and `--profile-pack` declare `envvar=` on the Click option itself (`fhir_gen/cli/main.py:101`, `:115`, `:121`, `:127`), whereas `FHIR_GEN_SEED` is read by the pydantic settings object via its `FHIR_GEN_` prefix (`fhir_gen/config.py:19`, `.env.example:6`). `--schema-path` declares no env var at all.

**PowerShell tips**

- Use **backtick** `` ` `` for line continuation, not `\`.
- Prefer **`--count Type=N`** over JSON for `--counts` (PowerShell strips JSON quotes).
- Brace form also works: `--counts '{Patient:10,Encounter:20}'`.

**Bash tips**

- Line continuation with `\`.
- JSON counts: `--counts '{"Patient":10,"Encounter":20}'`.

### `generate` command options

These are release-independent — the same options apply on R4, R5 and R6 (`fhir_gen/cli/main.py:188-223`).

| Option | Short | Purpose |
|--------|-------|---------|
| `--count N` | `-n` | Number of resources (default 1) |
| `--save` / `--no-save` | | MongoDB persist (**default: save**) |
| `--output PATH` | | Write JSON to a file; use `--output -` for stdout |
| `--pretty` / `--no-pretty` | | Pretty-print JSON (default: pretty) |
| `--with-deps` / `--no-deps` | | Auto-generate dependencies (default: on) |
| `--variants` / `--no-variants` | | Schema polymorphic variants only |
| `--scenario ID` | | One named or `poly_*` scenario |
| `--scenarios` / `--no-scenarios` | | All scenarios for the type (named + poly) |
| `--scenarios-named-only` | | With `--scenarios`: hand-crafted lifecycle only |

There is **no** `-o` short flag — always use **`--output`**.

### `generate-many` command options

| Option | Purpose |
|--------|---------|
| `--counts` | Count map: JSON `{"Patient":10}` or `Patient=10,Encounter=20` |
| `--count Type=N` | Per-type count, **repeatable** — preferred in PowerShell |
| `--save` / `--no-save` | MongoDB persist (**default: save**) |
| `--output-dir DIR` | Directory for per-type JSON files |

Note the difference from `generate`: on `generate`, `--count` is `-n/--count N` (an integer); on `generate-many` it is a repeatable `Type=N` pair (`fhir_gen/cli/main.py:190` vs `:329-334`).

### All 11 commands at a glance

| Command | Purpose | Minimal R4 example |
|---------|---------|--------------------|
| `cli` (the group) | Carries the six global options above | `fhir-gen --schema-version R4 --help` |
| `version` | Show package version | `fhir-gen --schema-version R4 version` |
| `generate` | Generate one resource type | `fhir-gen --schema-version R4 generate Patient -n 1 --no-save` |
| `generate-many` | Generate several types in dependency order | `fhir-gen --schema-version R4 generate-many Patient Encounter --no-save` |
| `list-resources` | List the loaded release's resource types | `fhir-gen --schema-version R4 list-resources` |
| `list-scenarios` | Named + polymorphic scenario catalogs | `fhir-gen --schema-version R4 list-scenarios --all-types` |
| `list-poly-groups` | Raw schema choice groups | `fhir-gen --schema-version R4 list-poly-groups Observation` |
| `schema-info` | Fields, required set, poly groups for one type | `fhir-gen --schema-version R4 schema-info Patient` |
| `db-stats` | Counts per collection in MongoDB | `fhir-gen --schema-version R4 db-stats` |
| `clear` | Delete resources from MongoDB | `fhir-gen --schema-version R4 clear Patient --yes` |
| `search` | Query saved resources in MongoDB | `fhir-gen --schema-version R4 search Observation --limit 5` |

---

## Selecting R4 (`--schema-version`)

The CLI accepts exactly three values — `R4`, `R5`, `R6` — and matches them
**case-insensitively**. The option is declared as
`click.Choice(list(supported_schema_versions()), case_sensitive=False)`
(`fhir_gen/cli/main.py:97-104`), and `supported_schema_versions()` returns
`("R4", "R5", "R6")` (`fhir_gen/schema/versions.py:63-64`).

| Accepted on the CLI | Notes |
|---------------------|-------|
| `R4` | Canonical form used throughout this document |
| `r4` | Same release — the choice is case-insensitive |

```powershell
fhir-gen --schema-version R4 version
fhir-gen --schema-version r4 list-resources
```

> **`4`, `V4` and `FHIR4` are *not* accepted by the CLI.** A wider alias table does exist —
> `_VERSION_ALIASES` maps `4`, `V4` and `FHIR4` to `R4` (`fhir_gen/schema/versions.py:9-22`) — but
> it is **library-only and unreachable through the CLI**: `click.Choice` validates the raw token
> *before* `normalize_schema_version` ever runs (`fhir_gen/cli/main.py:97-104`), so Click rejects
> the token first. Those aliases apply only to Python callers invoking
> `resolve_schema_path(schema_version=...)` directly. Verified at this revision:
>
> ```text
> Error: Invalid value for '--schema-version': '4' is not one of 'r4', 'r5', 'r6'.
> ```
>
> `V4` and `FHIR4` fail the same way, each exiting with status 2.

Persistent selection via environment variable:

```powershell
$env:FHIR_GEN_SCHEMA_VERSION = "R4"
fhir-gen list-resources
```

The selected release resolves to a bundled schema file — R4 is `fhir_gen/schema/fhir.schema.v4.json` (`fhir_gen/config.py:8-10`) — and the registry is reloaded once per invocation (`fhir_gen/cli/main.py:151-163`). **Consequence:** the active resource-type universe, the poly-group inventory and the scenario counts are all properties of the selected release, so every count on this page differs from the R5 doc's.

`--schema-path` is an advanced, hidden override that wins over `--schema-version` (`fhir_gen/schema/versions.py:41-59`); a file whose name contains `v4` is treated as R4 (`fhir_gen/config.py:61-62`).

---

## Discovery & inspection

```powershell
fhir-gen --schema-version R4 version
fhir-gen --schema-version R4 list-resources
fhir-gen --schema-version R4 list-scenarios --all-types
fhir-gen --schema-version R4 list-scenarios Patient
fhir-gen --schema-version R4 list-scenarios Observation
fhir-gen --schema-version R4 list-poly-groups
fhir-gen --schema-version R4 list-poly-groups Condition
fhir-gen --schema-version R4 schema-info Observation
fhir-gen --schema-version R4 schema-info Patient
fhir-gen --schema-version R4 schema-info Claim
fhir-gen --schema-version R4 schema-info MedicationRequest
```

`list-resources` prints `Available resources (N total)` straight from the loaded schema (`fhir_gen/cli/main.py:384`), so it is always the authoritative answer for the release you selected.

---

## Resource inventory (R4)

| Figure | R4 value | How to re-derive it |
|--------|----------|---------------------|
| Resource types in the R4 schema | **146** | `fhir-gen --schema-version R4 list-resources` |
| Types shipped in `MQL_SHIPPED_RESOURCES` | **97** | `python -c "from fhir_gen.resolvers.dependency import MQL_SHIPPED_RESOURCES as R; print(len(R))"` |
| Types with a terminology-aware enricher | **85** | `python -c "from fhir_gen.generators.resources import ENRICHERS as E; print(len(E))"` |
| Shipped types with **no** enricher (schema-only output) | **13** | set difference of the two lists above |
| R4 resource types with polymorphic choice groups | **52** | `fhir-gen --schema-version R4 list-poly-groups` |
| Observation scenarios on R4 (named + poly) | **14** | `fhir-gen --schema-version R4 list-scenarios Observation` |

The shipped and enricher figures are release-independent (they are Python constants), but which of them you can actually generate depends on the release — see the next subsection.

```powershell
# Re-derive the shipped / enricher / gap figures in one line
python -c "from fhir_gen.resolvers.dependency import MQL_SHIPPED_RESOURCES as M; from fhir_gen.generators.resources import ENRICHERS as E; print(len(M), len(E), sorted(set(M)-set(E)))"

fhir-gen --schema-version R4 list-resources
```

The 13 shipped types without an enricher — `AppointmentResponse`, `CommunicationRequest`, `DeviceUseStatement`, `DocumentManifest`, `EncounterHistory`, `GuidanceResponse`, `ImagingSelection`, `ImmunizationEvaluation`, `List`, `Media`, `MolecularSequence`, `RequestGroup`, `SubscriptionStatus` — generate as valid FHIR **where the type exists in R4**, getting schema fill without the clinical enricher layer. Three of the 13 are the exception: `EncounterHistory`, `ImagingSelection` and `SubscriptionStatus` are absent from the R4 schema entirely (see the next subsection) and do not generate on R4 at all. The other 10 do. The gap of 13 is a release-independent Python-constant difference, not an R4 fact — which is why it does not line up with the R4-absent set below.

### Shipped but absent from the R4 schema

This subsection has no counterpart in the R5 doc, and it is the single most common way an R5 command fails on R4. Eight types are in the shipped set but **do not exist in FHIR R4**:

`DeviceDispense`, `DeviceUsage`, `EncounterHistory`, `GenomicStudy`, `ImagingSelection`, `NutritionIntake`, `RequestOrchestration`, `SubscriptionStatus`

Naming any of them in an R4 command is an error, not a silent no-op. **No example on this page is
written with one of these eight type names** — by design, so that every fenced command here is
copy-pasteable on R4. To see the failure, pass one of the eight names above to
`fhir-gen --schema-version R4 generate <Type> -n 1 --no-save`; the output is:

```text
Unknown resource: <Type>
Did you mean: <up to five same-prefix R4 types>
```

For `DeviceUsage` the suggestion list is `Device, DeviceDefinition, DeviceMetric, DeviceRequest, DeviceUseStatement`. The command exits **non-zero** (verified: exit code 1) and generates nothing (`fhir_gen/cli/main.py:247-255`). The `Did you mean:` list holds up to five types from the loaded schema sharing the first three letters of the name you typed — which is why it suggests the R4 spelling `DeviceUseStatement`.

R4 replacements for the eight absent types, where one exists:

| Absent on R4 | Use instead on R4 | Does the meaning change? |
|--------------|-------------------|--------------------------|
| `DeviceUsage` | `DeviceUseStatement` | No — same concept, R4 name (shipped, but **no enricher**: schema-only) |
| `DeviceDispense` | *(none)* | Yes — omit the entry; R4 has no device-dispensing resource |
| `NutritionIntake` | *(none)* | Yes — omit; use `NutritionOrder` for the ordering half only |
| `RequestOrchestration` | `RequestGroup` | No — same concept, R4 name (shipped, **no enricher**) |
| `GenomicStudy` | *(none)* | Yes — omit; `MolecularSequence` exists in R4 but models sequences, not studies |
| `EncounterHistory` | *(none)* | Yes — omit; R4 keeps status history inside `Encounter.statusHistory` |
| `ImagingSelection` | *(none)* | Yes — omit; `ImagingStudy` is present but is not a selection |
| `SubscriptionStatus` | *(none)* | Yes — omit; R4 has `Subscription` but no separate status resource |

Every bundle in this document has already been filtered against the R4 schema on this basis, and each substitution is called out where it changes what the bundle demonstrates.

---

## US Core profile pack (R4 only)

`--profile-pack us-core` is the reason an R4 page exists. It stamps `meta.profile` — and, for two resource types, US Core extensions — onto generated resources.

| Pack property | Value | Source |
|---------------|-------|--------|
| IG name | `hl7.fhir.us.core` | `fhir_gen/profiles/registry.py:24` |
| IG version | `9.0.0` | `fhir_gen/profiles/registry.py:25` |
| Data standard | USCDI v6 | `fhir_gen/profiles/registry.py:22` |
| Required FHIR release | **R4 only** | `fhir_gen/profiles/registry.py:23` |
| Canonical base | `http://hl7.org/fhir/us/core/StructureDefinition` | `fhir_gen/profiles/registry.py:26` |
| Accepted flag values | `us-core` (the only choice) | `fhir_gen/cli/main.py:128` |

### The R4 gate

Combining the pack with any other release is a hard error, enforced at the CLI (`fhir_gen/cli/main.py:170-175`) and again inside the applicator (`fhir_gen/profiles/applicator.py:37-44`):

```powershell
fhir-gen --schema-version R5 --profile-pack us-core generate Patient -n 1 --no-save
```

```text
Error: --profile-pack 'us-core' requires --schema-version R4 (got R5). US Core v9.0.0 targets FHIR R4 only.
```

The correct form:

```powershell
fhir-gen --schema-version R4 --profile-pack us-core generate Patient -n 1 --no-save
```

### Scope: 27 profiled types, 2 of them stamped beyond `meta.profile`

**27** resource types have a US Core profile URL and a stamper (`fhir_gen/profiles/us_core/terminology.py:7-35`, `fhir_gen/profiles/us_core/stampers.py:69-89`). Of those 27, exactly **2** receive more than `meta.profile`:

| Type | What the pack adds |
|------|--------------------|
| `Patient` | `meta.profile` = `us-core-patient`, **plus** up to four probabilistic extensions (below) |
| `Observation` | `meta.profile` chosen by `category`: `laboratory` → `us-core-observation-lab`, `vital-signs` → `us-core-vital-signs`, otherwise `us-core-simple-observation` |

The remaining **25** get `meta.profile` **only** — no extensions, no field reshaping: `Practitioner`, `PractitionerRole`, `Organization`, `Location`, `Encounter`, `Condition`, `AllergyIntolerance`, `DiagnosticReport`, `Immunization`, `MedicationRequest`, `MedicationDispense`, `Medication`, `Procedure`, `DocumentReference`, `CarePlan`, `CareTeam`, `Device`, `Goal`, `ServiceRequest`, `Coverage`, `RelatedPerson`, `Specimen`, `FamilyMemberHistory`, `Provenance`, `QuestionnaireResponse`.

**There is no pack-wide guarantee.** Generating a type that has no profile succeeds and is simply left unstamped — the dispatch lookup returns nothing and generation continues (`fhir_gen/profiles/applicator.py:46-49`):

```powershell
# Claim has no US Core profile in this pack: valid R4 output, no meta.profile added
fhir-gen --schema-version R4 --profile-pack us-core generate Claim -n 1 --no-save
```

`meta.profile` is **appended and de-duplicated**, never replaced (`fhir_gen/profiles/us_core/stampers.py:17-27`), so an existing profile URL on the resource survives.

### Patient extensions are probabilistic

The four US Core Patient extensions are each added **by chance**, per resource, at these approximate rates (`fhir_gen/profiles/us_core/stampers.py:35-46`):

| Extension | Approximate rate | Payload shape |
|-----------|------------------|---------------|
| `us-core-race` | **~85 %** | nested `ombCategory` `valueCoding` + `text` `valueString` |
| `us-core-ethnicity` | **~80 %** | nested `ombCategory` `valueCoding` + `text` `valueString` |
| `us-core-birthsex` | **~90 %** | `valueCode` from `M` / `F` / `X` / `UNK` |
| `us-core-genderIdentity` | **~60 %** | `valueCodeableConcept` |

A given Patient may carry all four, some, or none. **Do not assume every Patient gets all four** — the flag's own help text is less precise than this table, naming only race, ethnicity and birthsex (`fhir_gen/cli/main.py:129`).

Verified live at **`--seed 42`** with `--no-save`, this exact command:

```powershell
fhir-gen --seed 42 --schema-version R4 --profile-pack us-core generate Patient -n 1 --no-save --output -
```

produced `meta.profile` plus **three** of the four extensions — race, ethnicity and genderIdentity. **`birthsex` did not appear at this seed**, which is exactly what a ~90 % probability permits:

```json
{
  "meta": {
    "profile": [
      "http://hl7.org/fhir/us/core/StructureDefinition/us-core-patient"
    ]
  },
  "extension": [
    {
      "url": "http://hl7.org/fhir/us/core/StructureDefinition/us-core-race",
      "extension": [
        { "url": "ombCategory",
          "valueCoding": { "system": "urn:oid:2.16.840.1.113883.6.238",
                           "code": "1002-5",
                           "display": "American Indian or Alaska Native" } },
        { "url": "text", "valueString": "American Indian or Alaska Native" }
      ]
    },
    {
      "url": "http://hl7.org/fhir/us/core/StructureDefinition/us-core-ethnicity",
      "extension": [
        { "url": "ombCategory",
          "valueCoding": { "system": "urn:oid:2.16.840.1.113883.6.238",
                           "code": "2135-2",
                           "display": "Hispanic or Latino" } },
        { "url": "text", "valueString": "Hispanic or Latino" }
      ]
    },
    {
      "url": "http://hl7.org/fhir/us/core/StructureDefinition/us-core-genderIdentity",
      "valueCodeableConcept": {
        "coding": [ { "system": "http://snomed.info/sct",
                      "code": "33791000087105",
                      "display": "Identifies as nonbinary gender" } ],
        "text": "Identifies as nonbinary gender"
      }
    }
  ]
}
```

To exercise the distribution rather than one draw, generate a cohort and count:

```powershell
fhir-gen --seed 42 --schema-version R4 --profile-pack us-core generate Patient -n 50 --no-save --output us-core-patients.json
```

Without the flag, `--schema-version R4` produces **plain FHIR R4** — no `meta.profile`, no US Core extensions (confirmed at `--seed 42`):

```powershell
fhir-gen --seed 42 --schema-version R4 generate Patient -n 1 --no-save --output -
```

### Profile-pack examples

```powershell
# Observation profile selection follows category
fhir-gen --seed 101 --schema-version R4 --profile-pack us-core generate Observation -n 5 --no-save --output us-core-obs.json

# A small profiled bundle
fhir-gen --seed 102 --schema-version R4 --profile-pack us-core generate-many Patient Encounter Condition Observation `
  --count Patient=5 --count Encounter=8 --count Condition=6 --count Observation=20 --no-save

# Persistent selection
$env:FHIR_GEN_PROFILE_PACK = "us-core"
$env:FHIR_GEN_SCHEMA_VERSION = "R4"
fhir-gen generate Patient -n 1 --no-save --output -
```

---

## What differs on R4

Eleven generator sites branch on the selected release. These are **all** of them — every
`settings.fhir_version` guard under `fhir_gen/generators/` at the current revision (ten spelled
`== "R4"`, plus row 9 which is spelled `!= "R4"` at
`fhir_gen/generators/resources/medication.py:59`). Fields outside this table are generated
identically on R4 and R5.

| # | Resource / field | R4 shape | R5+ shape | Guard |
|---|------------------|----------|-----------|-------|
| 1 | `Encounter.class` | single `Coding` | array of `CodeableConcept` | `fhir_gen/generators/resources/clinical.py:197-208` |
| 2 | `Encounter.participant[]` actor key | `individual` | `actor` | `fhir_gen/generators/resources/clinical.py:212` |
| 3 | `Encounter` period field | `period` | `actualPeriod` | `fhir_gen/generators/resources/clinical.py:221` |
| 4 | `AllergyIntolerance.type` | plain code — `"allergy"` / `"intolerance"` | `CodeableConcept` | `fhir_gen/generators/resources/clinical.py:352-358` |
| 5 | `Procedure` performed field | `performedDateTime` | `occurredDateTime` | `fhir_gen/generators/resources/clinical.py:408-409` |
| 6 | `Coverage.subscriberId` | plain string | array of `Identifier` | `fhir_gen/generators/resources/financial.py:33-39` |
| 7 | `Device` name | `deviceName[]`, `type` a plain code | `name[]` with `value` / `type` | `fhir_gen/generators/resources/specialized.py:113-129` |
| 8 | Medication reference on medication statements / requests | `medicationCodeableConcept` **or** `medicationReference` | `medication` as `CodeableReference` | `fhir_gen/generators/resources/medication.py:32-46` |
| 9 | `Medication.marketingAuthorizationHolder` | **omitted on R4** | Organization reference | `fhir_gen/generators/resources/medication.py:59-60` |
| 10 | `Appointment.serviceType[]` | `CodeableConcept` | `CodeableReference` | `fhir_gen/generators/resources/workflow.py:40-53` |
| 11 | `versionAlgorithm[x]` on canonical resources | **stripped on R4** | normalized / populated | `fhir_gen/generators/canonical_resource.py:154-162` |

Inspect any of them directly:

```powershell
fhir-gen --seed 42 --schema-version R4 generate Encounter -n 1 --no-save --output r4-encounter.json
fhir-gen --seed 42 --schema-version R4 generate MedicationRequest -n 1 --no-save --output r4-medreq.json
fhir-gen --seed 42 --schema-version R4 generate Appointment -n 1 --no-save --output r4-appointment.json
```

Because of rows 1–11, **the R5 doc's sample output is wrong for an R4 reader** even where the command itself is valid.

---

## R4-only resource types

Twenty types exist in R4 and **not** in R5, so they generate **only** under `--schema-version R4`:

`CatalogEntry`, `DeviceUseStatement`, `DocumentManifest`, `EffectEvidenceSynthesis`, `Media`, `MedicinalProduct`, `MedicinalProductAuthorization`, `MedicinalProductContraindication`, `MedicinalProductIndication`, `MedicinalProductIngredient`, `MedicinalProductInteraction`, `MedicinalProductManufactured`, `MedicinalProductPackaged`, `MedicinalProductPharmaceutical`, `MedicinalProductUndesirableEffect`, `RequestGroup`, `ResearchDefinition`, `ResearchElementDefinition`, `RiskEvidenceSynthesis`, `SubstanceSpecification`

Four of them are in the shipped set but have **no enricher**, so their output is valid FHIR built from the schema alone — no terminology-aware codes, statuses or references: `DeviceUseStatement`, `DocumentManifest`, `Media`, `RequestGroup`.

```powershell
# R4-only pharma regulatory types
fhir-gen --seed 4101 --schema-version R4 generate-many MedicinalProduct MedicinalProductAuthorization MedicinalProductIngredient `
  --count MedicinalProduct=5 --count MedicinalProductAuthorization=5 --count MedicinalProductIngredient=8 --no-save

# R4-only evidence/research types
fhir-gen --seed 4102 --schema-version R4 generate-many ResearchDefinition ResearchElementDefinition RiskEvidenceSynthesis EffectEvidenceSynthesis `
  --count ResearchDefinition=3 --count ResearchElementDefinition=3 --no-save

# Schema-only R4-only types (no enricher — expect plain schema fill)
fhir-gen --seed 4103 --schema-version R4 generate-many DeviceUseStatement DocumentManifest Media RequestGroup `
  --count DeviceUseStatement=4 --count Media=4 --no-save
```

Run any of these with `--schema-version R5` and you get `Unknown resource:` plus a non-zero exit.

---

## Generation scenarios

FHIR uses **choice groups** (only one branch allowed): `deceasedBoolean` *or* `deceasedDateTime`, `valueQuantity` *or* `valueString`, `onsetDateTime` *or* `onsetAge`. fhir-gen covers these in two layers.

| Layer | Mechanism | CLI | R4 count |
|-------|-----------|-----|----------|
| **Named lifecycle** | Hand-crafted enricher logic | `--scenario <id>` | 17 scenarios across 3 types (schema-independent) |
| **Schema polymorphic** | One document per schema choice | `--scenarios` / `--variants` | **52** R4 resource types, 222 variants |

Named catalogs are the same on every release — Patient 9, Practitioner 4, Person 4 (`fhir_gen/generators/scenarios.py:257`). The polymorphic layer is **not**: it is derived from the loaded schema, so always re-derive it for R4 rather than reading the R5 figures:

```powershell
fhir-gen --schema-version R4 list-scenarios --all-types
fhir-gen --schema-version R4 list-poly-groups
fhir-gen --schema-version R4 list-scenarios Observation
fhir-gen --schema-version R4 list-poly-groups FamilyMemberHistory
fhir-gen --schema-version R4 list-scenarios Patient --named-only
```

### Mutually exclusive modes

`--variants`, `--scenarios` and `--scenario <id>` select the generation mode and **cannot be combined** (`fhir_gen/cli/main.py:256-259`). Combining them raises:

```text
Use only one of: --variants, --scenarios, --scenario <id>
```

`--scenarios-named-only` is not a fourth mode — it is a modifier on `--scenarios` that suppresses the `poly_*` entries (`fhir_gen/cli/main.py:218-223`).

| Goal | Command |
|------|---------|
| All scenarios for a type (named + poly) | `fhir-gen --schema-version R4 generate Observation --scenarios --no-save` |
| Named lifecycle only (9 Patient, no poly ids) | `fhir-gen --schema-version R4 generate Patient --scenarios --scenarios-named-only --no-save` |
| One named scenario | `fhir-gen --schema-version R4 generate Patient --scenario deceased_datetime --no-save` |
| One poly variant by id | `fhir-gen --schema-version R4 generate Condition --scenario poly_onset_onsetAge --no-save` |
| Schema variants only | `fhir-gen --schema-version R4 generate Observation --variants --no-save` |
| Rotate scenarios in a batch | `fhir-gen --schema-version R4 generate Patient -n 27 --no-save` (cycles the catalog) |

### Patient named scenarios (all 9)

| Scenario ID | Fields populated | Notes |
|-------------|------------------|-------|
| `alive_active` | `active: true` | No `deceasedBoolean` / `deceasedDateTime` |
| `alive_inactive` | `active: false` | Living, inactive account |
| `deceased_boolean` | `deceasedBoolean: true`, `active: false` | Mutually exclusive with `deceasedDateTime` |
| `deceased_datetime` | `deceasedDateTime` (after `birthDate`), `active: false` | Death timestamp; no `deceasedBoolean` |
| `multiple_birth_boolean` | `multipleBirthBoolean: true` | |
| `multiple_birth_integer` | `multipleBirthInteger` (2–4) | Birth order |
| `with_photo` | `photo[]` | Attachment |
| `with_link` | `link[]` | Requires another Patient in session |
| `with_communication` | `communication[]` | Preferred language |

`Practitioner` and `Person` each have 4: `active`, `inactive`, `deceased_boolean`, `deceased_datetime`.

`fhir-gen --schema-version R4 generate Patient -n 1` uses **scenario index 0** (`alive_active`) only — it does **not** produce `deceasedDateTime`. Ask for it explicitly:

```powershell
fhir-gen --seed 42 --schema-version R4 generate Patient --scenario deceased_datetime --no-save --output r4-deceased-dt-patient.json
fhir-gen --seed 42 --schema-version R4 generate Patient --scenarios --no-save --output r4-all-patient-scenarios.json
```

### Schema polymorphic coverage on R4 (all 52 types)

Measured from the R4 schema; "Enriched?" means the type has a terminology-aware enricher.

| Resource | Groups | Variants | Enriched? |
|----------|--------|----------|-----------|
| Observation | 2 | 14 | Yes |
| FamilyMemberHistory | 5 | 13 | Yes |
| ServiceRequest | 6 | 13 | Yes |
| Procedure | 4 | 10 | Yes |
| Condition | 2 | 8 | Yes |
| DeviceRequest | 4 | 8 | Yes |
| MedicationRequest | 4 | 8 | Yes |
| ActivityDefinition | 3 | 7 | No |
| ChargeItem | 3 | 6 | Yes |
| Contract | 3 | 6 | Yes |
| MedicationAdministration | 3 | 6 | Yes |
| MedicationStatement | 3 | 6 | Yes |
| SupplyRequest | 3 | 6 | Yes |
| GuidanceResponse | 2 | 5 | No |
| AllergyIntolerance | 1 | 4 | Yes |
| ClinicalImpression | 2 | 4 | Yes |
| Communication | 2 | 4 | Yes |
| CommunicationRequest | 2 | 4 | No |
| ConceptMap | 2 | 4 | No |
| DeviceUseStatement | 2 | 4 | No |
| Goal | 2 | 4 | Yes |
| ImagingStudy | 2 | 4 | Yes |
| Immunization | 2 | 4 | Yes |
| ImmunizationEvaluation | 2 | 4 | No |
| MedicationDispense | 2 | 4 | Yes |
| Patient | 2 | 4 | Yes (also covered by **named** deceased scenarios) |
| RequestGroup | 2 | 4 | No |
| RiskAssessment | 2 | 4 | Yes |
| Task | 2 | 4 | Yes |
| Appointment | 1 | 2 | Yes |
| CarePlan | 1 | 2 | Yes |
| CareTeam | 1 | 2 | Yes |
| Consent | 1 | 2 | Yes |
| CoverageEligibilityRequest | 1 | 2 | Yes |
| CoverageEligibilityResponse | 1 | 2 | Yes |
| DetectedIssue | 1 | 2 | Yes |
| DeviceDefinition | 1 | 2 | No |
| DiagnosticReport | 1 | 2 | Yes |
| Encounter | 1 | 2 | Yes |
| EventDefinition | 1 | 2 | No |
| Library | 1 | 2 | No |
| Measure | 1 | 2 | Yes |
| Media | 1 | 2 | No |
| MessageDefinition | 1 | 2 | No |
| MessageHeader | 1 | 2 | No |
| NutritionOrder | 1 | 2 | Yes |
| PaymentReconciliation | 1 | 2 | Yes |
| PlanDefinition | 1 | 2 | No |
| Provenance | 1 | 2 | Yes |
| ResearchDefinition | 1 | 2 | No |
| ResearchElementDefinition | 1 | 2 | No |
| SupplyDelivery | 1 | 2 | Yes |

Note how this differs from R5: `Observation` has 14 variants on R4 rather than 18, and the table
includes the R4-only `DeviceUseStatement`, `Media`, `RequestGroup`, `ResearchDefinition` and
`ResearchElementDefinition` while excluding R5-only types.

```powershell
# Full Observation variant matrix on R4 (14 documents)
fhir-gen --seed 50 --schema-version R4 generate Observation --scenarios --no-save --output r4-observation-all-scenarios.json

# Condition onset/abatement matrix (8 documents on R4)
fhir-gen --seed 51 --schema-version R4 generate Condition --scenarios --no-save

# FamilyMemberHistory born/age/deceased variants (13 documents)
fhir-gen --seed 52 --schema-version R4 generate FamilyMemberHistory --scenarios --no-save
```

---

## Healthcare workflow scenarios

The numbering below matches the healthcare **1–21** blocks in [CLI_COMMANDS.md](CLI_COMMANDS.md) and the cross-references in [E2E_COMMANDS.md](E2E_COMMANDS.md), so an R4 reader can follow either page. Each bundle's type list has been filtered against the R4 schema; substitutions and omissions are noted per scenario.

All bundles here use `--no-save` so they are side-effect-free. Swap in `--save` (the default) once MongoDB is running and you want the data loaded.

### 1. Patient registration, MPI & person index

```powershell
fhir-gen --seed 2001 --schema-version R4 generate-many Patient Person RelatedPerson Organization `
  --count Patient=40 --count Person=10 --count RelatedPerson=35 --count Organization=4 --no-save

fhir-gen --seed 2002 --schema-version R4 generate Patient --scenario deceased_datetime -n 5 --no-save
```

### 2. Provider directory, roles & network

```powershell
fhir-gen --seed 2101 --schema-version R4 generate-many Organization Practitioner PractitionerRole OrganizationAffiliation Endpoint HealthcareService Location `
  --count Organization=6 --count Practitioner=20 --count PractitionerRole=25 `
  --count OrganizationAffiliation=12 --count Endpoint=4 --count HealthcareService=8 --no-save
```

### 3. Facility, location & care episodes

```powershell
fhir-gen --seed 2201 --schema-version R4 generate-many Organization Location EpisodeOfCare Account Patient `
  --count Organization=4 --count Location=10 --count Patient=30 `
  --count EpisodeOfCare=15 --count Account=20 --no-save
```

### 4. Scheduling & access management

```powershell
fhir-gen --seed 2301 --schema-version R4 generate-many Patient Practitioner Organization Location Schedule Slot Appointment Encounter `
  --count Patient=25 --count Schedule=5 --count Slot=100 --count Appointment=90 --count Encounter=85 --no-save
```

On R4, `Appointment.serviceType[]` is a `CodeableConcept` and `Encounter.class` a single `Coding` — deltas 10 and 1.

### 5. Encounters, ward board & visit documents

```powershell
fhir-gen --seed 2401 --schema-version R4 generate-many Patient Practitioner Encounter Composition DocumentReference Observation `
  --count Patient=20 --count Encounter=40 --count Composition=15 --count DocumentReference=20 --count Observation=80 --no-save
```

### 6. Problem list, allergies & clinical impressions

```powershell
fhir-gen --seed 2501 --schema-version R4 generate-many Patient Encounter Condition AllergyIntolerance ClinicalImpression FamilyMemberHistory BodyStructure `
  --count Patient=30 --count Condition=50 --count AllergyIntolerance=18 `
  --count ClinicalImpression=12 --count FamilyMemberHistory=10 --count BodyStructure=8 --no-save
```

`AllergyIntolerance.type` is a plain code on R4, not a `CodeableConcept` — delta 4.

### 7. Vitals, labs, imaging & specimens

```powershell
fhir-gen --seed 2601 --schema-version R4 generate-many Patient Encounter Observation DiagnosticReport ImagingStudy Specimen Procedure `
  --count Patient=25 --count Observation=200 --count DiagnosticReport=35 `
  --count ImagingStudy=15 --count Specimen=25 --count Procedure=20 --no-save

fhir-gen --seed 2602 --schema-version R4 generate Observation --scenarios --no-save --output r4-observation-poly-matrix.json
```

`Procedure` carries `performedDateTime` on R4 — delta 5.

### 8. Medication management (inpatient & outpatient)

```powershell
fhir-gen --seed 2701 --schema-version R4 generate-many Patient Practitioner Medication MedicationRequest MedicationAdministration MedicationDispense MedicationStatement DetectedIssue `
  --count Patient=30 --count MedicationRequest=60 --count MedicationAdministration=50 `
  --count MedicationDispense=35 --count MedicationStatement=40 --no-save
```

Expect `medicationCodeableConcept` / `medicationReference` rather than a `CodeableReference`, and no `Medication.marketingAuthorizationHolder` — deltas 8 and 9.

### 9. Orders, procedures & care coordination

```powershell
fhir-gen --seed 2801 --schema-version R4 generate-many Patient Practitioner Encounter ServiceRequest Procedure DeviceRequest RequestGroup CarePlan CareTeam Goal Task `
  --count Patient=25 --count ServiceRequest=30 --count Procedure=22 --count DeviceRequest=12 `
  --count RequestGroup=8 --count CarePlan=18 --count Task=35 --no-save
```

**Substitution:** the R5 bundle's `RequestOrchestration` is absent from R4; `RequestGroup` is its R4 predecessor and covers the same orchestration concept. It has no enricher, so those 8 documents are schema-only.

### 10. Devices, supplies & implants

```powershell
fhir-gen --seed 2901 --schema-version R4 generate-many Patient Organization Device DeviceUseStatement SupplyRequest SupplyDelivery BiologicallyDerivedProduct `
  --count Patient=20 --count Device=15 --count DeviceUseStatement=18 `
  --count SupplyRequest=10 --count SupplyDelivery=10 --count BiologicallyDerivedProduct=6 --no-save
```

**Substitution and omission:** `DeviceUsage` → `DeviceUseStatement` (same concept, R4 name, no enricher). `DeviceDispense` has **no R4 equivalent** and is dropped, so this bundle no longer demonstrates device dispensing — only device utilization. `Device` uses `deviceName[]` on R4 — delta 7.

### 11. Immunizations & public health

```powershell
fhir-gen --seed 3001 --schema-version R4 generate-many Patient Practitioner Location Appointment Immunization ImmunizationRecommendation Observation `
  --count Patient=50 --count Immunization=48 --count ImmunizationRecommendation=40 --no-save
```

### 12. Nutrition, vision & specialty orders

```powershell
fhir-gen --seed 3101 --schema-version R4 generate-many Patient Practitioner Encounter NutritionOrder VisionPrescription `
  --count Patient=20 --count NutritionOrder=12 --count VisionPrescription=10 --no-save
```

**Omission:** `NutritionIntake` does not exist in R4 and has no equivalent, so this bundle covers nutrition *ordering* only — the intake/consumption half is not representable on R4.

### 13. Eligibility, claims & revenue cycle

```powershell
fhir-gen --seed 3201 --schema-version R4 generate-many Patient Organization Practitioner Coverage CoverageEligibilityRequest CoverageEligibilityResponse Claim ClaimResponse ExplanationOfBenefit ChargeItem ChargeItemDefinition Invoice PaymentNotice PaymentReconciliation `
  --count Patient=25 --count Coverage=30 --count Claim=22 --count ExplanationOfBenefit=15 `
  --count ChargeItemDefinition=5 --count PaymentReconciliation=8 --no-save
```

`Coverage.subscriberId` is a plain string on R4 — delta 6.

### 14. Payer enrollment & plan catalog

```powershell
fhir-gen --seed 3301 --schema-version R4 generate-many Organization Patient Coverage EnrollmentRequest EnrollmentResponse InsurancePlan `
  --count Organization=4 --count Patient=20 --count EnrollmentRequest=12 --count InsurancePlan=6 --no-save
```

### 15. Quality reporting (eCQM / HEDIS-style)

```powershell
fhir-gen --seed 3401 --schema-version R4 generate-many Measure MeasureReport Patient Practitioner Organization `
  --count Measure=5 --count MeasureReport=30 --count Patient=25 --no-save
```

### 16. Research, genomics & safety

```powershell
fhir-gen --seed 3501 --schema-version R4 generate-many Organization ResearchStudy ResearchSubject Patient MolecularSequence AdverseEvent Group Condition `
  --count ResearchStudy=3 --count ResearchSubject=25 --count MolecularSequence=10 --count AdverseEvent=8 --no-save
```

**Substitution:** `GenomicStudy` is absent from R4. `MolecularSequence` is present and keeps a genomics resource in the bundle, but it models a *sequence*, not a study — the study-level grouping this scenario showed on R5 has no R4 counterpart. `MolecularSequence` has no enricher, so its output is schema-only.

### 17. Forms, PROs & patient-reported data

```powershell
fhir-gen --seed 3601 --schema-version R4 generate-many Questionnaire QuestionnaireResponse Patient Practitioner Encounter `
  --count Questionnaire=4 --count QuestionnaireResponse=30 --count Patient=20 --no-save
```

### 18. Privacy, consent, contracts & communications

```powershell
fhir-gen --seed 3701 --schema-version R4 generate-many Patient Organization Practitioner Consent Contract Communication Flag RiskAssessment `
  --count Patient=20 --count Consent=15 --count Contract=6 --count Communication=20 --no-save
```

### 19. Security audit & provenance

```powershell
fhir-gen --seed 3801 --schema-version R4 generate-many Patient Practitioner Organization Encounter AuditEvent Provenance Basic `
  --count Patient=15 --count AuditEvent=40 --count Provenance=25 --count Basic=10 --no-save
```

### 20. Full R4 shipped sandbox (one each)

The R5 doc's "all types, one each" bundle cannot be copied: it names `DeviceDispense`, `DeviceUsage`, `GenomicStudy`, `NutritionIntake` and `RequestOrchestration`, all absent from R4. The R4 list below replaces `DeviceUsage` → `DeviceUseStatement` and `RequestOrchestration` → `RequestGroup`, and drops the other three.

```powershell
fhir-gen --seed 4000 --schema-version R4 generate-many `
  Account AdverseEvent AllergyIntolerance Appointment AuditEvent Basic BiologicallyDerivedProduct BodyStructure `
  CarePlan CareTeam ChargeItem ChargeItemDefinition Claim ClaimResponse ClinicalImpression Communication Composition `
  Condition Consent Contract Coverage CoverageEligibilityRequest CoverageEligibilityResponse DetectedIssue Device `
  DeviceRequest DeviceUseStatement DiagnosticReport DocumentReference Encounter Endpoint EnrollmentRequest `
  EnrollmentResponse EpisodeOfCare ExplanationOfBenefit FamilyMemberHistory Flag Goal Group `
  HealthcareService Immunization ImmunizationRecommendation ImagingStudy InsurancePlan Invoice Location Measure `
  MeasureReport Medication MedicationAdministration MedicationDispense MedicationRequest MedicationStatement `
  NutritionOrder Observation Organization OrganizationAffiliation Patient PaymentNotice `
  PaymentReconciliation Person Practitioner PractitionerRole Procedure Provenance Questionnaire QuestionnaireResponse `
  RelatedPerson RequestGroup ResearchStudy ResearchSubject RiskAssessment Schedule ServiceRequest Slot `
  Specimen Substance SupplyDelivery SupplyRequest Task VisionPrescription `
  --no-save
```

Check what the loaded release actually offers before extending the list:

```powershell
fhir-gen --schema-version R4 list-resources
```

### 21. Regression dataset + QA export

```powershell
fhir-gen --seed 5000 --schema-version R4 --db fhir_qa_r4 generate-many Patient Encounter Observation Condition `
  --count Patient=10 --count Encounter=15 --count Observation=40 --count Condition=8 --no-save
```

Add `--save` to load `fhir_qa_r4`, then `fhir-gen --schema-version R4 --db fhir_qa_r4 db-stats`.

---

## Industrial & enterprise scenarios

Lettered **A–K** to match [CLI_COMMANDS.md](CLI_COMMANDS.md) and the [E2E_COMMANDS.md](E2E_COMMANDS.md) cross-references.

### A. Hospital operations & capacity

```powershell
fhir-gen --seed 6001 --schema-version R4 generate-many Organization Location Encounter Appointment Task Patient Practitioner `
  --count Encounter=80 --count Appointment=100 --count Task=50 --count Patient=60 --no-save
```

### B. Revenue cycle & patient accounting

```powershell
fhir-gen --seed 6101 --schema-version R4 generate-many Patient Organization Encounter ChargeItem Invoice Account Claim `
  --count ChargeItem=80 --count Invoice=15 --count Account=25 --count Claim=30 --no-save
```

### C. Payer: eligibility → claim → EOB

```powershell
fhir-gen --seed 6201 --schema-version R4 generate-many Patient Organization Coverage CoverageEligibilityRequest CoverageEligibilityResponse Claim ClaimResponse ExplanationOfBenefit PaymentNotice PaymentReconciliation `
  --count CoverageEligibilityRequest=15 --count CoverageEligibilityResponse=15 `
  --count ExplanationOfBenefit=12 --count PaymentReconciliation=10 --no-save
```

### D. Pharmacy & medication safety

```powershell
fhir-gen --seed 6301 --schema-version R4 generate-many Patient Medication MedicationRequest MedicationDispense DetectedIssue AdverseEvent `
  --count MedicationRequest=70 --count DetectedIssue=12 --count AdverseEvent=10 --no-save
```

R4-only extra: add the `MedicinalProduct*` family for regulatory/pharma modelling that has no R5 counterpart.

### E. Medical device lifecycle (manufacturer / HTM)

```powershell
fhir-gen --seed 6401 --schema-version R4 generate-many Organization Device DeviceRequest DeviceUseStatement Provenance Patient `
  --count Device=30 --count DeviceRequest=15 --count DeviceUseStatement=20 --count Provenance=15 --no-save
```

**Substitution and omission:** `DeviceUsage` → `DeviceUseStatement`; `DeviceDispense` dropped (no R4 equivalent), so the dispensing step of the lifecycle is not covered on R4.

### F. Supply chain & blood bank

```powershell
fhir-gen --seed 6501 --schema-version R4 generate-many Organization Practitioner SupplyRequest SupplyDelivery BiologicallyDerivedProduct Specimen Patient `
  --count SupplyRequest=12 --count SupplyDelivery=12 --count BiologicallyDerivedProduct=8 --no-save
```

### G. Clinical trials & RWE

```powershell
fhir-gen --seed 6601 --schema-version R4 generate-many Organization ResearchStudy ResearchSubject Patient AdverseEvent MolecularSequence Condition `
  --count ResearchStudy=2 --count ResearchSubject=40 --count MolecularSequence=12 --no-save
```

**Substitution:** `GenomicStudy` → `MolecularSequence` (see healthcare scenario 16 — sequence-level, not study-level; schema-only output). R4-only `ResearchDefinition` / `ResearchElementDefinition` can be added here.

### H. Quality & regulatory reporting

```powershell
fhir-gen --seed 6701 --schema-version R4 generate-many Measure MeasureReport AuditEvent Patient Organization `
  --count Measure=8 --count MeasureReport=50 --count AuditEvent=30 --no-save
```

### I. Interoperability hub (organizations & endpoints)

```powershell
fhir-gen --seed 6801 --schema-version R4 generate-many Organization OrganizationAffiliation Endpoint Provenance HealthcareService `
  --count OrganizationAffiliation=15 --count Endpoint=6 --count Provenance=20 --no-save
```

### J. Population health & cohort analytics

```powershell
fhir-gen --seed 6901 --schema-version R4 generate-many Patient Group Organization Observation Condition RiskAssessment ServiceRequest `
  --count Patient=120 --count Group=6 --count Observation=400 --count Condition=90 --count RiskAssessment=25 --no-save
```

### K. Load the R4 shipped set for search/index demos

Same filtered type list as healthcare scenario 20; add `--save` and a target database when you want it in MongoDB.

```powershell
fhir-gen --seed 7000 --schema-version R4 --db fhir_synthetic_r4 generate-many `
  Patient Encounter Observation Condition MedicationRequest Procedure Claim Coverage Device DeviceUseStatement `
  Organization Practitioner PractitionerRole Location Appointment Immunization DiagnosticReport Specimen `
  RequestGroup ServiceRequest Task CarePlan CareTeam Goal AuditEvent Provenance `
  --no-save
```

### US Core variant

Any bundle above becomes a US Core bundle by adding `--profile-pack us-core` **before** the subcommand — `Patient` and `Observation` gain their extensions and category-chosen profiles, the other 25 profiled types gain `meta.profile`, everything else is unstamped:

```powershell
fhir-gen --seed 7001 --schema-version R4 --profile-pack us-core generate-many Patient Encounter Condition Observation DiagnosticReport `
  --count Patient=20 --count Encounter=30 --count Condition=25 --count Observation=60 --count DiagnosticReport=15 --no-save
```

---

## Single-resource generation (`generate`)

Dependencies (e.g. `Patient` before `Encounter`) are created automatically unless `--no-deps` is set.

```powershell
# One resource to stdout
fhir-gen --seed 42 --schema-version R4 generate Patient -n 1 --no-save --output -

# A cohort to a file
fhir-gen --seed 43 --schema-version R4 generate Observation -n 25 --no-save --output r4-observations.json

# No dependency resources — just the requested type
fhir-gen --seed 44 --schema-version R4 generate Encounter -n 3 --no-deps --no-save

# Compact JSON
fhir-gen --seed 45 --schema-version R4 generate Condition -n 5 --no-pretty --no-save --output -

# US Core profiled
fhir-gen --seed 46 --schema-version R4 --profile-pack us-core generate Observation -n 5 --no-save --output -
```

`--no-save` and `--output -` both send JSON to stdout; with `--save` and no `--output`, only a count line is printed (`fhir_gen/cli/main.py:312-319`).

---

## Multi-resource bundles (`generate-many`)

Types are generated in dependency order. Counts come from `--count Type=N` (repeatable, preferred) or `--counts`.

```powershell
# Repeatable per-type counts — the PowerShell-friendly form
fhir-gen --seed 47 --schema-version R4 generate-many Patient Encounter Observation `
  --count Patient=10 --count Encounter=15 --count Observation=40 --no-save

# Brace form (PowerShell strips JSON quotes, so this is the safer map syntax)
fhir-gen --seed 48 --schema-version R4 generate-many Patient Encounter --counts '{Patient:5,Encounter:10}' --no-save

# JSON form (Bash)
fhir-gen --seed 48 --schema-version R4 generate-many Patient Encounter --counts '{"Patient":5,"Encounter":10}' --no-save

# Per-type JSON files
fhir-gen --seed 49 --schema-version R4 generate-many Patient Condition --count Patient=5 --count Condition=8 `
  --no-save --output-dir .\r4-bundle
```

With no counts at all, every named type gets 1 (`fhir_gen/cli/main.py:80-92`).

---

## MongoDB operations

After generation with `--save`, collections are named by resource type unless `FHIR_GEN_MONGODB_COLLECTION_PREFIX` is set. These commands read or mutate MongoDB and have no `--no-save` equivalent; keep R4 data in its own database so R4 and R5 shapes do not mix.

```powershell
# Counts per resource type
fhir-gen --schema-version R4 --db fhir_synthetic_r4 db-stats

# Patient / Observation / Condition lookups
fhir-gen --schema-version R4 --db fhir_synthetic_r4 search Patient --limit 10
fhir-gen --schema-version R4 --db fhir_synthetic_r4 search Observation --patient-id <patient-id> --code 8867-4 --limit 20
fhir-gen --schema-version R4 --db fhir_synthetic_r4 search Condition --patient-id <patient-id> --status active --limit 10
fhir-gen --schema-version R4 --db fhir_synthetic_r4 search Observation --limit 5 --no-pretty

# Drop one type, or everything fhir-gen manages in that database
fhir-gen --schema-version R4 --db fhir_synthetic_r4 clear Patient --yes
fhir-gen --schema-version R4 --db fhir_synthetic_r4 clear --yes
```

Use `db-stats` output to copy real `id` values into `search` commands.

---

## Reproducible regression datasets

Same seed + same release → same synthetic cohort. Pin **both**: changing `--schema-version` changes the field shapes (see [What differs on R4](#what-differs-on-r4)), so a seed alone does not pin the output.

```powershell
# Dataset A — ambulatory, plain R4
fhir-gen --seed 10001 --schema-version R4 --db fhir_r4_ambulatory generate-many Patient Encounter Observation `
  --count Patient=10 --count Encounter=15 --count Observation=40 --save

# Dataset B — inpatient meds, plain R4
fhir-gen --seed 10002 --schema-version R4 --db fhir_r4_inpatient generate-many Patient MedicationRequest MedicationAdministration `
  --count Patient=8 --count MedicationRequest=20 --count MedicationAdministration=15 --save

# Dataset C — US Core profiled cohort
fhir-gen --seed 10003 --schema-version R4 --profile-pack us-core --db fhir_r4_uscore generate-many Patient Observation Condition `
  --count Patient=12 --count Observation=40 --count Condition=10 --save
```

Dry-run any of them first by swapping `--save` for `--no-save`.

---

## Quick troubleshooting

| Symptom | Fix |
|---------|-----|
| Output has R5 field shapes (`actualPeriod`, `CodeableReference`) | You omitted `--schema-version R4`; the default is R5 |
| `Error: --profile-pack 'us-core' requires --schema-version R4 …` | Add `--schema-version R4`; the pack is R4-only |
| `no such option: --schema-version` | A global option was placed after the subcommand — put all six before it |
| `Unknown resource: DeviceUsage` (or `DeviceDispense`, `GenomicStudy`, …) | That type is not in R4 — see [Shipped but absent from the R4 schema](#shipped-but-absent-from-the-r4-schema) |
| `Unknown resource:` for a `MedicinalProduct*` type | You are on R5/R6 — those types are R4-only |
| `Use only one of: --variants, --scenarios, --scenario <id>` | Pick one generation mode; `--scenarios-named-only` modifies `--scenarios` |
| Patient has no `birthsex` extension under the pack | Expected — the extensions are probabilistic (~90 % for birthsex) |
| No `meta.profile` at all under the pack | That type is not one of the 27 profiled types; it is left unstamped by design |
| Counts differ from [CLI_COMMANDS.md](CLI_COMMANDS.md) | That page is R5; re-derive with `fhir-gen --schema-version R4 list-resources` |
| PowerShell `Missing expression after '--'` | Use one line or backtick `` ` ``, not `\` |
| `JSONDecodeError` on `--counts` | Use `--count Patient=10` or `{Patient:10,Encounter:20}` |
| Empty `db-stats` | Run with `--save`; check `FHIR_GEN_MONGODB_URI` / `--db` |
| No `deceasedDateTime` on Patient | Use `--scenario deceased_datetime` or `--scenarios`, not `-n 1` alone |
| `Unknown scenario` | Run `fhir-gen --schema-version R4 list-scenarios <Type>` for valid ids |

---

## Development & test commands

```powershell
pip install -e ".[dev]"

# Full suite (includes the coverage gate configured in pyproject.toml)
pytest tests/

# R4-specific suites
pytest tests/test_r4_generation.py -q --no-cov
pytest tests/test_schema_version.py -q --no-cov

ruff check fhir_gen tests
```

Targeted runs need `--no-cov` because `pyproject.toml` applies a package-wide coverage gate.

The healthcare 1–21 / industrial A–K E2E harnesses described in [E2E_COMMANDS.md](E2E_COMMANDS.md) and [E2E_COMBINED.md](E2E_COMBINED.md) were written against the R5 bundles. Whether they pass under `--schema-version R4` has **not** been verified here — several R5 bundle definitions name types absent from R4, so check before reusing those definitions for R4.

---

## See also

- [CLI_COMMANDS.md](CLI_COMMANDS.md) — the R5 counterpart of this page (default release; R5 field shapes and counts)
- [README.md](README.md) — install, architecture, environment variables
- [E2E_COMMANDS.md](E2E_COMMANDS.md) — pytest E2E for the healthcare 1–21 / industrial A–K bundles in this repo
- [E2E_COMBINED.md](E2E_COMBINED.md) — cross-repo runner (`scripts/run_cli_e2e.py`) with fhir-search-to-mql
- [fhir-search-to-mql CLI_COMMANDS.md](../fhir-search-to-mql/CLI_COMMANDS.md) — search/denormalize the generated data (that repo's R4 handling is not verified here)
- `.env.example` — MongoDB, seed, collection prefix, `FHIR_GEN_SCHEMA_VERSION`
