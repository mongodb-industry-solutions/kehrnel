# R4 & US Core CLI command reference

Complete `fhir-mql` command surface for **FHIR R4** and **FHIR R4 + US Core**: every
subcommand, every flag with its real per-subcommand scoping, and worked scenarios. All examples
assume an activated venv and `pip install -e ".[dev]"` from the repo root.

**Shell:** PowerShell on Windows; use `export VAR=value` instead of `$env:VAR` on bash, and a
trailing `\` instead of a backtick `` ` `` for line continuations.

> **Read this first.** R4 is **not** the default. Omitting `--fhir-version` loads the bundled
> **R5** configs. Every R4 example below carries `--fhir-version R4` explicitly, and every
> US Core example carries `--fhir-version R4 --profile us-core`. See
> [Selecting R4 vs R4 + US Core](#selecting-r4-vs-r4--us-core).

For the R5 reference see [CLI_COMMANDS.md](CLI_COMMANDS.md). This document covers R4 only and
does not restate R5 behaviour except where a contrast matters.

---

## Table of contents

1. [Install & verify](#install--verify)
2. [Selecting R4 vs R4 + US Core](#selecting-r4-vs-r4--us-core)
3. [Environment & connection](#environment--connection)
4. [Command and flag map](#command-and-flag-map)
5. [Which commands need MongoDB](#which-commands-need-mongodb)
6. [resources — inventory](#resources--inventory)
7. [convert — no database](#convert--no-database)
8. [search — convert and execute](#search--convert-and-execute)
9. [denormalize, indexes, reset, stats — bulk commands](#denormalize-indexes-reset-stats--bulk-commands)
10. [Compartment-scoped queries](#compartment-scoped-queries)
11. [US Core specifics](#us-core-specifics)
12. [Scenarios](#scenarios)
13. [Exit codes & output streams](#exit-codes--output-streams)
14. [Troubleshooting](#troubleshooting)
15. [Related documentation](#related-documentation)

---

## Install & verify

```powershell
python -m venv .venv
.\.venv\Scripts\Activate.ps1
pip install --upgrade pip
pip install -e ".[dev]"

# Top-level flags: --version and --help. Nothing else is attached to the bare command.
fhir-mql --version
fhir-mql --help

# Per-subcommand help — the authoritative flag list for that subcommand
fhir-mql resources --help
fhir-mql search --help
```

`fhir-mql --version` prints `fhir-mql` followed by the package version from `pyproject.toml`
(currently `1.2.1`). MongoDB support is an optional extra — install it with
`pip install -e ".[mongo]"` (or `pip install pymongo`) before using any database-backed
subcommand.

---

## Selecting R4 vs R4 + US Core

Config selection is driven by two flags that belong to **every** subcommand:
`--fhir-version {R4,R5,R6}` and `--profile us-core`. Neither has a value default — both default
to unset.

| Intent | Invocation | Config directories loaded |
|---|---|---|
| **Plain R4** | `--fhir-version R4` | `configs/r4/` |
| **R4 + US Core** | `--fhir-version R4 --profile us-core` | `configs/r4/`, then `configs/r4-us-core/` |
| R5 (explicit) | `--fhir-version R5` | `configs/r5/` |
| **R5 (implicit — the trap)** | *no `--fhir-version`* | `configs/r5/` |

### Omitting `--fhir-version` gives you R5, not R4

The flag's own default is unset, and when it is unset the loader falls through to the bundled
default directory, which is `configs/r5/`. There is no "R4 by default" and no environment
variable that changes this. If an R4 command is missing `--fhir-version R4`, it silently ran
against R5 configs:

```powershell
fhir-mql resources                      # 158 resources — R5 bundled configs
fhir-mql resources --fhir-version R4    # 146 resources — plain R4
```

### Layering for US Core: base first, overlay second

`--fhir-version R4 --profile us-core` loads `configs/r4/` **first** and
`configs/r4-us-core/` **second**. Layering is **later-directory-wins** per resource type, so for
each of the 27 resources that has an overlay, the US Core file fully **replaces** the base R4
file for that resource — it is not merged field-by-field. Each overlay is a complete standalone
config that restates the base content and adds the US Core extras, so nothing is lost by the
replacement. The other 119 R4 resources keep their base config untouched.

`us-core` is the **only** accepted value of `--profile`.

### `--profile us-core` requires `--fhir-version R4`

Passing `--profile us-core` with any version other than `R4` — **including omitting
`--fhir-version` entirely** — is an error. It does not fall back to an R5 + US Core run; it
exits without loading anything:

```powershell
fhir-mql resources --profile us-core                     # error
fhir-mql resources --fhir-version R5 --profile us-core   # error
```

Both print this message verbatim:

```
--profile us-core requires --fhir-version R4. US Core v9.0.0 targets FHIR R4 (4.0.1) only.
```

### `--config-dir` overrides version auto-selection entirely

Version/profile auto-selection only happens when **no** `--config-dir` is given. Pass
`--config-dir` and the `--fhir-version` / `--profile` directory selection is skipped — you are
responsible for naming every directory yourself, in layering order:

```powershell
# Equivalent to --fhir-version R4 --profile us-core, spelled out by hand
fhir-mql resources `
  --config-dir src/fhir_search_to_mql/configs/r4 `
  --config-dir src/fhir_search_to_mql/configs/r4-us-core

# Base R4 plus your own site overrides layered on top (last wins)
# ./site-configs must already exist — create it first (see Scenarios, scenario 9)
fhir-mql resources `
  --config-dir src/fhir_search_to_mql/configs/r4 `
  --config-dir ./site-configs
```

Every directory named must exist. A `--config-dir` that is not there exits **3** with
`configuration error: Configuration directory not found: …` — it is never silently skipped. An
existing but empty directory is fine and contributes no overrides.

### A note on `--fhir-version R6`

`R6` is an accepted choice and is advertised in `--help`, but **it does not work**. There is no
`configs/r6/` directory and no R6 branch in the resolution logic, so `--fhir-version R6`
silently loads the bundled **R5** configs. Do not use it expecting R6 behaviour; no example in
this document uses it.

---

## Environment & connection

```powershell
# Picked up by the database-backed subcommands when the matching flag is omitted
$env:MONGODB_URI = "mongodb://localhost:27017/"
$env:MONGODB_DB  = "fhir_synthetic"

# Shorthand used throughout this document
$URI = "mongodb://localhost:27017/"
$DB  = "fhir_synthetic"
```

Precedence for both connection settings is **flag → environment variable → built-in constant**:

| Setting | Flag | Environment variable | Built-in fallback |
|---|---|---|---|
| Connection URI | `--uri` | `MONGODB_URI` | `mongodb://localhost:27017/` |
| Database name | `--db` | `MONGODB_DB` | `fhir_synthetic` |

Collection names are derived as `--collection-prefix` + the resource type, with an empty prefix
by default — so `Patient` reads and writes the collection `Patient`, and
`--collection-prefix fhir_` makes it `fhir_Patient`. There is no environment variable for the
prefix.

**Docker MongoDB (local dev):**

```powershell
docker run -d --name mongo-fhir -p 27017:27017 mongo:7
```

---

## Command and flag map

There are exactly **seven** subcommands. Flags are **not** global: apart from `--version`, every
flag belongs to specific subparsers and must be written **after** the subcommand name.

| Subcommand | Purpose |
|---|---|
| `resources` | List configured resource types and their feature counts. |
| `convert` | Convert a FHIR search query to MQL. No database. |
| `search` | Convert a FHIR search query and execute it against MongoDB. |
| `denormalize` | Recompute and persist `_search` and `_compartments` fields. |
| `indexes` | Create the indexes declared in each resource's YAML config. |
| `reset` | Clear `_search` and `_compartments`, keeping the FHIR documents. |
| `stats` | Show document counts and denormalization coverage per resource. |

### Top-level flags

These attach to the bare `fhir-mql` command and take no subcommand.

| Flag | Behaviour |
|---|---|
| `--version` | Print `fhir-mql <version>` and exit. |
| `--help` | Print the command list and exit. |

`fhir-mql --version` is the only correct form. There is no `fhir-mql search --version`.

### Flags on all seven subcommands

| Flag | Values | Default |
|---|---|---|
| `--config-dir DIR` | path, **repeatable** (later dirs win) | unset → bundled `configs/r5/` |
| `--compartment-definitions-dir DIR` | path | unset → bundled definitions |
| `--fhir-version VERSION` | `R4` \| `R5` \| `R6` | unset → bundled `configs/r5/` |
| `--profile PROFILE` | `us-core` (requires `--fhir-version R4`) | unset |
| `--format {json,table}` | `json` \| `table` | `table` — **except `search`, which defaults to `json`** |

Note the `--config-dir` default: when the flag is omitted the loader resolves the **`r5/`
subdirectory** of the bundled configs, not the `configs/` parent directory. The parent is never
loaded as a config directory.

`--format` defaults to `table` on `resources`, `convert`, `denormalize`, `indexes`, `reset` and
`stats`. The `search` subparser overrides the shared default, so **`search` emits JSON unless
you pass `--format table`**. The default is only what argparse stores: `convert` never reads
`--format` and always prints JSON — see [convert](#convert--no-database).

### Database flags — `search`, `denormalize`, `indexes`, `reset`, `stats` only

| Flag | Default |
|---|---|
| `--uri URI` | unset → `$MONGODB_URI` → `mongodb://localhost:27017/` |
| `--db NAME` | unset → `$MONGODB_DB` → `fhir_synthetic` |
| `--collection-prefix PREFIX` | empty string |

These three are **not accepted by `convert` or `resources`** — those two subcommands never open
a database, and passing `--uri` to either is an argument error.

### Bulk flags — `denormalize`, `indexes`, `reset`, `stats` only

| Flag / positional | Kind | Meaning |
|---|---|---|
| `RESOURCE ...` | positional, zero or more | One or more FHIR resource types. |
| `--all` | switch | Apply to every configured resource type. |
| `--dry-run` | switch | Print what would happen without touching MongoDB. |
| `--no-with-deps` | switch | Process only the types named; skip dependency expansion. |

These are **not** on `convert`, `search`, or the `resources` subcommand. Note that the
`resources` *subcommand* takes no positional arguments at all — the `RESOURCE` positional
belongs to the four bulk commands.

### Per-subcommand flags

| Subcommand | Flag / positional | Default | Meaning |
|---|---|---|---|
| `convert`, `search` | `--fhir-search TEXT` | unset | Full FHIR REST search text; alternative to the positionals. |
| `convert`, `search` | `resource` (positional, optional) | — | FHIR resource type, e.g. `Patient`. |
| `convert`, `search` | `query` (positional, optional) | — | FHIR query string, e.g. `"name=Smith&gender=male"`. |
| `convert`, `search` | `--compartment-type TYPE` | unset | Compartment type, e.g. `Patient`. |
| `convert`, `search` | `--compartment-id ID` | unset | Compartment resource id. |
| `search` | `--limit N` | **`20`** | Maximum **results returned**. |
| `search` | `--explain` | off | Print the generated MQL and do not execute it. |
| `denormalize` | `--batch-size N` | **`100`** | MongoDB cursor batch size. |
| `denormalize` | `--limit N` | **`0`** | Process only the first N **documents per resource**; `0` means all. |

`--explain` exists on `search` only. `--batch-size` exists on `denormalize` only.
`--fhir-search`, `--compartment-type` and `--compartment-id` exist on `convert` and `search`
only. `indexes`, `reset` and `stats` add no flags of their own beyond the three shared groups.

### The two different `--limit` flags

`--limit` exists on two subcommands with **different meanings and different defaults**. They are
not the same flag, and neither default can be assumed from the other:

| Subcommand | Default | What it caps | `0` behaviour |
|---|---|---|---|
| `search --limit` | **20** | Documents returned by the query. | Returns all matches (no cap applied). |
| `denormalize --limit` | **0** | Documents processed per resource type. | `0` is the default and means **all** documents. |

So a bare `fhir-mql search …` returns at most 20 results, while a bare
`fhir-mql denormalize …` processes every document in the collection. `--limit` does **not**
exist on `convert`, `resources`, `indexes`, `reset` or `stats`.

---

## Which commands need MongoDB

| Subcommand | MongoDB required? |
|---|---|
| `resources` | **No** — reads YAML configs only. |
| `convert` | **No** — pure FHIR → MQL translation. |
| `search` | **Yes**, unless `--explain` (which returns before opening a connection). |
| `denormalize` | **Yes**, unless `--dry-run`. |
| `indexes` | **Yes**, unless `--dry-run`. |
| `reset` | **Yes**, unless `--dry-run`. |
| `stats` | **Yes — always.** |

**`stats` is the exception to watch.** It accepts `--dry-run` because it shares the bulk flag
group, but it has no dry-run short-circuit: it opens the database unconditionally and reports
live counts. `fhir-mql stats Patient --dry-run` still requires a reachable MongoDB.

pymongo is imported lazily, only when a connection is actually opened. The two no-database
subcommands, and `search --explain`, work in an environment where pymongo is not installed. If
it is missing when a connection is needed, the command exits with install guidance.

---

## resources — inventory

Lists every configured resource type for the selected version/profile, with its FHIR version and
its parameter, denormalization-rule and index counts.

```powershell
# Plain R4 — 146 resources
fhir-mql resources --fhir-version R4

# R4 + US Core — still 146 resources (the 27 overlays replace base configs, they do not add types)
fhir-mql resources --fhir-version R4 --profile us-core

# Machine-readable: the authoritative per-resource parameter list
fhir-mql resources --fhir-version R4 --format json

# Confirm what the R5 default would have given you instead — 158 resources
fhir-mql resources --fhir-version R5
```

### Resource counts

| Selection | Resource types |
|---|---|
| `--fhir-version R4` | **146** |
| `--fhir-version R4 --profile us-core` | **146** |
| `--fhir-version R5` (and the no-flag default) | **158** |
| US Core overlay files in `configs/r4-us-core/` | **27** |

The US Core count is unchanged from plain R4 because all 27 overlay resource names are a strict
subset of the 146 base R4 names. The profile changes what each of those 27 configs *contains*,
never how many resources exist.

### R4 is not a subset of R5

R4 has resource types that R5 does not, and vice versa. Resource types that exist only in R5 —
for example `DeviceUsage`, `DeviceDispense`, `NutritionIntake`, `RequestOrchestration` and
`GenomicStudy` — have **no config under `configs/r4/`** and cannot be used with
`--fhir-version R4`; naming one is rejected with "No configuration found for: …". Where R4 has
its own equivalent, use that instead: R4's counterpart of R5's `DeviceUsage` is
**`DeviceUseStatement`**.

R4-only types include `DeviceUseStatement`, `CatalogEntry`, `DocumentManifest`, `Media`,
`RequestGroup`, `ResearchDefinition`, `SubstanceSpecification` and the `MedicinalProduct*`
family.

Rather than transcribing 146 parameter lists here, generate the current list from the configs
themselves — this is the authoritative source and cannot drift:

```powershell
fhir-mql resources --fhir-version R4 --format json > r4-inventory.json
fhir-mql resources --fhir-version R4 --profile us-core --format json > r4-us-core-inventory.json
```

---

## convert — no database

Translates a FHIR search into MQL and prints the result as JSON on stdout. No connection, no
credentials, no `--uri`.

### Argument shapes

There are two mutually exclusive ways to supply the query, plus an optional compartment scope:

1. **`--fhir-search`** takes precedence over everything else when present.
2. Otherwise **both** positionals are required — the resource type **and** the query string. A
   resource type alone fails with "Provide --fhir-search or both resource type and query
   string". For an **unscoped** query a **non-empty** query string is required: an empty string
   clears the argparse check but is then rejected by the query parser with "Either query_string
   or url must be provided" and exit code 4. Supply at least one parameter — `_id=…` is the
   smallest useful one. The exception is a **compartment-scoped** query: when both
   `--compartment-type` and `--compartment-id` are given they supply the constraint themselves,
   so an empty query string is valid and yields a compartment-only filter (see
   [Scenarios](#scenarios), scenario 5).
3. Compartment scoping applies only when **both** `--compartment-type` and `--compartment-id`
   are given. One without the other is silently ignored and you get an unscoped query.

```powershell
# Positional form: resource + query
fhir-mql convert Patient "name=Smith&gender=male" --fhir-version R4

# Smallest useful query — fetch one resource by id
fhir-mql convert Patient "_id=p1" --fhir-version R4

# REST form: one string, resource type parsed out of it
fhir-mql convert --fhir-search "Patient?gender=female&birthdate=ge1980-01-01" --fhir-version R4

# REST form with a compartment path
fhir-mql convert --fhir-search "Patient/pat-1/Observation?status=final" --fhir-version R4

# Observation by LOINC code
fhir-mql convert Observation "code=http://loinc.org|8480-6&status=final" --fhir-version R4

# Condition by clinical status and category
fhir-mql convert Condition "clinical-status=active&category=problem-list-item" --fhir-version R4

# R4-only resource type
fhir-mql convert DeviceUseStatement "patient=pat-1&status=active" --fhir-version R4
```

`pat-1` (and `enc-1`, `prac-1`) is a **placeholder id**, used throughout the reference sections
because `convert` never opens a database and so translates any id equally well. It will
**match nothing** in a real database — a `search` using it exits 0 with `Matched: 0`. Before
running anything against MongoDB, swap in an id that exists; see
[finding a real patient id](#finding-a-real-patient-id).

`convert` **always** prints JSON. `--format` is accepted here only because it comes from the
shared common-argument helper that every subcommand uses; `cmd_convert` never reads it, so
`--format table` produces byte-identical output to omitting the flag. Use
`search --format table` when you want the table form, or post-process `convert`'s JSON.

Parameter names are per-resource and come from the YAML configs, so check them before writing a
query — R4 `Encounter`, for example, exposes `class`, and `Patient` exposes `phone` and `email`
rather than a single `telecom`:

```powershell
fhir-mql resources --fhir-version R4 --format json
```

---

## search — convert and execute

Same conversion as `convert`, then runs the query against MongoDB and reports matches. Accepts
every `convert` argument shape, plus the connection flags, `--limit` and `--explain`.

Documents must be denormalized first — see
[the bulk commands](#denormalize-indexes-reset-stats--bulk-commands) — or searches on
denormalized fields will match nothing.

```powershell
# Default output is JSON, and the default result cap is 20
fhir-mql search Patient "family=Smith&gender=male" --fhir-version R4 --uri $URI --db $DB

# Raise the cap and switch to the compact table form
fhir-mql search Observation "code=http://loinc.org|8480-6&status=final" `
  --fhir-version R4 --uri $URI --db $DB --limit 100 --format table

# REST form
fhir-mql search --fhir-search "Condition?clinical-status=active" `
  --fhir-version R4 --uri $URI --db $DB --limit 50

# Non-default collection names: fhir_Patient instead of Patient
fhir-mql search Patient "family=Smith" `
  --fhir-version R4 --uri $URI --db $DB --collection-prefix fhir_

# --explain: print the generated MQL, never open a connection
fhir-mql search Patient "birthdate=ge1980-01-01" --fhir-version R4 --explain
```

`--explain` is the fastest way to inspect a query's MQL with the exact flags a real run would
use; it short-circuits before any database access, so it needs neither a server nor pymongo.
`convert` produces the MQL document itself, while `search --explain` wraps it under an `mql`
key — use either, but `--explain` lets you keep the rest of the command line identical to the
executing form.

---

## denormalize, indexes, reset, stats — bulk commands

These four share the same argument contract.

### Selecting resource types

- Either **one or more resource positionals** or **`--all`** is required. With neither, the
  command refuses to run rather than guessing: "Specify one or more resource types or pass
  --all".
- Unknown resource types are rejected **before any database write**, and the error enumerates
  the configured resources. This is the guard that catches an R5-only type under
  `--fhir-version R4`.
- **Dependency expansion is on by default.** Each named type is expanded to its transitive
  dependencies (anchor types such as `Patient`, `Organization`, `Practitioner`) and
  dependencies are processed before dependents. The added types are announced on stderr. Pass
  `--no-with-deps` to process only the types you named.

```powershell
# Expands to dependencies as well — stderr lists what was added
fhir-mql denormalize Observation --fhir-version R4 --uri $URI --db $DB

# Strictly the named type, no expansion
fhir-mql denormalize Observation --fhir-version R4 --uri $URI --db $DB --no-with-deps

# Refused: no types and no --all
fhir-mql denormalize --fhir-version R4
```

### denormalize — populate `_search` and `_compartments`

```powershell
fhir-mql denormalize Patient --fhir-version R4 --uri $URI --db $DB
fhir-mql denormalize Patient Observation Condition --fhir-version R4 --uri $URI --db $DB

# Tune the cursor batch size (default 100)
fhir-mql denormalize --all --fhir-version R4 --uri $URI --db $DB --batch-size 1000

# Smoke test: first 100 documents per resource only (default 0 = all)
fhir-mql denormalize --all --fhir-version R4 --uri $URI --db $DB --limit 100

# Plan only — no connection opened
fhir-mql denormalize --all --fhir-version R4 --dry-run
```

### indexes — create the indexes declared in the configs

```powershell
fhir-mql indexes Patient --fhir-version R4 --uri $URI --db $DB
fhir-mql indexes Patient Observation Encounter --fhir-version R4 --uri $URI --db $DB
fhir-mql indexes --all --fhir-version R4 --uri $URI --db $DB

# Plan only: reports how many indexes each collection would get
fhir-mql indexes --all --fhir-version R4 --dry-run
```

### reset — clear the denormalized fields

Removes `_search` and `_compartments`. The source FHIR documents are left intact.

```powershell
fhir-mql reset Patient --fhir-version R4 --uri $URI --db $DB
fhir-mql reset Patient Observation --fhir-version R4 --uri $URI --db $DB
fhir-mql reset --all --fhir-version R4 --uri $URI --db $DB

# Always worth doing first on a shared database
fhir-mql reset --all --fhir-version R4 --dry-run
```

### stats — coverage per resource

Reports total documents, how many carry `_search`, and how many are missing it.

```powershell
fhir-mql stats Patient --fhir-version R4 --uri $URI --db $DB
fhir-mql stats Patient Observation Condition --fhir-version R4 --uri $URI --db $DB
fhir-mql stats --all --fhir-version R4 --uri $URI --db $DB --format json
```

Remember that `stats` always needs a reachable database, even with `--dry-run`.

**An all-zero report does not prove the database exists.** `--db` is not validated against the
server: naming a database that is not there succeeds, exits **0**, and prints every resource
with `0` total, `0` with `_search` and `0` missing — byte-identical to a database that exists
but holds no documents. MongoDB creates nothing and raises nothing for a read of an absent
database. So treat an across-the-board zero as "either empty or misspelled" and confirm the
name before concluding anything about the data.

---

## Compartment-scoped queries

Compartment scoping is the CLI equivalent of the FHIR REST pattern
`GET /Patient/{id}/Observation?…`. It applies only when **both** `--compartment-type` and
`--compartment-id` are supplied, and it is available on `convert` and `search` only.

Five compartment definitions ship with the package: `Patient`, `Encounter`, `Practitioner`,
`Device` and `RelatedPerson`. Point `--compartment-definitions-dir` at your own directory of
CompartmentDefinition JSON files to replace them.

```powershell
# Patient compartment: one patient's Observations
fhir-mql convert Observation "code=http://loinc.org|8480-6" `
  --fhir-version R4 --compartment-type Patient --compartment-id pat-1

fhir-mql search Observation "status=final" `
  --fhir-version R4 --uri $URI --db $DB `
  --compartment-type Patient --compartment-id pat-1 --limit 25

# Encounter compartment
fhir-mql convert Condition "clinical-status=active" `
  --fhir-version R4 --compartment-type Encounter --compartment-id enc-1

# Practitioner compartment
fhir-mql convert Observation "status=final" `
  --fhir-version R4 --compartment-type Practitioner --compartment-id prac-1

# Equivalent REST form — the compartment is expressed in the path instead
fhir-mql convert --fhir-search "Patient/pat-1/Condition?clinical-status=active" `
  --fhir-version R4

# Custom compartment definitions
fhir-mql convert Observation "status=final" `
  --fhir-version R4 --compartment-definitions-dir ./my-compartments `
  --compartment-type Patient --compartment-id pat-1
```

| REST pattern | CLI equivalent |
|---|---|
| `GET /Patient/{id}/Observation?status=final` | `search Observation "status=final" --compartment-type Patient --compartment-id {id}` |
| `GET /Encounter/{id}/Condition?…` | `convert Condition "…" --compartment-type Encounter --compartment-id {id}` |
| `GET /Practitioner/{id}/Observation?…` | `convert Observation "…" --compartment-type Practitioner --compartment-id {id}` |

A compartment-scoped `search` relies on the `_compartments` field, so run `denormalize` for the
target resource type first.

`pat-1`, `enc-1` and `prac-1` above are placeholders. They convert fine, but the `search`
example will report `Matched: 0` against a real database until you substitute an id that exists
— see [finding a real patient id](#finding-a-real-patient-id).

---

## US Core specifics

`--fhir-version R4 --profile us-core` layers `configs/r4-us-core/` over `configs/r4/`. For each
of the 27 resources with an overlay, the US Core config adds exactly three things on top of the
base R4 config, and removes nothing:

1. A **`_profile` search parameter** of type `uri` over the `meta.profile` field.
2. A **`meta_profile` denormalization rule**, writing the profile URLs into
   `_search.meta_profile`.
3. One extra **sparse index on `meta.profile`** (for `Patient`, named
   `idx_r4_us_patient_meta_profile`).

Plain R4 has **no** `_profile` search parameter in its configs. For example `Patient` carries 21
search parameters under plain R4 and 22 under US Core; `Observation` goes from 16 to 17;
`Condition` from 12 to 13.

Note what that does and does not mean. `_profile` is a FHIR **special** parameter, handled by
the converter before any per-resource config lookup, so `convert`/`search` with
`_profile=…` translates successfully even under `--fhir-version R4` alone — it emits a
`meta.profile` filter. What the overlay adds is the **stored** side: the `meta_profile`
denormalization rule and the sparse `meta.profile` index. So without `--profile us-core` the
query still converts, but nothing has populated `_search.meta_profile` and no supporting index
exists — run `denormalize`/`indexes` with the overlay active before relying on profile search.

### The 27 resources with a US Core overlay

`AllergyIntolerance`, `CarePlan`, `CareTeam`, `Condition`, `Coverage`, `Device`,
`DiagnosticReport`, `DocumentReference`, `Encounter`, `FamilyMemberHistory`, `Goal`,
`Immunization`, `Location`, `Medication`, `MedicationDispense`, `MedicationRequest`,
`Observation`, `Organization`, `Patient`, `Practitioner`, `PractitionerRole`, `Procedure`,
`Provenance`, `QuestionnaireResponse`, `RelatedPerson`, `ServiceRequest`, `Specimen`.

**Only these 27 gain the `_profile` overlay.** All 146 R4 resources remain available under
`--profile us-core`, but a resource without an overlay keeps its base R4 config — so for
`MedicationStatement`, `Appointment`, `Claim`, `ExplanationOfBenefit`, `Endpoint` and `Group`
the overlay contributes nothing: no `meta_profile` denormalization rule and no `meta.profile`
index. As above, a `_profile=…` query against one of them still *converts* (it is a special
parameter), but there is no denormalized field or index behind it, so profile search is not
usefully supported for those resources. There is no error in that case.

### Working with `_profile`

```powershell
# Index and denormalize with the profile overlay active, so _search.meta_profile is populated
fhir-mql indexes Patient --fhir-version R4 --profile us-core --uri $URI --db $DB
fhir-mql denormalize Patient --fhir-version R4 --profile us-core --uri $URI --db $DB

# Inspect the MQL _profile produces — no database needed
fhir-mql convert Patient "_profile=http://hl7.org/fhir/us/core/StructureDefinition/us-core-patient" `
  --fhir-version R4 --profile us-core

# Find US Core conformant Patients
fhir-mql search Patient "_profile=http://hl7.org/fhir/us/core/StructureDefinition/us-core-patient" `
  --fhir-version R4 --profile us-core --uri $URI --db $DB --limit 50

# Combine the profile filter with ordinary R4 parameters
fhir-mql search Observation "_profile=http://hl7.org/fhir/us/core/StructureDefinition/us-core-observation-lab&status=final" `
  --fhir-version R4 --profile us-core --uri $URI --db $DB --limit 100

# Confirm the parameter is actually present for a resource before relying on it
fhir-mql resources --fhir-version R4 --profile us-core --format json
```

Because the overlay must be active at **denormalization** time as well as at query time, a
database denormalized under plain R4 has no `_search.meta_profile`. Re-run `denormalize` with
`--profile us-core` after switching, and run `indexes` to add the sparse `meta.profile` index.

---

## Scenarios

### Finding a real patient id

The scenarios below that touch a live database use ids from a synthetic R4 dataset. They will
not exist in yours. Ask your own database for one — under `--format table` the matched ids are
the only thing on stdout, one `- <id>` per line:

```powershell
fhir-mql search Patient "gender=female" `
  --fhir-version R4 --uri $URI --db $DB --limit 5 --format table
```

Drop `--format table` for the JSON form, which returns the full documents, each with its `id`
field. Use the id you get back wherever a scenario shows a UUID.

### 1. Offline MQL review — no database, no pymongo

Translate queries and inspect the MQL on a laptop with no MongoDB at all.

```powershell
fhir-mql resources --fhir-version R4 --format json > r4-inventory.json
fhir-mql convert Patient "family=Smith&gender=female&birthdate=ge1970-01-01" --fhir-version R4
fhir-mql convert --fhir-search "Condition?clinical-status=active&category=problem-list-item" --fhir-version R4
fhir-mql search Patient "family=Smith" --fhir-version R4 --explain
```

### 2. First-time R4 database bring-up

Plan first, then apply, then verify coverage.

```powershell
# Plan — nothing is written, no connection opened
fhir-mql indexes --all --fhir-version R4 --dry-run
fhir-mql denormalize --all --fhir-version R4 --dry-run

# Apply
fhir-mql indexes --all --fhir-version R4 --uri $URI --db $DB
fhir-mql denormalize --all --fhir-version R4 --uri $URI --db $DB --batch-size 1000

# Verify: Total vs Search vs Missing per resource (needs a live database)
fhir-mql stats --all --fhir-version R4 --uri $URI --db $DB
```

### 3. Staging smoke test on a slice of the data

```powershell
fhir-mql denormalize Patient Observation Condition `
  --fhir-version R4 --uri $URI --db $DB --limit 100 --no-with-deps
fhir-mql stats Patient Observation Condition --fhir-version R4 --uri $URI --db $DB
fhir-mql search Patient "gender=female" --fhir-version R4 --uri $URI --db $DB --limit 5
```

### 4. Clinical queries on plain R4

```powershell
# Active problem list
fhir-mql search Condition "clinical-status=active&category=problem-list-item" `
  --fhir-version R4 --uri $URI --db $DB --limit 100

# Blood pressure observations
fhir-mql search Observation "code=http://loinc.org|8480-6&status=final" `
  --fhir-version R4 --uri $URI --db $DB --limit 50

# Active medication requests for one patient
fhir-mql search MedicationRequest "patient=f1636b33-e0d4-430a-916a-13377109406c&status=active" `
  --fhir-version R4 --uri $URI --db $DB

# Allergy list
fhir-mql search AllergyIntolerance "patient=a5ac8e8b-bc0d-4c09-b377-d6a68af1669d&clinical-status=active" `
  --fhir-version R4 --uri $URI --db $DB

# Immunization history
fhir-mql search Immunization "patient=dc03158e-a833-4a07-a7c6-cde0e5aa0664&status=completed" `
  --fhir-version R4 --uri $URI --db $DB --limit 50
```

The three patient ids above are real ids from a synthetic dataset, not placeholders — replace
them with ids from your own database (see
[finding a real patient id](#finding-a-real-patient-id)). A `patient=` value that does not
exist is not an error: the search exits **0** and reports `Matched: 0`.

### 5. One patient's complete chart via compartments

Substitute a real patient id from your own database — see
[finding a real patient id](#finding-a-real-patient-id).

```powershell
$PatientId = "84fb63a4-e999-4bac-9e55-17e11aafb0be"
foreach ($type in @("Condition", "Observation", "MedicationRequest", "Procedure", "DocumentReference")) {
  fhir-mql search --fhir-search "Patient/$PatientId/$type" `
    --fhir-version R4 --uri $URI --db $DB --limit 100 --format table
}
```

Two shell details decide whether this loop works at all:

- **Do not name the variable `$PID`.** `$PID` is a PowerShell automatic variable (`Constant,
  AllScope`, the current process id). Assigning to it throws "Cannot overwrite variable PID
  because it is read-only or constant", the loop then runs anyway, and
  `--compartment-id` silently receives the shell's own process id — a wrong answer with no
  error. Use `$PatientId` or any other non-reserved name.
- **The REST form avoids an empty positional.** The flag form of this query needs an empty
  query string (`search $type "" … --compartment-type Patient --compartment-id $PatientId`),
  and PowerShell **discards a bare `""`** before it reaches argv. The CLI then sees no query at
  all and exits 4 with "Provide --fhir-search or both resource type and query string".
  `--fhir-search "Patient/<id>/<Type>"` expresses the same compartment scope in one argument,
  so it is the portable spelling. If you do want the flag form in PowerShell, force the empty
  argument through with `'""'` or stop parsing with `--%`; on bash a bare `""` is passed
  through as written.

The compartment-only claim itself is sound: a compartment-scoped query *is* valid with an empty
query string (see [convert](#convert--no-database)). Only the PowerShell spelling of `""` is
the problem.

### 6. Switching an existing R4 database to US Core

```powershell
# What the plain-R4 pass produced has no _search.meta_profile — re-denormalize with the overlay
fhir-mql indexes Patient Observation Condition `
  --fhir-version R4 --profile us-core --uri $URI --db $DB
fhir-mql denormalize Patient Observation Condition `
  --fhir-version R4 --profile us-core --uri $URI --db $DB

# Now _profile queries resolve
fhir-mql search Patient "_profile=http://hl7.org/fhir/us/core/StructureDefinition/us-core-patient" `
  --fhir-version R4 --profile us-core --uri $URI --db $DB --limit 25
```

### 7. US Core conformance sweep

Check how much of each US Core resource type is profile-tagged.

```powershell
fhir-mql denormalize --all --fhir-version R4 --profile us-core --uri $URI --db $DB
fhir-mql stats Patient Observation Condition Encounter Immunization `
  --fhir-version R4 --profile us-core --uri $URI --db $DB --format json

fhir-mql search DiagnosticReport "_profile=http://hl7.org/fhir/us/core/StructureDefinition/us-core-diagnosticreport-lab" `
  --fhir-version R4 --profile us-core --uri $URI --db $DB --limit 100
```

### 8. Multiple databases and custom collection naming

```powershell
# Separate databases per tenant
fhir-mql stats --all --fhir-version R4 --uri $URI --db tenant_a
fhir-mql stats --all --fhir-version R4 --uri $URI --db tenant_b

# Collections named fhir_Patient, fhir_Observation, …
fhir-mql denormalize --all --fhir-version R4 --uri $URI --db $DB --collection-prefix fhir_
fhir-mql search Patient "family=Smith" `
  --fhir-version R4 --uri $URI --db $DB --collection-prefix fhir_
```

**Check the tenant name before you trust the numbers.** A misspelled `--db` does not fail. The
`stats` calls above exit **0** against a database that does not exist and report every resource
as `0`/`0`/`0`, which is indistinguishable from a real tenant that has not been loaded yet — so
`--db tenant_a` reads as "this tenant is empty" whether the tenant is empty or the name is
wrong. The CLI does not validate the database name; confirm it against
`show dbs` in `mongosh` (or compare with a tenant you know has data) before reporting a tenant
as empty.

### 9. Site-specific config overrides on top of R4

Every `--config-dir` must already exist. A directory that is missing is a **configuration
error**, not an ignored argument: the command exits **3** with
`configuration error: Configuration directory not found: ./site-configs`. So create the overlay
directory first.

```powershell
# Precondition: the overlay directory must exist before it can be layered
New-Item -ItemType Directory -Force site-configs

# Your directory wins for any resource type it redefines
fhir-mql resources `
  --config-dir src/fhir_search_to_mql/configs/r4 `
  --config-dir ./site-configs --format json

fhir-mql denormalize Patient `
  --config-dir src/fhir_search_to_mql/configs/r4 `
  --config-dir ./site-configs --uri $URI --db $DB
```

An **empty** overlay directory is valid. Later-dir-wins simply finds nothing to override, so the
run is plain base R4: the `resources` command above reports the full **146** resource types,
exactly as `--fhir-version R4` would. Drop YAML files into `site-configs` as you need them and
each one replaces the base config for its resource type.

The `denormalize` here **writes** to MongoDB. Add `--dry-run` to plan the pass without touching
the database — it reports the collections it would process and opens no connection.

Remember that supplying `--config-dir` disables `--fhir-version` / `--profile` auto-selection,
so list every directory you need, in order.

### 10. Rebuild from scratch

```powershell
fhir-mql reset --all --fhir-version R4 --dry-run
fhir-mql reset --all --fhir-version R4 --uri $URI --db $DB
fhir-mql indexes --all --fhir-version R4 --uri $URI --db $DB
fhir-mql denormalize --all --fhir-version R4 --uri $URI --db $DB
fhir-mql stats --all --fhir-version R4 --uri $URI --db $DB
```

---

## Exit codes & output streams

| Code | Name | Meaning |
|---|---|---|
| `0` | `EXIT_OK` | Success. |
| `2` | `EXIT_USAGE` | No subcommand given (help is printed to stderr). |
| `3` | `EXIT_CONFIG` | Configuration error. |
| `4` | `EXIT_RUNTIME` | Runtime error. |

Usage guards that exit through `SystemExit` — the US Core/R4 guard, the missing-resource-types
guard, an unknown resource type, and missing pymongo — print their message and exit non-zero
without a dedicated code from the table above.

**Streams:** JSON and query results go to **stdout**; progress, `[dry-run]` lines, dependency
announcements and all errors go to **stderr**. So `--format json` output can be piped straight
into a file or `jq` without filtering. Under `search --format table`, the summary lines go to
stderr and only matched ids reach stdout:

```powershell
# Clean JSON on stdout, diagnostics still visible on the console
fhir-mql stats --all --fhir-version R4 --uri $URI --db $DB --format json > stats.json

# Just the matched ids
fhir-mql search Patient "gender=female" `
  --fhir-version R4 --uri $URI --db $DB --format table > ids.txt
```

JSON is emitted with non-ASCII characters escaped as `\uXXXX`, which keeps output safe on
terminals using legacy Windows code pages.

---

## Troubleshooting

```powershell
# CLI on PATH?
where.exe fhir-mql
pip show fhir-search-to-mql

# Got 158 resources when you expected 146? --fhir-version R4 was missing.
fhir-mql resources --fhir-version R4

# "No configuration found for: X" — X has no config in the selected version.
# Often an R5-only type used with R4 (e.g. DeviceUsage → use DeviceUseStatement).
fhir-mql resources --fhir-version R4 --format json

# "--profile us-core requires --fhir-version R4." — add the version flag.
fhir-mql resources --fhir-version R4 --profile us-core

# _profile searches match nothing? The overlay must be active at denormalize time too.
fhir-mql denormalize Patient --fhir-version R4 --profile us-core --uri $URI --db $DB

# Inspect the MQL without a database
fhir-mql search Patient "family=Smith" --fhir-version R4 --explain

# MongoDB support not installed
pip install -e ".[mongo]"

# Re-pick bundled YAML after local edits (editable install)
pip install -e .
```

A note on search modifiers, prefixes, chaining and `_has`: which of these are supported is a
per-parameter property of each resource's YAML config and is not enumerated in this document.
Treat `fhir-mql resources --fhir-version R4 --format json` as the authoritative statement of
what each R4 resource exposes, and `fhir-mql convert … --fhir-version R4` as the way to confirm
how a specific query is translated.

---

## Related documentation

- [CLI_COMMANDS.md](CLI_COMMANDS.md) — the R5 CLI reference, Python API one-liners and schema tooling
- [README.md](README.md) — setup, architecture, configuration and API patterns
- [E2E_COMMANDS.md](E2E_COMMANDS.md) — end-to-end command walkthroughs
- [E2E_COMBINED.md](E2E_COMBINED.md) — combined end-to-end flows
- [.cursor/skills/fhir-resource-config/](.cursor/skills/fhir-resource-config/) — adding new resource configs
