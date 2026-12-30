# openEHR Simplified Formats and Better compatibility

## Status and architecture

`STRUCTURED` is an official openEHR **Simplified Format**, distinct from canonical
Reference Model JSON. The stable ITS-REST 1.1.0 specification describes STRUCTURED
and FLAT, including their media types:

- [Simplified Formats specification](https://specifications.openehr.org/releases/ITS-REST/1.1.0/simplified_formats.html)
- [Composition REST API](https://specifications.openehr.org/releases/ITS-REST/1.1.0/ehr.html)

Better's `format=STRUCTURED` query syntax, unprefixed value attributes, and form
metadata require compatibility handling in addition to the standard media type.
This implementation supports the documented compatibility profile; it is not a claim of
complete Simplified Formats conformance or a replacement for Better's entire API.

The boundary is:

```text
STRUCTURED / FLAT + exact registered OPT
        -> checked canonical COMPOSITION + source metadata
        -> existing canonical version/contribution write
        -> RPS base document + existing search projection
```

AQL continues to use canonical archetype paths and existing RPS coding. No second
clinical storage model or STRUCTURED-specific search index is introduced. The
converter is independent of a database; API adapters resolve the OPT in the active
environment. It compiles from ADL 1.4 OPT XML, not a possibly stale WebTemplate.

## Composition API

The domain prefix is `/api/domains/openehr`; deployments may expose additional
compatibility prefixes. Use existing authentication and active-environment headers.

| Operation | Input | Output |
| --- | --- | --- |
| `POST /ehr/{ehr_id}/composition` | canonical, STRUCTURED, FLAT | selected by `Accept` |
| `PUT /ehr/{ehr_id}/composition/{preceding_version_uid}` | same, existing `If-Match` required | selected by `Accept` |
| `GET /ehr/{ehr_id}/composition/{uid_based_id}` | version ID or latest object ID | `Accept` or `format` |
| `GET /ehr/{ehr_id}/composition-unflatten/{uid_based_id}` | RPS reconstruction | `Accept` or `format` |
| `POST /ehr/{ehr_id}/composition/$bulk-create` | per-item `composition`, `format`, `templateId` | existing per-item success/failure result |

Use `Content-Type: application/openehr.wt.structured+json` and
`Accept: application/openehr.wt.structured+json` for STRUCTURED. FLAT uses
`application/openehr.wt.flat+json`. Canonical remains `application/json`.

For existing Better-style callers, JSON with `?format=STRUCTURED&templateId=...`
is accepted. On writes, `format` selects **input**, and `Accept` selects **output**.
On reads, `format` selects output, subject to explicit `Accept` exclusions.
Conflicting media type/query selections fail. Unsupported input media returns 415;
unsupported output returns 406. Conversion and response serialization are checked
before composition persistence. Existing version UID, ETag, Location, Last-Modified,
contribution, transaction and If-Match behavior is retained; responses vary on Accept.

Example (replace identifiers and add your normal authorization headers):

```sh
curl -X POST \
  "$BASE/api/domains/openehr/ehr/$EHR_ID/composition?templateId=registered-template-id" \
  -H 'Content-Type: application/openehr.wt.structured+json' \
  -H 'Accept: application/openehr.wt.structured+json' \
  --data-binary @composition.json
```

Simplified input requires an exact `templateId`, or `ctx/template_id` / nested
`ctx.template_id`. Root names alone are not identifiers. Conflicting template IDs,
unknown paths, bad units/types, and OPT occurrence violations return 422 with a
path and error code. Optional empty form placeholders are omitted; zero and false
are retained. Mandatory data cannot be satisfied by an empty placeholder.

Canonical POST/PUT response envelopes retain their existing shape (with optional
`source_metadata` on simplified-origin versions). Canonical GET returns the RM
composition. A simplified response contains the composition representation directly.
VERSION/revision-history/contribution endpoints keep their existing audit-resource
representations; the simplified media types describe COMPOSITION resources only.
This does not add Better's proprietary top-level `/composition?ehrId=...` route.

## Validation on writes and compatibility of stored reads

Full RM and OPT validation is a write-time admission check. POST, PUT,
contributions, bulk writes and ingestion retain those checks. An empty
`DV_IDENTIFIER.id` is invalid on a new canonical write; optional empty form
placeholders may be omitted during simplified input normalization.

GET serializes an existing version without rerunning RM invariants or current OPT
value/occurrence constraints. This preserves access to records admitted by older
releases, including stored empty identifiers. Serialization preserves their values;
it does not silently repair, omit or rewrite them. GET performs one encoding pass,
with no validation preflight. Canonical retrieval is unchanged.

The selected environment/EHR/version, registered template identity and recorded
OPT digest still apply. Resource limits and lossless representation checks remain;
an unavailable or incompatible template is not permission to reinterpret the data.
This is not a promise that every malformed canonical structure has a simplified
mapping. Data-quality auditing and any explicit correction run separately from reads.
Direct codec/CLI conversion and write-response preflight stay strict by default.

## OPT identity and metadata

Field aliases are template-specific: local terms, fixed names, datatype choices,
collapsed wrappers, sibling uniqueness, and repeated instances all matter. OPTs
that reuse the same archetype must scope terms to each occurrence. A global
`archetype_id -> terms` dictionary loses distinctions such as Physiological
measurements versus Examinations.

The codec cache uses exact XML content, not just template ID. Each normalized
version records the compiler's `template_source_digest`. If the registered OPT
changes under the same ID, simplified retrieval of an earlier version returns
409 rather than reinterpreting its paths. Retain immutable OPT revisions / distinct
versioned template IDs operationally. Historical OPT resolution by digest is not
implemented in this change; canonical retrieval remains available.

Better `ctx.tags` and `ctx.generic_fields` are stored in additive
`source_metadata.context` on the version and RPS base document, outside clinical RM
content. They survive simplified retrieval and updates that supply them. An update
replaces metadata with the submitted version's metadata; it does not implicitly
carry stale tags forward. Metadata remains attached to the submitted composition version.
It is not included in clinical AQL/search projections. Tag validation permits up
to 256 string `tag`/`value` pairs. The original wire JSON is not stored as a second
clinical document, so whitespace, property order and placeholder spelling are not
preserved. Serializer output includes resolved canonical defaults.

## Runtime, older ingestion routes and CLI

Runtime transform/ingest accepts an envelope such as:

```json
{
  "_id": "composition-source-id",
  "ehr_id": "ehr-id",
  "format": "STRUCTURED",
  "templateId": "registered-template-id",
  "composition": {"ctx": {}, "template_root": {}}
}
```

The example shows the envelope only; supply valid context and clinical values.
`documents` batches and file batches may specify format/templateId at batch level,
with explicit per-item overrides. Resolution uses the active storage adapter's DB.
No template storage produces an explicit error. The flattener refuses unconverted
non-COMPOSITION data. Existing projection invalidation remains in effect.

The older `/api/strategies/openehr/rps_dual/ingest/body` envelope keeps its
`_id`, `ehr_id`, **`canonicalJSON`** keys and adds `format` / `templateId`; the
historically named member can contain declared simplified input. The same
normalization is applied before preview, file ingestion and DB-source ingestion.
A normalized envelope retains `source_metadata` when canonical retention is enabled.

The `synthetic_generate_batch` operation now accepts declared STRUCTURED source
documents in `from_source` mode. Source records need a top-level `template_id`
for selection and `format`, `templateId`, and `composition` (or `canonicalJSON`)
for conversion. Sampled documents are normalized with the active environment's
registered OPT before planning or generation; generated canonical and RPS records
retain source metadata. Staging source records is separate from clinical ingest.
For model-based RPS generation, planning and writing now check each generated
composition with that same OPT's STRUCTURED serializer. Only empty ELEMENT
placeholders are removed first; populated clinical values are preserved. A
generator or codec incompatibility returns an explicit error before that record
is projected. This check does not turn synthetic RPS records into native
versioned EHR compositions.

The current deployment baseline exposes versioned composition writes through the
openEHR API and projection ingestion through the runtime. This release does not
add the separate governed-authoritative-write API from the recovery branch.
Supply an explicit `ctx/time` when repeated normalization must be deterministic.

Local conversion needs the exact OPT, without a server:

```sh
kehrnel common convert-openehr input.json --opt template.opt \
  --from STRUCTURED --to CANONICAL --output normalized.json
# Equivalent module entry point:
python -m kehrnel.engine.domains.openehr.simplified input.json \
  --opt template.opt --from STRUCTURED --to FLAT --output flat.json
```

Canonical CLI output is `{ "canonicalJSON": ..., "source_metadata": ... }`, so
provenance and Better metadata survive subsequent ingestion. Output files must not
already exist. `--time` supplies a deterministic missing clinical default.
The lower-level Python decoder requires a `metadata={}` collector if vendor
metadata is present; it refuses to discard those fields silently.

## Supported profile and limits

The converter covers the supplied template structures, repetitions, local coded
terms, ordinal choices, quantities, identifiers, proportions, booleans, text,
dates/times/durations, URI, parsable content, parties, links and participations.
Known RM context fields and Better unprefixed leaf properties are accepted.
Additional canonical datatype attributes can use the specification's `|raw`
representation. Raw input still undergoes datatype and OPT checks; this is not a
complete openEHR RM conformance validator. Unsupported fields fail explicitly.

Context defaults currently cover language, territory, composer (including Better's
object form), time/end time/history origin/action time, setting, location, facility,
participation name/function/mode/id, instruction narrative, activity timing and ID
namespace/scheme. Other context conventions must be supplied as explicit supported
RM fields or receive an error. STRUCTURED repetitions use arrays; colon-indexed
STRUCTURED property names are not currently accepted (FLAT indices are supported).
ELEMENT metadata such as null-flavour annotations may require canonical output;
unsupported simplified serialization fails rather than dropping that metadata.
ADL2/WebTemplate-only registration and the SIMPLIFIED/XML format are outside scope.

Conversion bounds limit text bytes, nesting, number of items and expanded FLAT
indices. Original clinical datetimes remain in canonical storage. Fresh RPS
projections retain the original lexical datetime beside the BSON date used for
ordering and predicates. Older projections without that marker reconstruct as UTC
strings until reprojected from canonical source. Full instance ancestry and
embedded parent key paths now preserve repeated observations/events and reused
sections. Cached readers now also see newly
allocated archetype codes, including dictionaries that were initially empty. Tests
cover coded paths with and without field shortcuts. The supported RPS configuration
must use an unambiguous path encoding (coded paths or a separator absent from literal
archetype IDs, such as `:`). Legacy literal IDs with `.` as separator are inherently
ambiguous and are not covered by the round-trip guarantee.

## Compatibility sample audit (2026-12-16)

All 17 OPTs compile. Both input formats were checked independently, since their
values are not necessarily paired observations. **26 of 34 payloads pass**, from
13 template folders; each passing payload validates and round-trips through both
STRUCTURED and FLAT with identical canonical content. Eight payloads are rejected
for four template mismatches:

| Folder/template | Diagnostic | Required reconciliation |
| --- | --- | --- |
| Prehospital medication administration | sample root adds `_oxygen`; additional clinical sections also differ | obtain the OPT revision used to produce those samples |
| Prehospital secondary assessment | OPT ID/concept is `Prehospital_Second_assessment`, sample says `secondary_assessment` | reconcile template identity and producer revision |
| Clinical measurements template | samples use `rhythm`, OPT declares `regularity` | export matching compositions or the matching OPT |
| Clinical notes template | same `rhythm` / `regularity` difference | same revision reconciliation |

The live screenshot uses `regularity`, agreeing with the Measurements OPT; it also
shows tags and plain value properties covered by the adapter. A screenshot is not
a complete replay fixture, so a real sandbox request is still needed. Aliases from
mismatched examples are not guessed or silently renamed.

Reproduce the local diagnostic without copying customer data into Git:

```sh
PYTHONPATH=src python scripts/validate_openehr_pairs.py /path/to/Templates
```

The report prints filenames, OPT hashes and validation diagnostics, not clinical
payloads. Rejected inputs cause a nonzero exit status. Synthetic regression
fixtures in the repository contain no customer compositions.

## Data Lab and rollout

Data Lab's OPT-to-WebTemplate converter had the same occurrence-scoping defect.
The companion change retains distinct terms/annotations/aliases for repeated
archetypes. It also preserves explicit format/templateId/source_metadata through
strategy preview (`sampleFormat` and `templateId`, or a declared input envelope).
The preview UI is not a complete Better form client.

Before customer rollout:

1. Register the exact accepted OPTs in the intended environment and reconcile the
   four mismatches. Keep template revisions immutable for historical reads.
2. Regenerate affected **derived** Data Lab WebTemplates from those OPTs. Compare
   occurrence names and AQL paths before replacing stored catalog assets. Refresh
   dependent catalog artifacts/references and invalidate projection readiness if
   search mappings change. A code fix does not repair already stored WebTemplates.
3. Deploy the Kehrnel/API and companion Data Lab changes together where preview
   support is needed. Existing canonical records require no bulk rewrite; optional
   metadata is additive. Existing bad projections need separate reconciliation.
4. In a sandbox, exercise a real composition create, GET in both formats, If-Match update,
   historical retrieval, retry and AQL query against stored MongoDB data. Confirm
   tags remain attached to the correct version and reused sections remain distinct.

Local tests cover converters, HTTP negotiation and errors, canonical regressions,
versioning, bulk/runtime/legacy adapters, RPS reconstruction, and template scoping.
Validation evidence on the implementation branch:

- Initial implementation contract suite: 717 passed, 38 skipped (including environment-dependent integrations); this was before porting to the deployed main baseline.
- Targeted existing and new regressions: 232 passed, including 46 simplified-format tests.
- Data Lab converter/input-adapter and template-pack tests: 7 passed.
- Compatibility corpus: 26 payloads passed, 8 explicitly rejected; all 13 accepted STRUCTURED examples
  also reconstructed through RPS with equivalent clinical content after UTC date
  normalization and identical source metadata (literal IDs, `:` separator, no shortcuts).
- Strategy catalog digests refreshed and checked for drift.

No production data, registered templates, remote catalogs or running deployments
are changed by this branch. Live Better interoperability and MongoDB end-to-end
acceptance are rollout checks, not claimed by the local test suite.


## Deployment integration

The release branch is based on current `main` and includes only the simplified-format and query-performance commits plus their required request-scoping and execution-error handling. It preserves the deployed unfiltered/grouped AQL and synthetic-job event-loop fixes. Recovery-branch blueprint catalogs and governed-write APIs are not part of this release; the validation counts above describe the original implementation branch. Release validation is recorded separately.


### Main release verification

On 2026-12-16 the isolated release based on main `6ae2fa78` passed 210 relevant tests (7 expected failures, 1 unexpected pass), with two known failures excluded after reproducing them on untouched main: the packaged search-index definition and a legacy request-context fixture. The selected CI suite passed 150 tests locally. FHIR integration contracts require a MongoDB instance and were not validated here. The supplied compatibility pairs were checked again: 26 passed, 8 rejected, 0 unexpected failures. The release workflow checks Python 3.12 and 3.14 and builds/exercises the .NET 8 client.


### Party identifier wire aliases

Inside a party's `_identifier` array (including composition `composer` and
`ctx.composer`), the simplified decoder accepts `|id_namespace` as an alias for
`|issuer` and `|id_scheme` as an alias for `|type`. This follows the existing
non-UUID party business-identifier convention. It is a wire compatibility mapping,
not an extension of the openEHR `DV_IDENTIFIER` model or a general equivalence of
namespace and issuer.

For example, `{"|id":"example-user","|id_scheme":"USER_ID","|type":"USER_ID","|id_namespace":"APP_USER"}`
normalizes to `{"_type":"DV_IDENTIFIER","id":"example-user","type":"USER_ID","issuer":"APP_USER"}`.
Additional identifiers and `assigner` remain intact. Canonical reads and simplified
re-encoding use the canonical `type`/`issuer` fields; the original alias spellings
are not retained.

When an alias and its canonical field are both supplied, their string values must
match. Conflicting values produce `OPENEHR_SIMPLIFIED_INVALID` at the identifier
entry rather than losing either value. Non-string aliases and unknown attributes
remain invalid. Standalone clinical `DV_IDENTIFIER` values still accept only their
standard attributes. Both an explicit body composer and any supplied context
composer are validated.
