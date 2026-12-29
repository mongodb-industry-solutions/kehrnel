# JSON composition conformance and release evidence

Kehrnel converts STRUCTURED and FLAT compositions to canonical JSON, then applies
the same RM, datatype and registered-OPT validation used for canonical requests.
Conversion must preserve clinical meaning, references, metadata, repetition and
supplied temporal precision. A successful template upload is not evidence that
every possible form generated from that template will save successfully.

## Sources and profile

The normative mapping source is [Simplified Formats, ITS-REST 1.1.0](https://specifications.openehr.org/releases/ITS-REST/Release-1.1.0/simplified_formats.html),
marked **STABLE**. It documents the Better/Marand Web Template origin and subsequent
EHRbase contributions. STRUCTURED is not an undocumented proprietary format.

The JSON profile covers RM 1.0.4/1.1.0 composition structures with OPT 1.4 constraints.
The canonical validator combines the pinned REST schema with the official RM 1.1.0
JSON schema and shared RM invariants. Original RM version metadata is retained;
legacy OPT conversion retains its existing 1.0.4 default. The upstream JSON-schema
repository labels its artifacts DEVELOPMENT: schema acceptance alone is not
certification. All references are local; validation does not fetch remote content.
Source revisions, checksums and explicit schema corrections are recorded in
`src/kehrnel/api/domains/openehr/specification/NOTICE.md`.

## Executable requirements and examples

The wheel contains `structured/requirements.json`, an inventory of all 43 numbered
RM mapping sections, their two detailed subsections, all 17 context sections, and
the shared wire, validation and persistence contracts. Each entry names its
regression tests. This is a coverage inventory, not a statement that every possible
input has been exhaustively tested.

| Area | Required release evidence |
| --- | --- |
| Native data values | 17 native types, including multimedia and typed intervals; accuracy, precision, normal ranges/status, text mappings, language/encoding and preferred terms |
| Canonical data values | All 22 concrete RM 1.1.0 DATA_VALUE types have independent canonical fixtures and positive/negative checks |
| Structures | Five clinical entry families; ITEM_TREE, ITEM_LIST, ITEM_SINGLE, ITEM_TABLE rows; events, activities, transitions and repeated siblings |
| References and audit | PARTY_SELF/IDENTIFIED/RELATED, external references with namespace/scheme, explicit identifiers, participation, links, feeder audit and instruction details |
| Context | Language, territory, composer, workflow, participation, facility, time/history/action defaults, provider, narrative, location, setting and links; explicit values take precedence |
| Paths | Unicode Alphabetic identifiers, array and indexed repetitions, alternative value types, open coded-text alternatives and unknown/conflicting path rejection |
| Shared validation | Canonical shape, finite/typed values, interval ordering, proportion/accuracy invariants, RM terminology groups and registered OPT constraints |
| Time | Supplied timezone/fraction preserved, BSON storage round trips, event offsets derived from the correct OPT occurrence without serializing derived attributes |
| Writes | Canonical JSON, STRUCTURED and FLAT create/read/update/delete/history against a disposable MongoDB replica set; rejected create/update cannot change records or contributions |

Expected canonical documents are specified independently of the converter.
Round-trip agreement alone can hide an error shared by encoder and decoder. The
corpus checks exact expected content and includes an ITEM_TABLE `rows` regression
and visible-entry metadata ownership across hidden wrappers.

Five concrete RM types have no native mapping in sections 5.1–5.43:
DV_SCALE, DV_STATE, DV_PARAGRAPH, DV_PERIODIC_TIME_SPECIFICATION and
DV_GENERAL_TIME_SPECIFICATION. They are supported canonically and through the
validated `|raw` representation. Arbitrary native vendor attributes for them are
not silently accepted. `|raw` cannot bypass RM or OPT validation.

## Empty-form compatibility policy

Section 4.4.2 says empty objects SHOULD be omitted; section 4.8 requires datatype,
cardinality, terminology and template-path validation. Section 5.35 maps a count
to an integer RM `magnitude`. It does not define an empty string as a valid count.

Kehrnel deliberately accepts common empty form placeholders before constructing
RM values. An optional native leaf may be omitted when its value is missing,
null, an empty object/list or an exact empty string. This includes a generic blank
`|value` on numeric controls and recognised unit/terminology/format placeholders.
Populated counts still require an integer scalar or the supported `|magnitude`
alias; accepting a blank does not add a populated string alias.

Zero and false remain authored values. Whitespace, unknown keys, conflicting
aliases, partially populated compounds, and malformed canonical raw values remain
errors. A fully unbounded interval is meaningful and is not an empty placeholder.
An omitted optional value is not converted into a clinical null flavour. Explicit
null flavours and metadata have their own RM/OPT rules; a required OPT attribute
cannot be bypassed by declaring a placeholder empty.

The empty matrix tests all native types with a populated sibling, input
immutability, RM/OPT validation and both wire-format reconstructions. HTTP tests
also verify that required-value rejection is atomic.

## Explicit interpretations

The published documents have some inconsistencies. They are recorded rather than
silently changing the canonical model:

- Tables 5.2–5.6 list ENTRY.territory, which the RM does not define. Territory belongs
  to COMPOSITION; entries support language and encoding. An unknown entry
  territory is rejected.
- The workflow namespace default is `ctx/id_namespace` from section 6.2. An explicit
  workflow namespace wins. Scheme/namespace defaults also apply to body references;
  defaults are request-local and cannot leak between reused codecs.
- The REST snapshot omits DV_TIME from a union, interval bounds and several concrete
  data-value types; it also incorrectly restricts PARTY_REF IDs to UUIDs. Small
  adapters restore the RM declarations while keeping the upstream files verbatim.
- Generic party IDs map to `external_ref.id` with their scheme and namespace.
  Explicit `_identifier` entries remain DV_IDENTIFIER values. This replaces the
  earlier business-ID workaround; already stored canonical records are not rewritten.

## Running and interpreting the gates

With an API-capable wheel installation:

```sh
python -m kehrnel.engine.domains.openehr.testing --structured --output structured-report.json
```

This offline command checks the packaged examples and reports requirement links,
fixture digests, native/raw types and work it did not run. It returns nonzero on a
failure. It does not claim to have exercised a database or a deployed service.

The openEHR release workflow runs the complete HTTP/MongoDB suite and the shared
unit contracts on supported Python versions. The distribution gate repeats the
checks from an installed wheel outside the source checkout. Private operational
payloads and OPTs can be replayed locally against that exact build; customer data
must not be copied into the public repository or CI artifacts.

Passing these gates establishes the declared JSON profile and its tested cases.
It does not establish formal openEHR certification, XML composition support,
external terminology-service membership decisions, arbitrary vendor extensions,
Web Template authoring-service compliance, or exhaustive combinations of every
OPT. Report separately: profile results, exact integration-request results and
any remaining untested forms. Never label those results universal compliance.
