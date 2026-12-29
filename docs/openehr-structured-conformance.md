# STRUCTURED compatibility and release evidence

STRUCTURED support means a declared compatibility profile, not acceptance of
every vendor extension or every possible OPT. Kehrnel derives aliases from the
registered OPT 1.4 and converts the request to canonical RM 1.0.4 before storage.
The exact template revision matters. A successful template upload alone does not
establish that every form generated from it can be saved.

## Executable coverage

The wheel includes neutral templates, input values and independently specified
canonical expected values under `kehrnel.engine.domains.openehr.testing`. These
belong to the domain, independently of the selected storage strategy.

| Category | Covered contract |
| --- | --- |
| Entry types | OBSERVATION, EVALUATION, INSTRUCTION, ACTION and ADMIN_ENTRY |
| Data structures | ITEM_TREE, ITEM_LIST, ITEM_SINGLE, ITEM_TABLE and repeated CLUSTER rows |
| Events and activities | HISTORY, POINT_EVENT, INTERVAL_EVENT, ACTIVITY and ISM_TRANSITION |
| Native data values | DV_TEXT, DV_CODED_TEXT, DV_BOOLEAN, DV_COUNT, DV_QUANTITY, DV_PROPORTION, DV_ORDINAL, DV_IDENTIFIER, DV_DATE, DV_DATE_TIME, DV_TIME, DV_DURATION, DV_URI, DV_EHR_URI and DV_PARSABLE |
| Canonical value escape | DV_MULTIMEDIA, DV_SCALE and DV_STATE require `\|raw`; native vendor attribute forms are not supported |
| Aliases and context | Plain/prefixed leaf attributes, explicit/ctx composer identifiers, conflict rejection and version-specific metadata preservation |
| Alternatives and blanks | All five tested ACTION states and all state/careflow pairings, quantity choices, omitted optional containers, required-value rejection, zero/false preservation |
| Template defaults | Coded names resolved by the location's allowed codes and terminology labels; fixed proportion types applied when omitted, with conflicting types and denominators rejected |
| Repetition and identity | Repeated elements/events/rows and existing sibling-occurrence regression contracts |
| Validation | Unknown attributes and incomplete raw values fail; generated text, numeric, boolean and date boundary values retain exact canonical content |
| Persistence | Public POST, canonical/STRUCTURED GET, If-Match PUT, DELETE and historical-version reads for every packaged datatype/structure example |

The datatype inventory is checked against the pinned REST schema discriminator.
Adding a data-value type without a corresponding case fails the coverage test.
Canonical expected values are specified independently of the encoder/decoder;
round-trip agreement alone is insufficient evidence. Unit checks also prevent
the entire composition from silently falling back to raw JSON in these examples.

The pinned REST document declares DV_TIME but omits it from UDataValue's `oneOf`.
Kehrnel's validation adapter adds that one reference in memory. The distributed
specification stays verbatim, and a regression test verifies that no other
schema constraint changes and malformed times remain invalid.

## Run the checks

With an API-capable installation of the wheel:

```sh
python -m kehrnel.engine.domains.openehr.testing --structured --output structured-report.json
```

This offline command runs conversion, RM/OPT validation, negative cases and
canonical reconstruction. The JSON report lists individual outcomes, native and
raw-only types, and work it did **not** run. A failure returns a nonzero exit code.
It does not open a database or claim that REST persistence was tested.

The `openEHR release checks` workflow runs the REST persistence suite against a
disposable replica set, publishes the offline report for each Python version,
and runs the generated-value and alternative-pairing tests. The installed-wheel
gate repeats the conformance and REST tests outside the source checkout.

## Acceptance boundaries

Passing this suite demonstrates the listed examples and invariants. It is not
formal openEHR certification or universal compatibility with vendor-generated
STRUCTURED payloads. Native forms for the three raw-only types, arbitrary vendor
extensions, external terminology-service decisions and exhaustive combinations
of OPT constraints remain outside this profile. A canonical `|raw` representation
must still pass the same RM and OPT checks; it is not a validation bypass.

An ambiguous coded name requires canonical representation. When the OPT allows
several proportion types, the simplified request must supply the type explicitly;
the decoder does not infer clinical meaning from the denominator. An unconstrained
proportion retains the existing ratio default (type 0).

Generic DV_INTERVAL values in `ELEMENT.value` are another current boundary:
the REST data-value contract rejects them, including through `|raw`. The 18-type
inventory above follows that contract's discriminator; it must not be described
as covering every concrete type in the wider reference model.

Before declaring an integration accepted, pin its OPT digests and cover every
entry type, value choice and conditional alternative that its forms emit. Include
filled, empty, minimum/maximum occurrence and repeated-sibling requests, with
independent canonical expectations and failed writes verified as atomic. Replay
those requests through the exact release wheel's public API. Keep operational
payloads private and promote only neutral reproductions into this public corpus.

Report three separate outcomes: the packaged profile passed, the integration's
template/request corpus passed, and any remaining unsupported or untested forms.
Do not replace those outcomes with an unqualified statement that all STRUCTURED
compositions are supported.

## Published specification and empty-input policy

FLAT and STRUCTURED are documented in the openEHR
[Simplified Formats specification, ITS-REST 1.1.0](https://specifications.openehr.org/releases/ITS-REST/Release-1.1.0/simplified_formats.html),
which is marked STABLE. The document acknowledges its origin in Better/Marand
Web Templates and subsequent EHRbase documentation. These formats must not be
described as undocumented or merely proprietary.

Section 4.4.2 says empty objects SHOULD be omitted; section 4.8 calls for datatype,
cardinality, terminology and template-path validation. Section 5.35 represents
DV_COUNT with an integer mapped to RM `magnitude`. It does not prescribe accepting
an empty generic `|value` string as an integer or specify every form placeholder.

Kehrnel's additional form compatibility policy is explicit:

- For the 15 native data-value types, a missing value, null, empty object/list or
  exact empty string placeholder may omit an optional leaf. Generic empty
  `|value` placeholders are recognized even where that is not a populated value
  representation for the datatype. A populated count still uses an integer
  scalar or the supported `|magnitude` alias; this does not add populated `|value`
  as a count alias.
- Empty quantities, coded values, ordinals, identifiers, parsable values and
  proportions may retain their recognized unit/terminology/format metadata while
  the clinical value is empty. Partially populated compound values are rejected.
- Zero and false remain real values. Whitespace, numeric strings, unknown leaf
  attributes and duplicate aliases are not normalized away. Explicit canonical
  `|raw` remains subject to RM and OPT validation.
- An empty placeholder cannot satisfy a required template occurrence. Missing
  optional input is not converted into an invented value or a clinical null
  flavour. Explicit clinical null flavours have separate RM semantics.

The executable matrix covers ten empty-input states for each native datatype,
in STRUCTURED and FLAT where the representation applies (legacy unprefixed
attributes apply only to STRUCTURED). It verifies exact preservation of a
populated sibling and immutable input, then RM/OPT validation and reconstruction.
REST tests additionally cover create/read and atomic required-field rejection.

This is not evidence that every mapping in ITS-REST 1.1.0 is implemented. Examples
still outside the current simplified profile include count accuracy and normal
reference-range attributes, generic DV_INTERVAL, and native forms of the three
raw-only types listed above. The report distinguishes specification requirements,
declared compatibility behavior and unsupported mappings. Full API or canonical
schema tests alone cannot establish universal simplified-form interoperability.
