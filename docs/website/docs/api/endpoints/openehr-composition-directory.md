# openEHR Composition, Contribution And Directory

## Composition

- `POST /api/domains/openehr/ehr/{ehr_id}/composition`
- `GET /api/domains/openehr/ehr/{ehr_id}/composition/{uid_based_id}`
- `PUT /api/domains/openehr/ehr/{ehr_id}/composition/{preceding_version_uid}`
- `DELETE /api/domains/openehr/ehr/{ehr_id}/composition/{preceding_version_uid}`
- `GET /api/domains/openehr/ehr/{ehr_id}/composition-unflatten/{uid_based_id}`

### Canonical, STRUCTURED and FLAT

STRUCTURED is an official openEHR Simplified Format, distinct from canonical
Reference Model JSON. This release supports the documented Better profile,
not every Better endpoint or full Simplified Formats conformance.

| Representation | Media type |
| --- | --- |
| Canonical RM JSON | `application/json` |
| STRUCTURED | `application/openehr.wt.structured+json` |
| FLAT | `application/openehr.wt.flat+json` |

On POST/PUT, select input with `Content-Type` and output with `Accept`.
Better-style JSON callers may use `?format=STRUCTURED&templateId=...`; on writes
`format` selects input, and on reads it selects output subject to explicit
`Accept` exclusions. Unsupported input/output returns 415/406 respectively.

Simplified conversion requires the exact registered ADL 1.4 OPT and an explicit
`templateId` or `ctx.template_id` (`ctx/template_id` in FLAT). The root name is
not a template identifier. Unknown fields, bad values and occurrence violations
are rejected rather than guessed. Conversion is checked before persistence;
existing versioning and `If-Match` update requirements remain in force.

ACTION state alternatives declared by the OPT share the `ism_transition` field.
The supplied current state and careflow step must belong to one valid alternative;
conversion never substitutes another clinical state. Empty quantity placeholders
inside a choice branch are omitted, as are clusters and sections whose fields all
decode to empty. Zero and false remain values, and mandatory OPT constraints still
apply to the resulting composition.

Duration fields accept ISO strings or component objects such as
`{"day": 1, "hour": 2, "second": 0.5}`, which becomes `P1DT2H0.5S`.
The supported component keys are `year`, `month`, `week`, `day`, `hour`, `minute`
and `second`, optionally prefixed with `|`. Null components are omitted. Components
must be nonnegative finite numbers; only seconds may be fractional. A supplied
zero duration becomes `PT0S`. Mixing components with an ISO `value` is rejected.

The repository's `docs/openehr-structured-conformance.md` describes the executable
compatibility matrix, native versus canonical-value forms, and acceptance limits.

The normalized canonical composition uses the existing RPS model and AQL paths.
Better form tags and generic fields remain version-specific source metadata,
outside clinical AQL. If the OPT content changes under the same ID, simplified
retrieval of an earlier version returns 409 rather than reinterpreting its
aliases. Keep immutable template revisions; canonical retrieval remains available.

The repository's `docs/openehr-simplified-formats.md` documents examples, context
defaults, metadata, bulk/ingestion adapters and the supplied sample diagnostics.
Audit-resource endpoints retain their own representations. This does not add
Better's proprietary top-level `/composition?ehrId=...` route.

Specification: [openEHR Simplified Formats 1.1.0](https://specifications.openehr.org/releases/ITS-REST/1.1.0/simplified_formats.html).

## Contribution

- `GET /api/domains/openehr/ehr/{ehr_id}/contribution/{contribution_uid}`

## Directory

- `GET /api/domains/openehr/ehr/{ehr_id}/directory`
- `POST /api/domains/openehr/ehr/{ehr_id}/directory`
- `PUT /api/domains/openehr/ehr/{ehr_id}/directory`
- `DELETE /api/domains/openehr/ehr/{ehr_id}/directory`
- `GET /api/domains/openehr/ehr/{ehr_id}/directory/{version_uid}`
