# openEHR EHR REST specification

Unmodified copy of the openEHR Specifications Editorial Committee EHR API OpenAPI document.

Source: https://specifications.openehr.org/releases/ITS-REST/latest/computable/OAS/ehr-validation.openapi.yaml

Retrieved: 2026-12-18. SHA-256: `23e15fb14804653080efdecc78041798058b4d79c69834496a2ea4fa43f90f62`.

Copyright openEHR Foundation. Licensed under Creative Commons Attribution-NoDerivs 3.0 Unported: https://creativecommons.org/licenses/by-nd/3.0/

The document is preserved verbatim. Validation adapters and tests are Kehrnel code; they are not revisions of the specification. XML transport is intentionally outside the supported API profile.

The validation adapter includes `UMDvTime` in the `UDataValue` union. The pinned
document defines this type and lists `DV_TIME` in the discriminator but omits its
reference from `oneOf`. This correction is applied in memory; the file and its
checksum remain unchanged.

## Canonical RM JSON shape cross-check

`rm-1.1.0.json` is an unmodified generated RM 1.1.0 schema from
https://github.com/openEHR/specifications-ITS-JSON/blob/14387ce9191f228d768b6bade3308b79aaf87471/components/openehr_rm_1.1.0_all.json

SHA-256: `57595ad01c7d58e46e691c09c0d3caba81c24e6ddd9b19d5b8bfc803d2523927`.

The upstream ITS-JSON schemas explicitly remain in DEVELOPMENT. This pinned
artifact is an additional shape check, not an independent claim of certification.
The published RM and BASE models remain normative. Its abstract DATA_VALUE
dispatch lacks an unknown-type rejection; the REST discriminator and explicit
RM checks retain that guard. All references are local; no request fetches schemas.

The REST adapter also supplies concrete DV_INTERVAL (with ordered bounds),
DV_PARAGRAPH and the two time-specification types omitted from its DATA_VALUE
union; permits the canonical ARCHETYPED discriminator; and restores PARTY_REF.id
to its inherited OBJECT_ID type (BASE 1.1.0 section 4.4.15). These are explicit
adapter corrections; neither upstream artifact is edited.
