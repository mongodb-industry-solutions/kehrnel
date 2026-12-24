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
