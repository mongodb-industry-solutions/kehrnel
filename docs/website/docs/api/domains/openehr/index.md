---
sidebar_position: 5
---

# Domain Layer API

The domain layer exposes canonical healthcare-domain operations.

## openEHR Domain (Current Primary Implementation)

Primary prefix:

- `/api/domains/openehr/...`

Capability groups:

- EHR lifecycle
- Composition create/read/update/delete
- AQL execution and translation helpers
- Template upload/list/get
- Versioning and contribution audit APIs

This is the current most mature domain implementation in \{kehrnel\}.

Detailed endpoint groups:

- [openEHR REST integration and coverage](/docs/api/domains/openehr/rest-compatibility)

- [openEHR Templates](/docs/api/endpoints/openehr-templates)
- [openEHR EHR](/docs/api/endpoints/openehr-ehr)
- [openEHR Composition & Directory](/docs/api/endpoints/openehr-composition-directory)
- [openEHR Versioning](/docs/api/endpoints/openehr-versioning)
- [openEHR Query](/docs/api/endpoints/openehr-query)
- [AQL 1.1.0 Support Matrix](/docs/strategies/openehr/rps-dual/aql-support)

## Related domains and strategy scope

FHIR uses [FHIR Resource Store](/docs/api/domains/fhir). SNOMED CT endpoints live
under `/api/domains/snomedct`; see [SNOMED workflows](/docs/strategies/snomedct/mongodb/workflows).
Analytics uses its own named openEHR slot and declared operations; see
[Analytics](/docs/strategies/openehr/analytics).

Send all three scope headers on data requests. See
[request context](/docs/runtime/context-and-stores) and [API layers](/docs/api/layers).
