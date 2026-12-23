# Kehrnel 0.3.0

This release packages the merged openEHR ingestion, patient-query and runtime
startup fixes into an installable Python wheel.

- Accept identifier scheme/namespace aliases in simplified party identifiers,
  including composition and context composers; preserve supported identifier
  values and reject conflicting canonical/alias values.
- Return the canonical openEHR query result envelope, separating runtime
  diagnostics from query results. Reconstruct selected locatables and full
  compositions, preserving sibling occurrence identity.
- Validate five stored-query patterns with synthetic records, including
  ordering, limits, patient isolation and both supported path separators.
- Safely refresh trusted bundled strategy identities during startup while
  retaining external registration conflict checks.
- Report one installed package version in Python, health and OpenAPI.
- Test the installed wheel outside the source checkout before distribution.

Patient queries use MongoDB aggregation. Multi-patient Search validation and
full RM-object DISTINCT/grouping/sorting are outside this release's acceptance
scope. No database deletion or data migration is part of installing this wheel.

See [installation instructions](python-distribution.md).
