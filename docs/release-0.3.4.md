# Kehrnel 0.3.4

Fix the 0.3.3 regression that applied stricter RM invariants while serializing
already stored compositions. An existing empty `DV_IDENTIFIER.id` could be read as
canonical JSON but caused STRUCTURED and FLAT GET responses to fail with HTTP 422.

- Existing composition GETs serialize once without RM/OPT admission validation.
  Stored values, version identifiers, response headers and source metadata remain
  unchanged; no migration, rewrite or deletion of clinical data is required.
- New writes, updates, contributions, bulk operations and ingestion keep strict
  validation. Direct codec/CLI conversion and write-response preflight are strict.
- Template identity, provenance, conversion resource limits and representation
  checks remain in place.
- Add upgrade regressions for persisted prior versions, latest-version and
  time-based retrieval, all three JSON formats, unchanged database contents,
  strict write rejection and one serialization/no validation per GET. Run these
  checks against the installed wheel as well as source in release CI.

The immutable strategy package is unchanged. Upgrade the API package and restart
it with the existing working directory, configuration, authentication and registry;
verify `/health` reports `0.3.4`. Existing data-quality remediation is separate from
this read-compatibility fix.
