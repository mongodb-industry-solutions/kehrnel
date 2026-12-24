# Kehrnel 0.3.1

- Accept template-defined ACTION alternatives and component-based durations in
  STRUCTURED compositions, while preserving clinical state constraints.
- Omit empty optional choice fields and containers; retain zero and false values.
- Construct coded element names from template terminology and apply fixed
  proportion types when omitted from simplified requests.
- Accept DV_TIME values through the canonical REST validation adapter.
- Preserve canonical values and repeated sibling identity during storage and
  query reconstruction.
- Default composition-ID storage to strings for complete openEHR version IDs.
- Provide packaged STRUCTURED examples and a reusable compatibility report.

Existing activated ID settings are retained. Installing this wheel performs no
database migration. See [installation instructions](python-distribution.md) and
the [STRUCTURED compatibility profile](openehr-structured-conformance.md).
