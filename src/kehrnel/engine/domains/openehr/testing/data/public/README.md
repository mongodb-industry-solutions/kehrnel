# Public regression fixtures

These original, unmodified JSON compositions come from EHRbase SDK test-data
2.37.0 and integration-tests commit 71960e84fb6e1a9737f70636934f2f57e34fefdb.
`sources.json` records exact paths, URLs and SHA-256 hashes. Both projects use
Apache-2.0; retain the accompanying licenses when redistributing the fixtures.
SDK licensing is also recorded in its published sdk-parent-2.37.0.pom header:
https://repo.maven.apache.org/maven2/org/ehrbase/openehr/sdk/sdk-parent/2.37.0/sdk-parent-2.37.0.pom
Copyright Stefan Spiska (Vitasystems GmbH) and Hannover Medical School.

Some upstream examples intentionally contain invalid terminology or conflicting
archetype identities. They are persistence/query regression inputs, not examples
of accepted clinical ingestion. The extended runner separately reports RM and
OPT validation and never silently repairs the source files.
