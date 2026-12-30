# openEHR ingestion acceptance

The release pipeline now exercises independently authored STRUCTURED and canonical
fixtures through a real installed-wheel HTTP server and MongoDB replica set. It
also writes historical records using the actual pinned 0.3.2 wheel, upgrades that
installation in place, and reads the unchanged database using the candidate.
These checks supplement the existing RM/OPT, conversion and API suites. Passing
them is evidence for the tested cases, not universal openEHR certification.

## Release checks

`Python distribution / wheel` runs both gates before its dependent asset-publishing
job. Both commands exit nonzero for a failed case or failed server startup; missing
MongoDB does not cause a skip. Branch protection must require this check if it is
to block merges as well as distribution publication.

- 299 HTTP scenarios: all 22 independently specified data-value cases in
  STRUCTURED and canonical form, malformed canonical values, unexpected
  attributes, entry/item/event shapes (including concrete event types under an abstract
  EVENT constraint), derived proportion constraints, and the native datatype blank-field matrix.
- Positive cases compare against separately authored canonical values, read all
  three JSON formats, run a small EHR query, update, reject a stale ETag, read
  history, delete, and confirm the earlier version remains readable.
- Full BSON document hashes establish that rejected writes and reads do not
  change clinical records, versions, contributions, projections or dictionaries.
- The old-wheel upgrade creates two versions of a valid identifier and two of an
  empty identifier admitted by 0.3.2. Every version must remain readable in all
  formats. The candidate must still reject that invalid identifier on a new write.
- The upgrade comparison permits only a reviewed lossless encoding change:
  minimal `PARTY_IDENTIFIED` and `PARTY_SELF` values gained native simplified
  forms in 0.3.3. Other raw metadata and clinical fields remain compared.

The upgrade test was also run against the known-bad 0.3.3 wheel as a negative
control: it detected exactly the four legacy STRUCTURED/FLAT 422 responses. The
same test passes against 0.3.4. No record mutation simulates the old release.

Local prerequisites are Python with the candidate's API/test dependencies, `uv`,
and a disposable localhost MongoDB replica set. Build the candidate wheel first.
Use a new work directory for each run; only the uniquely named databases created
by these commands are dropped at completion.

```sh
python -m scripts.openehr_ingestion.gate \
  --wheel dist/kehrnel_core-0.3.4-py3-none-any.whl \
  --mongo 'mongodb://127.0.0.1:27017/?replicaSet=rs0' \
  --work /tmp/ingestion-http-run --report /tmp/ingestion-http.json

python -m scripts.openehr_ingestion.upgrade \
  --old-wheel /tmp/kehrnel_core-0.3.2-py3-none-any.whl \
  --candidate-wheel dist/kehrnel_core-0.3.4-py3-none-any.whl \
  --mongo 'mongodb://127.0.0.1:27017/?replicaSet=rs0' \
  --work /tmp/ingestion-upgrade-run --report /tmp/ingestion-upgrade.json
```

## Private template and payload corpora

Keep supplied OPTs, payloads, customer identifiers and reports outside the
repository and public CI artifacts. Inventory ZIP files without extracting them:

```sh
python -m scripts.openehr_ingestion \
  --inventory /private/path/first.zip /private/path/second.zip \
  --report /private/path/template-inventory.json
```

The inventory hashes each definition, deduplicates identical files, and groups
conflicting definitions under the same template ID into separate runs. It does
not select a later revision silently. Inventory and successful OPT upload do not
establish that compositions can be written or returned.

A private `openehr-ingestion-corpus/v1` JSON manifest contains `templates` and
`cases`. Each template has an `id`, exact `template_id`, and a pinned `source`.
Each case has `id`, a `template` alias, `format`, pinned `input`, and either pinned
`expected_canonical` or an explicit `expected_error` such as
`{"status":422,"code":"OPENEHR_SIMPLIFIED_INVALID","path":"..."}`.
A source is `{"path":"file.json","sha256":"..."}` or a ZIP member with an
additional `entry` field. Canonical expectations omit only the newly assigned
root composition UID. Optional `structured_checks` map JSON pointers to expected
wire values. A template-only manifest cannot pass as a payload acceptance run.

```sh
python -m scripts.openehr_ingestion \
  --manifest /private/path/corpus.json \
  --base-url http://127.0.0.1:28382/openehr/v1 \
  --mongo 'mongodb://127.0.0.1:27017/?replicaSet=rs0' \
  --database ingestion_gate_private \
  --report /private/path/acceptance.json
```

The runner accepts only localhost targets and never executes supplied curl
commands. `curl_payload()` reads a literal JSON body without using its URL,
headers, shell expressions or file references. The manifest must pin an
independent expected result; using Kehrnel's own decoder to generate that result
would conceal shared conversion defects.

## Pinned reference discovery

`reference.compose.yml` pins multi-architecture EHRbase 2.40.0 and PostgreSQL
images by digest, exposing only a localhost HTTP port. Use an empty disposable
reference database for each group of conflicting template definitions. The public
SDK archive is independently pinned to version 2.37.0 and SHA-256.

```sh
docker compose -f scripts/openehr_ingestion/reference.compose.yml \
  -p ingestion-reference up -d
python -m scripts.openehr_ingestion.reference \
  --sdk-jar /tmp/test-data-2.37.0.jar \
  --candidate-url http://127.0.0.1:28382/openehr/v1 \
  --reference-url http://127.0.0.1:28381/ehrbase/rest/openehr/v1 \
  --report /tmp/reference-audit.json
```

This broad discovery audit currently exposes unresolved interoperability findings;
it is **not a passing release certification gate**. No fixture is silently removed
because it fails. The reference must first accept its generated canonical example;
only then are its canonical/STRUCTURED/FLAT representations reimported into
the reference and submitted unchanged to Kehrnel. The reference reimport is the
independent oracle for that exact wire input; any loss in its own export/import
cycle is reported separately.
Use `--group 1` (and subsequent groups reported by the inventory) with separate
empty servers for same-ID revisions. The default group does not overwrite them.
The report distinguishes reference template rejection, example-generation failure,
reference admission failure, candidate admission, and exact value comparison.
Failures exit nonzero and require review against the published RM, the specific
OPT and the Simplified Formats specification. Vendor acceptance alone does not
prove validity. EHRbase's documented `format` negotiation is used explicitly.

The public-corpus audit found and reproduced two defects now covered by neutral
regressions: interval metadata under an abstract `EVENT` constraint, and OPT
constraints on `DV_PROPORTION.is_integral`. The latter is a calculated RM function,
not a required JSON property ([RM 1.0.4 data types, section 6.2.9](https://specifications.openehr.org/releases/RM/Release-1.0.4/data_types.html#_dv_proportion_class)).
The evaluator checks its boolean value without adding it to stored data.

Other audit differences remain under review, including optional context paths and
generated evaluation metadata. Some reference examples use a terminology that
conflicts with their own OPT; reference acceptance does not justify relaxing the
constraint. Exact comparison also reports omitted, inferable type discriminators
separately from clinical meaning when diagnosing results. The report's failures
are retained; a successful template upload or synthetic matrix does not certify
these unresolved cases.

The existing requirement map pins the
[Simplified Formats specification](https://specifications.openehr.org/releases/ITS-REST/Release-1.1.0/simplified_formats.html)
and canonical JSON schema revision. AQL remains a small post-ingestion visibility
check here; the existing extensive AQL suite remains separate.
