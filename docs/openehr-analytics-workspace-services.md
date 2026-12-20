# Developer Workspace analytics: assessment and backend handoff

Status: implemented and validated on codex/analytics-authoring-services, with a
verified delta for integration into the main Kehrnel checkout.
Not deployed to Healthcare Data Lab. No source or target data was changed.
This extends the existing shared-menu Workspace brief.

## Assessment and decisions

Opus identifies three useful gaps: a business-variable catalog across templates,
a bounded path to trying existing data, and a workbench that exposes what it
actually executed. Keep template-based authoring: developers and curators need
to establish those mappings. The gallery remains the analyst demonstration.

| Proposal | Decision |
| --- | --- |
| Business variables in Data Models | Add a read-only view beside the template catalog: meaning, type, unit, storage collection and contributing templates. |
| Reuse an existing variable | Reuse the exact established semantic identity through the existing aliases contract. Similar labels are review candidates, not permission to merge meanings. Broader equivalence needs a separate clinical contract. |
| Test with my data | Select an authorized source/profile, inspect a bounded sample, show exact coverage, preview one composition, then submit a bounded ingest. |
| Workbench | Begin with known variables and an indexed scope. Documents and table rows present the same stored data; keep nested values as JSON. |
| Query cost | Show measured metrics and missing metrics honestly. A row limit is not a scan limit. Native executionStats is not Atlas Search telemetry. |
| Broad counts | Activity rollups answer their declared composition counts and dimensions. Facts and distinct patients are different measures. Do not substitute one for another. |
| Review topics | Require explicit acknowledgements bound to the exact rule and preview. Persist approval separately with the authenticated reviewer. |
| Synthetic populations | Add reviewed presets later, clearly synthetic. Random OPT values are not automatically clinically plausible. |
| Checklist | Derive it from existing environment, OPT, approval and job state, without another configuration store. |

## Operations now implemented

The existing admin-authenticated and environment-scoped authoring route is:
POST /v1/environments/{env_id}/authoring/openehr.analytics/{operation}

The body contains config and payload objects. HDL supplies retained rules and
configuration from the authorized environment. No authoring operation activates
the strategy, opens a source connection, writes clinical data or approves a release.

| Operation | Payload | Result |
| --- | --- | --- |
| analytics_business_catalog | as_of; optional key, search, offset, limit (1–100) | Page of variables; with key, page of exact template/rule bindings. |
| analytics_source_inspection_plan | Optional exact template, paired committed_from/until, limit (1–1,000), max_time_ms (1–5,000) | Metadata projection, filter, ordering, required native index prefix and limits; no execution. |
| analytics_source_coverage | headers (max 1,000), opts (max 10,000), as_of | Exact coverage within those inspected headers. |
| analytics_workbench_plan | dataset, scope, start/end; optional variables, limit, max_time_ms | Native MongoDB find query and index requirements, without execution. |
| analytics_preview_draft | Existing preview payload | Now also returns review_requirements. |
| analytics_review_draft | Preview payload plus acknowledgements containing revision and topics | Recomputes preview and verifies every acknowledgement. No approval or persistence. |

The active strategy additionally exposes analytics_workbench through:
POST /v1/environments/{env_id}/activations/openEHR/ops/analytics_workbench

That route accepts the workbench payload directly. It resolves facts/activity
through the active target store. It is excluded from stateless authoring.

### Business variables

Rows include key, label, retained labels, type, display_type, declared unit,
RM variants, semantic identity, template/binding counts and collections.
Use plain-language types; put paths and hashes in details.

The raw representation is labelled “Typed JSON value”. It is not a normalized
scalar. Do not imply a canonical unit conversion unless the rule defines one.

Bindings show collection-specific business_path, fact kind, exact template,
source path, rule revision, epoch and effective time. Applicability is
applicable/scheduled/historical within the supplied rules at as_of. It does
not prove publication or historical reprocessing.

HDL overlays draft/release state using the exact rule revision. The backend
deliberately returns approval: not_reported, fact_count: null and
data_presence: not_measured. Do not render those as approved or zero.
Do not count facts when this screen opens. Query usage can later come from
saved-query metadata.

### Source inspection SDK

Module: kehrnel.engine.domains.openehr.analytics.inspection

Call inspect_source(source_collection, fields, template=exact_name, limit=100).
The fields argument is SourceFields built from config.source.fields.
Then call source_coverage(sample["documents"], opt_inventory, config["rules"],
as_of=accepted_at, fields=fields).

The collection must come from a server-authorized source connection. It is
not the strategy target storage adapter. Credentials stay on the server.

The reader projects metadata only: identifiers, template/version and source
commit time, excluding canonicalJSON/cn and patient fields. Without filters
it reads the first bounded page in _id order, not a representative sample.
With filters it requires a compatible existing ascending compound index.
Dates refer to source commit time and assume BSON dates.

It validates an index before reading, applies a hint, refuses partial/sparse/
hidden or incompatible-collation indexes, applies a server time budget and
caps the response at 8 MiB of BSON. It never creates source indexes. Missing
indexes, timeout and byte overflow are errors, not empty result sets.

OPT inventory rows contain template and source_digest. Identical digest
entries are deduplicated; different digests for the same exact template
identifier require resolution. The service does not infer equivalence between
different exports.

Coverage separates missing/ambiguous/present OPT from missing/scheduled/applicable
rule, and reports configured source-template UUID conflicts. It never claims
OPT/rule alignment solely from a matching name. It describes only the inspected
sample, not all templates present in the source.

For “My compositions”, preserve the original typed BSON _id in server-side
selection state. Fetch that single composition under the same authorization,
then call draft preview. Do not guess UUID/Binary/ObjectId types from a string.

Still required in HDL: source connection resolution, the composition picker,
and the portal-owned bounded ingestion job. Inspection does not ingest.
Reuse Converter, MongoProjectionStore and run_backfill; do not write another
projector. Freeze rule and source-profile revisions per job and apply a hard
record/partition bound as well as dates. One month alone is not a work bound.

### Workbench execution

Example payload:
{
  "dataset": "facts",
  "scope": {"kind": "blood_pressure"},
  "start": "2026-01-01T00:00:00Z",
  "end": "2026-02-01T00:00:00Z",
  "limit": 25,
  "max_time_ms": 3000
}

Facts require record type or provider plus a time interval. Activity requires
patient or template plus time. Additional supported exact filters narrow the
scope. These choices correspond to the strategy's existing native indexes.

Optional variables selects 1–50 unique registered business keys in the chosen
collection/type. Values retain their nested shape. With variables omitted the
reader returns stored documents. It does not add patient fields, flatten arrays
or silently fetch other collections.

Responses contain documents, has_more, query, executed_mql and telemetry. Show the MQL filter,
projection, ordering, index requirement, row and time limits. The reader uses
limit+1 to determine has_more. Returned rows, BSON bytes and elapsed time are
measured. executed_mql includes the actual limit+1, hint and collation. The driver
may reduce wire maxTimeMS to its remaining client timeout budget. requested_index
is a hint, not explain output. documents_examined
and keys_examined are null because executionStats was not collected.

This is a bounded first page, not unrestricted aggregation or paginated export.
There is no total matching count; repeated calls are not a snapshot. Narrow
the scope when has_more is true.

Aggregations, latest-per-subject, temporal sequences, Atlas Search and cost
preflight require explicit validated operations before exposing them here.
Gallery demonstrations do not imply availability in this Kehrnel endpoint.

### Review and approval

Preview returns a requirements revision bound to proposal, candidate rule,
retained rules, source namespace/profile, and the exact preview result.
The latter includes source fingerprint/version and acceptance time.

analytics_review_draft recomputes the result and requires all four topics:
business aliases/equivalence; subject identity; clinical time/qualifiers;
source sample coverage. It rejects stale, duplicate, unknown or missing
acknowledgements and cannot bypass source or clinical validation failures.

The receipt has approval: false and persisted: false. It is not a publication
credential. HDL must derive the reviewer from the authenticated session, persist
the receipt/preview identity with the draft revision, use optimistic concurrency
for save/approve and revalidate that exact draft at approval. A changed sample or
draft requires a new review. A successful sample is not evidence for every
composition of the template.

## Claude implementation order

1. Keep shared menus and strategy dispatch. Add Business variables with accurate
   configured/measured states and plain-language types.
2. Wire template authoring and acknowledgements to real responses. Default to
   My compositions; label synthetic samples and recordings.
3. Add source inspection/coverage in Data Factory, then the bounded ingest job.
4. Wire Query Lab documents/table rows to analytics_workbench. Display MQL,
   measured telemetry and limits; hide unavailable operations.
5. Add the setup checklist and Learn links from persisted state.
6. Add reviewed synthetic population presets.

HDL draft/approval persistence, authorized source access and job orchestration,
saved queries and patient-envelope authoring remain separate work. This handoff
does not mark them complete.

## Validation and delivery

Regression tests cover catalog paging and semantic identity, exact coverage,
index refusal before reads, row/time/byte bounds, BSON identifier preservation,
stale review rejection and scoped HTTP access.

81 focused unit and strategy-contract checks passed. A read-only live source
smoke test returned two metadata records using _id_, without clinical payloads.
The configured target facts collection was empty; populated-target execution
remains to be smoke-tested. The workbench reader is covered by recording
collection tests. There is no Atlas Search or billion-document performance claim.

The required catalog-digest refresh was attempted. Analytics is not referenced
by the bundled outcome/blueprint catalogs, so there were no references to refresh.
