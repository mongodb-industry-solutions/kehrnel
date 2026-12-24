# Composition identity and storage encoding

Use `ids.composition_id: "string"` for the canonical openEHR API. A complete
OBJECT_VERSION_ID includes the object root, creating system and version tree ID,
for example `cfd0c226-3cb6-477a-87d2-246c8c4a08f5::ehr.example.org::1`.
New composition creation already generates a UUID root. UUID generation and the
storage encoding of the complete version ID are separate choices.

Existing supported openEHR identifiers must retain their exact identity. Do not
truncate a UUID into an ObjectId, remove the creating system or discard a version
suffix to satisfy an encoding setting. ObjectId is a 96-bit identifier; a UUID is
128 bits. A new surrogate ObjectId is a different identifier and needs a mapping
back to the full external ID.

The existing `uuidbin` option stores a **bare UUID** as BSON subtype 4. It does not
encode a complete OBJECT_VERSION_ID. `objectid` is for native ObjectId identifiers.
These explicit native profiles remain supported; neither should be selected for
versioned composition IDs written by the canonical API.

The JSON schema, Python configuration and standard documentation now agree on the
string default. An already activated configuration retains its saved setting.
Inspect its stored BSON types before changing it. If records already use the
intended string profile, re-activate that corrected configuration through the
supported setup flow. A store containing a different physical encoding needs an
explicit migration or a new store; changing a setting does not convert its data.

## Measured BSON overhead

These figures encode a small synthetic identity document with PyMongo BSON. They
include BSON field names, type tags and document overhead, and exclude compression,
indexes and clinical data. The sample system ID is `ehr.example.org`.

| Identity representation | BSON bytes |
| --- | ---: |
| Complete version ID as string `_id` | 71 |
| ObjectId `_id` plus complete external `uid` | 88 |
| Binary UUID `_id` plus complete external `uid` | 97 |
| Prototype embedded UUID root/system/integer-version `_id` | 69 |

For a bare UUID in the same `id` field, string and binary representations use 50
and 30 bytes respectively. That saving cannot be applied to a complete version ID
without preserving its remaining components. A surrogate also requires an index
for external-ID lookups. Smaller raw ObjectId bytes alone do not establish a
smaller total store or faster canonical API queries; no latency improvement is
claimed from this size check.

## Possible hybrid profile

A future opt-in profile could compact losslessly representable UUID-based version
IDs and retain other existing IDs verbatim. It would need a tagged, reversible
identity contract, including creating-system and version-tree information, with
the canonical API always presenting the original full ID. Noncanonical UUID
spelling, branching version trees and any unsupported representation must retain
their exact original value instead of being normalized silently.

Such a profile must be implemented consistently for writes, updates, deletion,
version history, AQL filters and results, Search mirrors/rebuilds, dictionary and
index configuration, and reference reconstruction. It needs a versioned storage
profile and migration/rollback rules. This is a design option, not an implemented
`hybrid` setting. The current repair keeps the established string profile and
corrects the misleading default.
