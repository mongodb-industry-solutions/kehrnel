"""Bounded MongoDB transactions: facts, activity, lineage, receipts and count deltas."""

from collections import Counter
from datetime import datetime, timezone
from copy import deepcopy
from .source import digest

COLLECTIONS = (
    "facts",
    "activity",
    "patients",
    "source_refs",
    "activity_rollups",
    "projection_state",
    "rule_revisions",
    "jobs",
    "issues",
    "model_binding",
    "streams",
)


def decide(current, incoming):
    """Source version wins; deletion wins ties; rules order a live version's replay."""
    if current is None:
        return "write"
    source_order = incoming["source_version"] - current["source_version"]
    deleted = incoming["status"] == "deleted"
    was_deleted = current["status"] == "deleted"
    if deleted and incoming.get("unversioned_delete"):
        return "unchanged" if was_deleted else "write"
    if source_order < 0:
        return "stale"
    if deleted:
        return "unchanged" if was_deleted and source_order == 0 else "write"
    if was_deleted:
        return "write" if source_order > 0 else "stale"
    same_template = incoming["template"] == current["template"]
    rule_order = incoming["rule_epoch"] - current["rule_epoch"] if same_template else 0
    if (same_template and rule_order == 0
            and incoming["rule_revision"] != current["rule_revision"]):
        raise ValueError("A rule epoch was reused with different immutable contents")
    if source_order > 0:
        return "write"
    if rule_order < 0:
        return "stale"
    if (
        source_order == 0
        and incoming["source_fingerprint"] != current["source_fingerprint"]
    ):
        raise ValueError("Source content changed without a new composition version")
    if source_order == 0 and rule_order == 0:
        if incoming["decoder_revision"] != current["decoder_revision"]:
            raise ValueError(
                "Decoder changed; approve a new rule epoch before reprocessing"
            )
        if incoming["status"] != current["status"]:
            raise ValueError("Outcome changed without a source/rule version change")
        if incoming.get("patient_id") != current.get("patient_id"):
            return "write"
        return "unchanged"
    return "write"


def activity_dimensions(activity):
    if activity is None:
        return None
    c = activity["context"]
    day = (
        c["event_at"]
        .astimezone(timezone.utc)
        .replace(hour=0, minute=0, second=0, microsecond=0)
    )
    return {
        "provider_id": c["provider_id"],
        "template_name": c["template_name"],
        "provider_role": c.get("provider_role", "unknown"),
        "family": c.get("family", "unmapped"),
        "phase": c.get("phase", "unknown"),
        "day": day,
    }


class MongoProjectionStore:
    def __init__(
        self,
        database,
        *,
        source_namespace,
        prefix="analytics_",
        max_facts=50000,
        max_bytes=32 * 1024 * 1024,
        rollup_partitions=64,
        sharding=None
    ):
        if not prefix or not prefix.replace("_", "").isalnum():
            raise ValueError("Use a simple analytics collection prefix")
        if database is not None:
            from bson.binary import UuidRepresentation
            from pymongo.write_concern import WriteConcern

            database = database.with_options(
                codec_options=database.codec_options.with_options(
                    tz_aware=True, uuid_representation=UuidRepresentation.STANDARD
                ),
                write_concern=WriteConcern("majority"),
            )
        self.db = database
        self.namespace = source_namespace
        self.names = {key: prefix + key for key in COLLECTIONS}
        if type(rollup_partitions) is not int or not 1 <= rollup_partitions <= 4096:
            raise ValueError("Use 1–4096 fixed count partitions")
        self.rollup_partitions = rollup_partitions
        self.max_facts = max_facts
        self.max_bytes = max_bytes
        self.bound = False
        from .sharding import sharding_plan
        self.sharding = sharding_plan(database.name if database is not None else "", self.names, sharding)
        self.layout_checked = False

    def collection(self, key):
        return self.db[self.names[key]]

    def ensure_binding(self, session=None):
        from pymongo import ReturnDocument

        value = self.collection("model_binding").find_one_and_update(
            {"_id": "source"},
            {
                "$setOnInsert": {
                    "namespace": self.namespace,
                    "schema_version": 1,
                    "rollup_partitions": self.rollup_partitions,
                }
            },
            upsert=True,
            return_document=ReturnDocument.AFTER,
            session=session,
        )
        if value["namespace"] != self.namespace:
            raise ValueError(
                "Target collections already belong to a different source namespace"
            )
        if value.get("rollup_partitions") != self.rollup_partitions:
            raise ValueError(
                "Count partition configuration is immutable for this target"
            )
        self.bound = True

    def plan(self):
        indexes = {
            "facts": [
                {"keys": [("context.composition_id", 1)], "name": "composition"},
                {"keys": [("context.template_name", 1), ("context.event_at", 1)], "name": "template_time"},
                {"keys": [("context.patient_id", 1), ("context.event_at", 1), ("_id", 1)], "name": "patient_timeline"},
                {"keys": [("context.subject_id", 1), ("context.kind", 1), ("context.event_at", 1)], "name": "subject_kind_time"},
                {"keys": [("context.patient_id", 1), ("context.subject_id", 1), ("context.subject_type", 1), ("context.kind", 1), ("context.event_at", 1), ("_id", 1)], "name": "subject_sequence"},
                {
                    "keys": [
                        ("context.patient_id", 1),
                        ("context.subject_id", 1),
                        ("context.kind", 1),
                        ("context.event_at", 1),
                    ],
                    "name": "patient_subject_kind_time",
                },
                {
                    "keys": [("context.kind", 1), ("context.event_at", 1)],
                    "name": "kind_time",
                },
                {
                    "keys": [("context.provider_id", 1), ("context.event_at", 1)],
                    "name": "provider_time",
                },
                {
                    "keys": [("expires_at", 1)],
                    "name": "fact_expiry",
                    "expireAfterSeconds": 0,
                },
            ],
            "activity": [
                {
                    "keys": [("context.template_name", 1), ("context.event_at", 1)],
                    "name": "template_time",
                },
                {
                    "keys": [("context.patient_id", 1), ("context.event_at", 1)],
                    "name": "patient_time",
                },
                {
                    "keys": [("context.patient_id", 1), ("context.event_at", 1), ("_id", 1)],
                    "name": "patient_timeline",
                },
            ],
            "patients": [
                {"keys": [("demographics.sex", 1), ("demographics.age_years", 1)], "name": "demographic_facets"},
                {"keys": [("population.chronicity", 1)], "name": "chronicity"},
                {"keys": [("demographics.age_years", 1)], "name": "patient_age"},
                {"keys": [("demographics.birth_date", 1)], "name": "patient_birth_date"},
                {"keys": [("population.tags", 1)], "name": "population_tags"},
                {"keys": [("conditions.system", 1), ("conditions.code", 1)], "name": "declared_conditions"},
            ],
            "projection_state": [
                {
                    "keys": [("patient_id", 1), ("_id", 1)],
                    "name": "patient_owner",
                },
                {
                    "keys": [("status", 1), ("template", 1), ("_id", 1)],
                    "name": "mapping_coverage",
                }
            ],
            "activity_rollups": [
                {
                    "keys": [
                        ("context.day", 1),
                        ("context.provider_id", 1),
                        ("context.template_name", 1),
                    ],
                    "name": "daily_activity",
                }
            ],
            "rule_revisions": [
                {
                    "keys": [("template", 1), ("epoch", 1)],
                    "unique": True,
                    "name": "template_epoch",
                }
            ],
            "jobs": [
                {"keys": [("status", 1), ("lease_until", 1)], "name": "job_leases"}
            ],
        }

        for desired in self.sharding["collections"]:
            key = next(k for k, name in self.names.items() if name == desired["collection"])
            # Hashed composition equality replaces the ordinary composition index
            # for new sharded targets. Existing indexes are never dropped here.
            indexes[key] = [i for i in indexes.get(key, []) if not (key == "facts" and i["name"] == "composition")]
            indexes[key].append({"keys": list(desired["key"].items()), "name": "analytics_shard_key"})
        return indexes

    def prepare(self, rules=()):
        from .sharding import inspect_sharding, prepare_sharding
        inspect_sharding(self.db, self.sharding, preparing=True)
        self.ensure_binding()
        existing = set(self.db.list_collection_names())
        from pymongo.errors import CollectionInvalid

        for name in self.names.values():
            if name not in existing:
                try:
                    self.db.create_collection(name)
                except CollectionInvalid:
                    pass
        for key, indexes in self.plan().items():
            for index in indexes:
                self.collection(key).create_index(
                    index["keys"], **{k: v for k, v in index.items() if k != "keys"}
                )
        status = prepare_sharding(self.db, self.sharding)
        if not status["ready"]:
            raise ValueError("The analytics sharding profile is not ready")
        self.layout_checked = True
        for r in rules:
            record = r.document()
            record["template"] = r.template
            self.collection("rule_revisions").update_one(
                {"_id": r.revision}, {"$setOnInsert": record}, upsert=True
            )
        return self.names

    def write(self, projection):
        result = self.write_batch([projection])[0]
        if result["decision"] == "conflict":
            raise ValueError(result["error"])
        return result

    def write_bounded(self, projections):
        """Split an iterator by count AND BSON bytes; each composition remains atomic.

        Already acknowledged chunks can be replayed if a later chunk fails.
        The caller advances its input checkpoint only after this method returns.
        """
        batch, results, size, facts = [], [], 0, 0
        for projection in projections:
            nbytes = self.projection_bytes(projection)
            nfacts = len(projection.facts)
            if nbytes > self.max_bytes or nfacts > self.max_facts:
                raise ValueError(
                    "One composition exceeds the transaction budget; review before retrying"
                )
            if batch and (
                len(batch) >= 128
                or size + nbytes > self.max_bytes
                or facts + nfacts > self.max_facts
                or any(p.composition_id == projection.composition_id for p in batch)
            ):
                results.extend(self.write_batch(batch))
                batch, size, facts = [], 0, 0
            batch.append(projection)
            size += nbytes
            facts += nfacts
        if batch:
            results.extend(self.write_batch(batch))
        return results

    @staticmethod
    def projection_bytes(projection):
        from bson import BSON

        total = 0
        for document in [
            projection.activity,
            projection.source_ref,
            projection.state(),
            *projection.facts,
        ]:
            if document is not None:
                length = len(BSON.encode(document))
                if length >= 16 * 1024 * 1024:
                    raise ValueError(
                        "A projected document exceeds the MongoDB document limit"
                    )
                total += length
        return total

    def write_batch(self, projections):
        from bson import BSON
        from pymongo import DeleteMany, InsertOne, ReplaceOne, UpdateOne
        from pymongo.errors import DuplicateKeyError
        from pymongo.read_concern import ReadConcern
        from pymongo.write_concern import WriteConcern

        rows = list(projections)
        if not rows:
            return []
        if len(rows) > 128 or len({p.composition_id for p in rows}) != len(rows):
            raise ValueError("Write at most 128 different compositions per transaction")
        fact_count = sum(len(p.facts) for p in rows)
        size = 0
        for p in rows:
            for doc in [p.activity, p.source_ref, p.state(), *p.facts]:
                if doc is None:
                    continue
                length = len(BSON.encode(doc))
                if length >= 16 * 1024 * 1024:
                    raise ValueError(
                        "A projected document exceeds the MongoDB document limit"
                    )
                size += length
        if fact_count > self.max_facts or size > self.max_bytes:
            raise ValueError(
                "Projection exceeds the configured transaction budget; split the input batch or review this composition"
            )
        if not self.layout_checked:
            from .sharding import inspect_sharding
            if not inspect_sharding(self.db, self.sharding)["ready"]:
                raise ValueError("Prepare the configured sharding profile before ingesting")
            self.layout_checked = True
        if not self.bound:
            self.ensure_binding()

        def transact(session):
            current = {
                r["_id"]: r
                for r in self.collection("projection_state").find(
                    {"_id": {"$in": [p.composition_id for p in rows]}}, session=session
                )
            }
            operations = {
                k: [] for k in ("facts", "activity", "source_refs", "projection_state")
            }
            deltas = Counter()
            dimensions = {}
            results = []
            for p in rows:
                old = current.get(p.composition_id)
                state = p.state()
                if p.unversioned_delete and old:
                    state["source_version"] = old["source_version"]
                # Upgrade old receipts only after proving the exact old source image.
                # A pre-upgrade patient must be replayed before it can be merged.
                comparison = old
                migrated = False
                if (old and old["status"] != "deleted" and p.status != "deleted"
                        and old.get("fingerprint_version", 1) == 1
                        and old["source_version"] == state["source_version"]
                        and old["source_fingerprint"] == p.legacy_fingerprint):
                    comparison = {**old, "source_fingerprint": state["source_fingerprint"]}
                    migrated = True
                try:
                    decision = decide(comparison, state)
                except ValueError as exc:
                    results.append({"composition_id": p.composition_id,
                                    "decision": "conflict", "status": p.status,
                                    "facts": 0, "error": str(exc)})
                    continue
                if migrated and decision == "unchanged":
                    decision = "write"
                results.append(
                    {
                        "composition_id": p.composition_id,
                        "decision": decision,
                        "status": p.status,
                        "facts": len(p.facts),
                    }
                )
                if decision != "write":
                    continue
                if p.activity is not None:
                    owner = p.activity["context"]["patient_id"]
                    self.collection("patients").update_one(
                        {"_id": owner}, {"$setOnInsert": {"snapshot": {
                            "as_of": p.accepted_at, "metadata_available": False,
                            "source": "No matching patient metadata"}}}, upsert=True, session=session)
                new_dim = activity_dimensions(p.activity)
                if new_dim is not None:
                    new_dim["partition"] = (
                        int(digest(p.composition_id)[:8], 16) % self.rollup_partitions
                    )
                old_dim = old.get("activity_dimensions") if old else None
                for dim, delta in [(old_dim, -1), (new_dim, 1)]:
                    if dim is not None:
                        key = digest(dim)
                        dimensions[key] = dim
                        deltas[key] += delta
                state["activity_dimensions"] = new_dim
                # Deleting prior output and replacing all collections in one transaction
                # removes obsolete facts when selection, boundaries or source records change.
                if old:
                    operations["facts"].append(
                        DeleteMany({"context.composition_id": p.composition_id})
                    )
                operations["facts"].extend(InsertOne(f) for f in p.facts)
                for key, doc in [
                    ("activity", p.activity),
                    ("source_refs", p.source_ref),
                ]:
                    operations[key].append(
                        ReplaceOne({"_id": p.composition_id}, doc, upsert=True)
                        if doc is not None
                        else DeleteMany({"_id": p.composition_id})
                    )
                operations["projection_state"].append(
                    ReplaceOne({"_id": p.composition_id}, state, upsert=True)
                )
            for key, ops in operations.items():
                if ops:
                    self.collection(key).bulk_write(ops, ordered=True, session=session)
            rollups = [
                UpdateOne(
                    {"_id": key},
                    {
                        "$setOnInsert": {"context": dimensions[key]},
                        "$inc": {"metrics.compositions": delta},
                    },
                    upsert=True,
                )
                for key, delta in deltas.items()
                if delta
            ]
            if rollups:
                self.collection("activity_rollups").bulk_write(
                    rollups, ordered=True, session=session
                )
            return results

        # Replica-set/sharded transactions are mandatory: no non-atomic fallback.
        for attempt in range(3):
            try:
                with self.db.client.start_session() as session:
                    return session.with_transaction(
                        transact,
                        read_concern=ReadConcern("snapshot"),
                        write_concern=WriteConcern("majority"),
                    )
            except DuplicateKeyError:
                if attempt == 2:
                    raise

    def merge_patients(self, source_id, target_id, *, batch_size=500):
        """Move already projected ownership, with no clinical/version changes.

        The caller resolves its persistent merge map and serializes merges after
        ALL stream/backfill writers have drained. Each update is atomic per document;
        readers may observe partial progress. Retrying selects only remaining rows.
        Counts describe this invocation, not work committed by an earlier attempt.
        """
        from .converter import source_id as normalize_id

        source_id, target_id = normalize_id(source_id), normalize_id(target_id)
        if type(batch_size) is not int or not 1 <= batch_size <= 10000:
            raise ValueError("Use a merge batch size of 1–10000")
        result = {"source_id": source_id, "target_id": target_id,
                  "compositions": 0, "facts": 0, "activity": 0, "patients": 0}
        if source_id == target_id:
            return result
        self.ensure_binding()
        owner = {"context.patient_id": source_id}
        # A legacy full-image hash cannot prove that a changed patient is the only
        # changed field. Require verified replay before moving any old receipts.
        cursor = self.collection("activity").find(owner, {"_id": 1})
        pending = []
        def check_legacy(ids):
            if self.collection("projection_state").find_one({
                "_id": {"$in": ids}, "fingerprint_version": {"$ne": 2}
            }):
                raise ValueError("Replay legacy projections with this wheel before merging patients")
        for row in cursor:
            pending.append(row["_id"])
            if len(pending) == batch_size:
                check_legacy(pending)
                pending = []
        if pending:
            check_legacy(pending)
        exists = (self.collection("patients").find_one({"_id": source_id})
                  or self.collection("activity").find_one(owner, {"_id": 1})
                  or self.collection("facts").find_one(owner, {"_id": 1}))
        if not exists:
            return result
        # Never overwrite the surviving patient's MPI metadata or copy the losing
        # patient's metadata to a different identity.
        self.collection("patients").update_one(
            {"_id": target_id}, {"$setOnInsert": {"snapshot": {
                "metadata_available": False, "source": "Awaiting target MPI metadata"}}},
            upsert=True,
        )
        for key in ("facts", "activity"):
            while True:
                rows = list(self.collection(key).find(owner, {"_id": 1}).limit(batch_size))
                if not rows:
                    break
                ids = [row["_id"] for row in rows]
                fields = {"context.patient_id": {"$literal": target_id}}
                if key == "facts":
                    fields["context.subject_id"] = {"$cond": [
                        {"$eq": ["$context.subject_id", {"$literal": source_id}]},
                        {"$literal": target_id}, "$context.subject_id",
                    ]}
                updated = self.collection(key).update_many(
                    {**owner, "_id": {"$in": ids}}, [{"$set": fields}]
                )
                result[key] += updated.modified_count
        # Receipts hold ownership separately from the clinical fingerprint. A crash
        # between collections is repaired by the same source-id predicate on retry.
        while True:
            rows = list(self.collection("projection_state").find(
                {"patient_id": source_id}, {"_id": 1}).limit(batch_size))
            if not rows:
                break
            self.collection("projection_state").update_many(
                {"patient_id": source_id, "_id": {"$in": [r["_id"] for r in rows]}},
                {"$set": {"patient_id": target_id}},
            )
        result["compositions"] = result["activity"]
        result["patients"] = self.collection("patients").delete_one({"_id": source_id}).deleted_count
        return result

    def upsert_patient(self, document):
        """Patient snapshots are a separate input, never copied into every fact."""
        from pymongo.errors import DuplicateKeyError

        if not document.get("_id") or not isinstance(
            document.get("snapshot", {}).get("as_of"), datetime
        ):
            raise ValueError("Patient snapshot needs _id and a BSON as_of date")
        self.ensure_binding()
        try:
            result = self.collection("patients").replace_one(
                {
                    "_id": document["_id"],
                    "$or": [
                        {"snapshot.as_of": {"$lt": document["snapshot"]["as_of"]}},
                        {"snapshot.as_of": {"$exists": False}},
                        {"snapshot.metadata_available": False},
                    ],
                },
                deepcopy(document),
                upsert=True,
            )
            return (
                "written"
                if result.modified_count or result.upserted_id
                else "unchanged"
            )
        except DuplicateKeyError:
            current = self.collection("patients").find_one({"_id": document["_id"]})
            if (
                current["snapshot"]["as_of"] == document["snapshot"]["as_of"]
                and current != document
            ):
                raise ValueError("Conflicting patient snapshot at the same timestamp")
            return "stale_or_unchanged"
