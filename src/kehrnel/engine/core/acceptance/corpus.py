"""The run's corpus and the reference evaluators that derive expected answers from it.

The corpus is produced by the strategy's own generator op into a dedicated
canonical collection of the test store. Expected AQL answers are computed
here by walking the canonical compositions directly, so an expectation never
comes from the query engine under test.
"""
from __future__ import annotations

import re
from dataclasses import dataclass
from typing import Any, Callable, Dict, Iterable, List, Optional

CORPUS_COLLECTION = "_kehrnel_acceptance_corpus"

_SEGMENT = re.compile(r"^([A-Za-z_][A-Za-z0-9_]*)(?:\[(.+)\])?$")


SHAPING_FIELD = "acceptance"  # marker the shaping step writes on a corpus document


@dataclass(frozen=True)
class CorpusRecord:
    ehr_id: str
    template_id: str
    composition: Dict[str, Any]
    uid: Optional[str] = None            # composition id (versioned object uid), as the generator wrote it
    version: int = 1                     # number of versions the shaping step left behind
    version_uid: Optional[str] = None    # latest version uid, known once the shaping step touched it
    previous_uid: Optional[str] = None   # version uid before the last update
    deleted: bool = False                # removed through the native API by the shaping step
    envelope: Optional[Dict[str, Any]] = None  # source envelope an operation pack published (without the body)


class CorpusInventory:
    """The corpus as the reference evaluators see it: live records by default, history on request."""

    def __init__(self, records: Iterable[CorpusRecord]):
        self.records: List[CorpusRecord] = list(records)

    @classmethod
    def from_documents(cls, documents: Iterable[Dict[str, Any]]) -> "CorpusInventory":
        records = []
        for document in documents:
            composition = document.get("canonicalJSON") or document.get("composition") or {}
            if not isinstance(composition, dict):
                continue
            template_id = document.get("template_id") or first(rm_path_values(composition, "archetype_details/template_id/value"))
            # The generator keys each canonical document by the composition id it
            # gave the store; a uid inside the body is only a fallback.
            uid = document.get("_id") or first(rm_path_values(composition, "uid/value"))
            if isinstance(uid, str) and "::" in uid:
                uid = uid.split("::", 1)[0]
            shaping = document.get(SHAPING_FIELD) if isinstance(document.get(SHAPING_FIELD), dict) else {}
            records.append(CorpusRecord(
                ehr_id=str(document.get("ehr_id") or ""),
                template_id=str(template_id or ""),
                composition=composition,
                uid=str(uid) if uid else None,
                version=int(shaping.get("version") or 1),
                version_uid=shaping.get("version_uid"),
                previous_uid=shaping.get("previous_uid"),
                deleted=bool(shaping.get("deleted")),
                envelope=document.get("envelope") if isinstance(document.get("envelope"), dict) else None,
            ))
        return cls(records)

    def document(self, record: CorpusRecord) -> Dict[str, Any]:
        """The source envelope of a record as an operation would receive it, body included."""
        envelope = dict(record.envelope or {"_id": record.uid, "ehr_id": record.ehr_id, "template_name": record.template_id, "template_id": record.template_id})
        envelope["composition_version"] = record.version
        envelope["canonicalJSON"] = record.composition
        return envelope

    def __len__(self) -> int:
        return len(self.live)

    @property
    def live(self) -> List[CorpusRecord]:
        return [record for record in self.records if not record.deleted]

    @property
    def updated(self) -> List[CorpusRecord]:
        return sorted((r for r in self.records if r.version > 1 and not r.deleted), key=lambda r: r.uid or "")

    @property
    def deleted(self) -> List[CorpusRecord]:
        return sorted((r for r in self.records if r.deleted), key=lambda r: r.uid or "")

    @property
    def ehr_ids(self) -> List[str]:
        return sorted({record.ehr_id for record in self.records if record.ehr_id})

    @property
    def template_ids(self) -> List[str]:
        return sorted({record.template_id for record in self.records if record.template_id})

    def select(self, template_id: Optional[str] = None, ehr_id: Optional[str] = None, *, include_deleted: bool = False) -> List[CorpusRecord]:
        rows = self.records if include_deleted else self.live
        if template_id:
            rows = [r for r in rows if r.template_id == template_id]
        if ehr_id:
            rows = [r for r in rows if r.ehr_id == ehr_id]
        return rows

    def by_template(self) -> Dict[str, int]:
        counts: Dict[str, int] = {}
        for record in self.live:
            counts[record.template_id] = counts.get(record.template_id, 0) + 1
        return counts

    def describe(self) -> Dict[str, Any]:
        return {
            "compositions": len(self.live),
            "patients": len(self.ehr_ids),
            "templates": self.by_template(),
            "updated": len(self.updated),
            "deleted": len(self.deleted),
        }


async def load_inventory(db, collection: str = CORPUS_COLLECTION) -> CorpusInventory:
    cursor = db[collection].find({}, {"_id": 1, "ehr_id": 1, "template_id": 1, "canonicalJSON": 1, "envelope": 1, SHAPING_FIELD: 1})
    documents = await cursor.to_list(None)
    return CorpusInventory.from_documents(documents)


# --- a small walker over canonical RM JSON ---------------------------------

def _matches(node: Any, predicate: str) -> bool:
    if not isinstance(node, dict):
        return False
    predicate = predicate.strip()
    parts = [p.strip() for p in predicate.split(",")]
    node_id = parts[0]
    if node_id and node_id.strip("'\"") != node_id:
        return str((node.get("name") or {}).get("value")) == node_id.strip("'\"")
    if node_id and str(node.get("archetype_node_id")) != node_id:
        return False
    if len(parts) > 1:
        wanted = parts[1].strip("'\"")
        return str((node.get("name") or {}).get("value")) == wanted
    return True


def rm_path_values(node: Any, path: str) -> List[Any]:
    """All values reached by an openEHR-style path such as ``context/start_time/value``.

    Supports attribute steps and predicates on archetype node id and name
    (``items[at0007]``, ``items[openEHR-EHR-CLUSTER.x.v0]``, ``items[at0001,'Name']``).
    Lists fan out. Missing steps yield nothing.
    """
    current: List[Any] = [node]
    for raw in [s for s in str(path).strip("/").split("/") if s]:
        match = _SEGMENT.match(raw)
        if not match:
            return []
        attribute, predicate = match.group(1), match.group(2)
        following: List[Any] = []
        for item in current:
            if not isinstance(item, dict):
                continue
            value = item.get(attribute)
            candidates = value if isinstance(value, list) else ([value] if value is not None else [])
            for candidate in candidates:
                if predicate is None or _matches(candidate, predicate):
                    following.append(candidate)
        current = following
    return current


def first(values: List[Any]) -> Any:
    return values[0] if values else None


# --- reference evaluators ---------------------------------------------------

Evaluator = Callable[[CorpusInventory, Dict[str, Any]], Dict[str, Any]]


def _count_compositions(inventory: CorpusInventory, args: Dict[str, Any]) -> Dict[str, Any]:
    rows = inventory.select(args.get("template_id"), args.get("ehr_id"))
    return {"rows": [[len(rows)]], "ordered": False}


def _distinct_ehr_count(inventory: CorpusInventory, args: Dict[str, Any]) -> Dict[str, Any]:
    rows = inventory.select(args.get("template_id"))
    return {"rows": [[len({r.ehr_id for r in rows})]], "ordered": False}


def _distinct_ehr_ids(inventory: CorpusInventory, args: Dict[str, Any]) -> Dict[str, Any]:
    rows = inventory.select(args.get("template_id"))
    return {"rows": [[ehr_id] for ehr_id in sorted({r.ehr_id for r in rows})], "ordered": False}


def _compositions_ordered(inventory: CorpusInventory, args: Dict[str, Any]) -> Dict[str, Any]:
    """Rows ``[ehrId, <order value>]`` ordered by a path, as ``ORDER BY … LIMIT n`` would return."""
    path = str(args.get("order_path") or "context/start_time/value")
    descending = bool(args.get("descending", True))
    limit = args.get("limit")
    rows = []
    for record in inventory.select(args.get("template_id"), args.get("ehr_id")):
        value = first(rm_path_values(record.composition, path))
        rows.append([record.ehr_id, value])
    rows.sort(key=lambda row: (row[1] is None, str(row[1]) if row[1] is not None else ""), reverse=descending)
    if descending:
        # None sorts last in both directions.
        rows = [r for r in rows if r[1] is not None] + [r for r in rows if r[1] is None]
    candidates = list(rows)
    if isinstance(limit, int) and limit > 0:
        rows = rows[:limit]
    # ``candidates`` lets the judge accept any valid cut among rows that tie on
    # the order value: ORDER BY … LIMIT n is not deterministic across ties.
    return {"rows": rows, "candidates": candidates, "ordered": True, "order_column": 1, "descending": descending}


def _count_where_path_equals(inventory: CorpusInventory, args: Dict[str, Any]) -> Dict[str, Any]:
    path = str(args.get("path") or "")
    wanted = args.get("value")
    count = 0
    for record in inventory.select(args.get("template_id")):
        if any(str(v) == str(wanted) for v in rm_path_values(record.composition, path)):
            count += 1
    return {"rows": [[count]], "ordered": False}


def _distinct_values(inventory: CorpusInventory, args: Dict[str, Any]) -> Dict[str, Any]:
    path = str(args.get("path") or "")
    values = set()
    for record in inventory.select(args.get("template_id")):
        for value in rm_path_values(record.composition, path):
            if value is not None and not isinstance(value, (dict, list)):
                values.add(value)
    return {"rows": [[v] for v in sorted(values, key=str)], "ordered": False}


def _composition_uids(inventory: CorpusInventory, args: Dict[str, Any]) -> Dict[str, Any]:
    """Composition ids, sorted; ``offset``/``limit`` mirror ``OFFSET``/``LIMIT`` (or ``offset``/``fetch``) on a uid-ordered query."""
    # c/uid/value is the version uid (OBJECT_VERSION_ID); the base id is a fallback for corpora without one.
    rows = sorted([r.version_uid or r.uid] for r in inventory.select(args.get("template_id"), args.get("ehr_id")) if r.uid)
    offset = int(args.get("offset") or 0)
    limit = args.get("limit")
    if offset:
        rows = rows[offset:]
    if isinstance(limit, int) and limit > 0:
        rows = rows[:limit]
    return {"rows": rows, "ordered": False}


def _analytics_group_count(inventory: CorpusInventory, args: Dict[str, Any]) -> Dict[str, Any]:
    """Rows ``[group, value]`` as the analytics ``activity`` view answers them.

    ``measure`` is ``compositions`` (live compositions) or ``patients`` (distinct
    owners of live compositions); ``group_by`` is ``all`` or ``template_name``.
    Deleted compositions are gone and an updated one counts once, which is the
    projection agreement the operation pack checks.
    """
    measure = str(args.get("measure") or "compositions")
    group_by = str(args.get("group_by") or "all")
    records = inventory.select(args.get("template_id"), args.get("ehr_id"))
    groups: Dict[str, List[CorpusRecord]] = {}
    for record in records:
        key = "All" if group_by == "all" else record.template_id
        groups.setdefault(key, []).append(record)
    rows = []
    for key in sorted(groups):
        members = groups[key]
        value = len({r.ehr_id for r in members}) if measure == "patients" else len(members)
        rows.append([key, value])
    return {"rows": rows, "ordered": False}


EVALUATORS: Dict[str, Evaluator] = {
    "analytics_group_count": _analytics_group_count,
    "count_compositions": _count_compositions,
    "distinct_ehr_count": _distinct_ehr_count,
    "distinct_ehr_ids": _distinct_ehr_ids,
    "compositions_ordered": _compositions_ordered,
    "count_where_path_equals": _count_where_path_equals,
    "distinct_values": _distinct_values,
    "composition_uids": _composition_uids,
}


def evaluate_reference(inventory: CorpusInventory, ref: str, args: Optional[Dict[str, Any]] = None) -> Dict[str, Any]:
    evaluator = EVALUATORS.get(str(ref))
    if evaluator is None:
        raise KeyError(f"unknown reference evaluator {ref!r}")
    return evaluator(inventory, dict(args or {}))


def resolve_corpus_object(inventory: CorpusInventory, name: str) -> Optional[Dict[str, Any]]:
    """Whole documents a scenario may borrow: ``corpus:document:<n>`` (n-th live
    record), ``corpus:updated:document:<n>`` and ``corpus:deleted:document:<n>``,
    each as the source envelope with the body and the current version."""
    parts = name.split(":")
    if len(parts) == 3 and parts[0] == "corpus" and parts[1] == "document" and parts[2].isdigit():
        records = sorted(inventory.live, key=lambda r: r.uid or "")
    elif len(parts) == 4 and parts[0] == "corpus" and parts[1] in ("updated", "deleted") and parts[2] == "document" and parts[3].isdigit():
        records = inventory.updated if parts[1] == "updated" else inventory.deleted
    else:
        return None
    index = int(parts[-1])
    if index >= len(records):
        return None
    return inventory.document(records[index])


def resolve_corpus_placeholder(inventory: CorpusInventory, name: str) -> Optional[str]:
    """Values a scenario may borrow from the corpus.

    ``corpus:ehr_id:<n>`` the n-th patient id in sorted order; ``corpus:template:<n>``
    likewise. ``corpus:updated:<field>:<n>`` and ``corpus:deleted:<field>:<n>`` name
    the n-th composition the shaping step updated or deleted, where ``field`` is
    ``ehr`` (its EHR id), ``uid`` (its versioned object uid), ``version`` (its latest
    version uid) or ``previous`` (the version uid before the last update).
    """
    parts = name.split(":")
    if len(parts) == 3 and parts[1] == "ehr_id" and parts[2].isdigit():
        ids = inventory.ehr_ids
        index = int(parts[2])
        return ids[index] if index < len(ids) else None
    if len(parts) == 3 and parts[1] == "template" and parts[2].isdigit():
        ids = inventory.template_ids
        index = int(parts[2])
        return ids[index] if index < len(ids) else None
    if len(parts) == 4 and parts[1] in ("updated", "deleted") and parts[3].isdigit():
        records = inventory.updated if parts[1] == "updated" else inventory.deleted
        index = int(parts[3])
        if index >= len(records):
            return None
        record = records[index]
        return {"ehr": record.ehr_id, "uid": record.uid, "version": record.version_uid, "previous": record.previous_uid}.get(parts[2])
    return None
