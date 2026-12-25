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


@dataclass(frozen=True)
class CorpusRecord:
    ehr_id: str
    template_id: str
    composition: Dict[str, Any]
    uid: Optional[str] = None


class CorpusInventory:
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
            uid = first(rm_path_values(composition, "uid/value"))
            records.append(CorpusRecord(ehr_id=str(document.get("ehr_id") or ""), template_id=str(template_id or ""), composition=composition, uid=str(uid) if uid else None))
        return cls(records)

    def __len__(self) -> int:
        return len(self.records)

    @property
    def ehr_ids(self) -> List[str]:
        return sorted({record.ehr_id for record in self.records if record.ehr_id})

    @property
    def template_ids(self) -> List[str]:
        return sorted({record.template_id for record in self.records if record.template_id})

    def select(self, template_id: Optional[str] = None, ehr_id: Optional[str] = None) -> List[CorpusRecord]:
        rows = self.records
        if template_id:
            rows = [r for r in rows if r.template_id == template_id]
        if ehr_id:
            rows = [r for r in rows if r.ehr_id == ehr_id]
        return rows

    def by_template(self) -> Dict[str, int]:
        counts: Dict[str, int] = {}
        for record in self.records:
            counts[record.template_id] = counts.get(record.template_id, 0) + 1
        return counts

    def describe(self) -> Dict[str, Any]:
        return {"compositions": len(self.records), "patients": len(self.ehr_ids), "templates": self.by_template()}


async def load_inventory(db, collection: str = CORPUS_COLLECTION) -> CorpusInventory:
    cursor = db[collection].find({}, {"ehr_id": 1, "template_id": 1, "canonicalJSON": 1})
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
    rows = [[r.uid] for r in inventory.select(args.get("template_id"), args.get("ehr_id")) if r.uid]
    return {"rows": sorted(rows), "ordered": False}


EVALUATORS: Dict[str, Evaluator] = {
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


def resolve_corpus_placeholder(inventory: CorpusInventory, name: str) -> Optional[str]:
    """``corpus:ehr_id:<n>`` → the n-th patient id in sorted order; ``corpus:template:<n>`` likewise."""
    parts = name.split(":")
    if len(parts) == 3 and parts[1] == "ehr_id" and parts[2].isdigit():
        ids = inventory.ehr_ids
        index = int(parts[2])
        return ids[index] if index < len(ids) else None
    if len(parts) == 3 and parts[1] == "template" and parts[2].isdigit():
        ids = inventory.template_ids
        index = int(parts[2])
        return ids[index] if index < len(ids) else None
    return None
