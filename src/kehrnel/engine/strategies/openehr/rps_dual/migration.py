"""Bounded, reversible migration of stored reverse paths into shadow collections.

Clinical envelopes and node data are copied without re-serializing them through
RM models. This also supports synthetic stores that have no canonical copy.
Activation/cutover is a separate operation after verification and index readiness.
"""
from __future__ import annotations

from copy import deepcopy
from hashlib import sha256
from itertools import zip_longest
from typing import Iterable

from bson import BSON
from pymongo import ReplaceOne


class MigrationError(ValueError):
    pass


def dictionary_tokens(dictionary: dict) -> set[str]:
    """Collect assigned tokens without treating sequence counters as codes."""
    result: set[str] = set()
    def visit(value):
        if isinstance(value, dict):
            for key, item in value.items():
                if key in {"_id", "_min", "_max", "at_orig"}:
                    continue
                visit(item)
        elif isinstance(value, (str, int)) and not isinstance(value, bool):
            result.add(str(value))
    visit(dictionary)
    return result


def rewrite_path(path: str, *, source_separators: Iterable[str], target_separator: str,
                 tokens: set[str]) -> str:
    if not isinstance(path, str) or not path:
        raise MigrationError("Every stored node must have a nonempty string path")
    if target_separator not in {":", ".", "/", "|", "~"}:
        raise MigrationError("Unsupported target separator")
    candidates = set()
    if path in tokens:
        candidates.add((path,))
    for separator in source_separators:
        if separator not in {":", ".", "/", "|", "~"}:
            raise MigrationError("Unsupported source separator")
        parts = tuple(path.split(separator))
        if all(part in tokens for part in parts):
            candidates.add(parts)
    if len(candidates) != 1:
        raise MigrationError("Path has unknown tokens or ambiguous source encoding")
    parts = candidates.pop()
    if any(target_separator in part for part in parts):
        raise MigrationError("Target separator collides with an assigned dictionary token")
    return target_separator.join(parts)


def rewrite_document(document: dict, *, nodes_field: str, path_field: str = "p",
                     source_separators=(".", ":"), target_separator=":", tokens: set[str]):
    result = deepcopy(document)
    nodes = result.get(nodes_field)
    if not isinstance(nodes, list):
        raise MigrationError("Expected the configured clinical/search node array")
    for node in nodes:
        if not isinstance(node, dict):
            raise MigrationError("Stored nodes must be objects")
        node[path_field] = rewrite_path(node.get(path_field), source_separators=source_separators,
                                       target_separator=target_separator, tokens=tokens)
    return result


def copy_indexes(source, target):
    for index in source.list_indexes():
        if index["name"] == "_id_":
            continue
        options = {key: value for key, value in index.items()
                   if key not in {"v", "key", "ns", "background"}}
        target.create_index(list(index["key"].items()), **options)


def migrate_collection(source, target, *, transform=lambda doc: doc, batch_size=25, max_batch_bytes=8 * 1024 * 1024):
    """Copy/verify one shadow collection. Never delete/overwrite a source.

    Re-running replaces the same destination IDs; unexpected destination IDs fail
    verification. The caller must own the shadow namespace and exclude writers.
    """
    if source.full_name == target.full_name:
        raise MigrationError("Source and target must be different collections")
    if not isinstance(batch_size, int) or not 1 <= batch_size <= 100:
        raise MigrationError("Batch size must be between 1 and 100")
    if not isinstance(max_batch_bytes, int) or max_batch_bytes < 1:
        raise MigrationError("Byte budget must be positive")
    digest = sha256()
    count = 0
    pending_bytes = 0
    pending = []
    # BSON order remains intact; stable _id ordering makes the fingerprint repeatable.
    for document in source.find({}).sort("_id", 1).batch_size(batch_size):
        expected = transform(document)
        if expected.get("_id") != document.get("_id"):
            raise MigrationError("Migration must preserve document identifiers")
        encoded = BSON.encode(expected)
        if pending and pending_bytes + len(encoded) > max_batch_bytes:
            target.bulk_write(pending, ordered=True)
            pending.clear()
            pending_bytes = 0
        digest.update(encoded)
        pending_bytes += len(encoded)
        pending.append(ReplaceOne({"_id": document["_id"]}, expected, upsert=True))
        count += 1
        if len(pending) >= batch_size or pending_bytes >= max_batch_bytes:
            target.bulk_write(pending, ordered=True)
            pending.clear()
            pending_bytes = 0
    if pending:
        target.bulk_write(pending, ordered=True)
    copy_indexes(source, target)
    result = verify_collection(source, target, transform=transform, batch_size=batch_size)
    if result != {"count": count, "sha256": digest.hexdigest()}:
        raise MigrationError("Source changed during migration; catch up before cutover")
    return result


def verify_collection(source, target, *, transform=lambda doc: doc, batch_size=25):
    """Read both sides again; a partial or stale shadow is never marked verified."""
    digest = sha256()
    count = 0
    source_cursor = source.find({}).sort("_id", 1).batch_size(batch_size)
    target_cursor = target.find({}).sort("_id", 1).batch_size(batch_size)
    try:
        for document, actual in zip_longest(source_cursor, target_cursor):
            if document is None or actual is None:
                raise MigrationError("Shadow contains unexpected or missing documents")
            expected = transform(document)
            if BSON.encode(actual) != BSON.encode(expected):
                raise MigrationError("Shadow content differs from the current source")
            digest.update(BSON.encode(expected))
            count += 1
    finally:
        source_cursor.close()
        target_cursor.close()
    if target.count_documents({}) != count:
        raise MigrationError("Shadow contains unexpected or missing documents")
    return {"count": count, "sha256": digest.hexdigest()}


def recode_document(document: dict, *, nodes_field: str, code_map: dict[str, int | str],
                    source_separator: str, target_separator: str = ":", path_field: str = "p"):
    """Apply an explicitly recovered dictionary map, including encoded selectors.

    Maps must come from retained dictionaries or independently verified template
    evidence. This function never infers clinical meanings from numeric codes.
    Node order, PI, key paths, values, timestamps and document IDs are retained.
    """
    if not code_map or any(not isinstance(key, str) or not isinstance(value, (str, int))
                           or isinstance(value, bool) for key, value in code_map.items()):
        raise MigrationError("A nonempty explicit code map is required")
    if len({str(value) for value in code_map.values()}) != len(code_map):
        raise MigrationError("A code map cannot collapse distinct source tokens")
    known = set(code_map)
    result = rewrite_document(document, nodes_field=nodes_field, path_field=path_field,
                              source_separators=[source_separator], target_separator=target_separator,
                              tokens=known)
    def token(value):
        key = str(value)
        if key not in code_map:
            raise MigrationError("An encoded selector is missing from the verified code map")
        return code_map[key]
    def rewrite_data(value):
        if not isinstance(value, dict):
            if isinstance(value, list):
                for item in value: rewrite_data(item)
            return
        for key, item in list(value.items()):
            if key in {"archetype_node_id", "ani"} and isinstance(item, (int, str)):
                value[key] = token(item)
            elif key in {"archetype_details", "ad"} and isinstance(item, dict):
                for aid_key in ("archetype_id", "ai"):
                    aid = item.get(aid_key)
                    if isinstance(aid, (int, str)):
                        item[aid_key] = token(aid)
                rewrite_data(item)
            elif isinstance(item, (dict, list)):
                rewrite_data(item)
    for node in result[nodes_field]:
        parts = node[path_field].split(target_separator)
        mapped = [str(token(part)) for part in parts]
        if any(target_separator in part for part in mapped):
            raise MigrationError("Target token contains the configured separator")
        node[path_field] = target_separator.join(mapped)
        if "anc" in node:
            if not isinstance(node["anc"], list):
                raise MigrationError("Expected an ancestor token array")
            # Ancestor arrays keep their existing string/integer representation.
            node["anc"] = [str(token(item)) if isinstance(item, str) else token(item) for item in node["anc"]]
        rewrite_data(node.get("data"))
    return result
