"""Bounded worker-local query artifacts; no clinical result caching."""

from __future__ import annotations

import asyncio
import os
import sys
from collections import OrderedDict
from copy import deepcopy
from hashlib import sha256
from threading import RLock
from time import monotonic
from uuid import uuid4
from weakref import WeakSet

from .parameters import (
    PreparedQueryError,
    bind_slots,
    sample_input,
    to_slots,
    validate_parameters,
    validate_preparable,
)

COMPILER_REVISION = "openehr-prepared-v10-occurrence-ordering"
_owners = WeakSet()
_owners_lock = RLock()


def invalidate_query_metadata():
    """Forget worker-local derived plans after a successful dictionary write."""
    with _owners_lock:
        owners = list(_owners)
    for owner in owners:
        for cache in (owner.metadata, owner.plans, owner.prepared):
            cache.clear()


def fingerprint(value):
    from bson.json_util import CANONICAL_JSON_OPTIONS, dumps

    return sha256(
        dumps(value, sort_keys=True, json_options=CANONICAL_JSON_OPTIONS).encode()
    ).hexdigest()


def _size(value, seen=None):
    seen = seen if seen is not None else set()
    if id(value) in seen:
        return 0
    seen.add(id(value))
    size = sys.getsizeof(value)
    if isinstance(value, dict):
        size += sum(_size(k, seen) + _size(v, seen) for k, v in value.items())
    elif isinstance(value, (list, tuple)):
        size += sum(_size(v, seen) for v in value)
    return size


class ArtifactCache:
    def __init__(
        self, max_entries=256, max_bytes=32 * 1024 * 1024, ttl=300.0, clock=monotonic
    ):
        self.max_entries, self.max_bytes, self.ttl, self.clock = (
            max_entries,
            max_bytes,
            ttl,
            clock,
        )
        self.entries = OrderedDict()
        self.bytes = 0
        self.inflight = {}
        self.lock = RLock()
        self.generation = 0
        self.counters = {"hits": 0, "misses": 0, "waits": 0, "evictions": 0}

    def get(self, key):
        with self.lock:
            entry = self.entries.get(key)
            if entry and entry[0] > self.clock():
                self.entries.move_to_end(key)
                self.counters["hits"] += 1
                return deepcopy(entry[2])
            if entry:
                self.bytes -= self.entries.pop(key)[1]
            self.counters["misses"] += 1
            return None

    def put(self, key, value):
        snapshot = deepcopy(value)
        size = _size(snapshot)
        if self.max_entries <= 0 or size > self.max_bytes:
            return False
        with self.lock:
            old = self.entries.pop(key, None)
            if old:
                self.bytes -= old[1]
            while self.entries and (
                len(self.entries) >= self.max_entries
                or self.bytes + size > self.max_bytes
            ):
                _, removed = self.entries.popitem(last=False)
                self.bytes -= removed[1]
                self.counters["evictions"] += 1
            self.entries[key] = (self.clock() + self.ttl, size, snapshot)
            self.bytes += size
        return True

    async def get_or_build(self, key, builder):
        value = self.get(key)
        if value is not None:
            return value, "hit"
        if self.max_entries <= 0:
            return await builder(), "disabled"
        loop = asyncio.get_running_loop()
        with self.lock:
            flight_key = (loop, key, self.generation)
            task = self.inflight.get(flight_key)
            if task is None:
                if len(self.inflight) >= 256:
                    raise PreparedQueryError(
                        "Query compilation is busy; retry later",
                        "QUERY_COMPILATION_BUSY",
                        429,
                    )
                generation = self.generation

                async def build():
                    try:
                        result = await builder()
                        with self.lock:
                            if generation == self.generation:
                                self.put(key, result)
                        return result
                    finally:
                        with self.lock:
                            self.inflight.pop(flight_key, None)

                task = loop.create_task(build())
                task.add_done_callback(
                    lambda done: done.exception() if not done.cancelled() else None
                )
                self.inflight[flight_key] = task
                status = "miss"
            else:
                status = "wait"
                self.counters["waits"] += 1
        return deepcopy(await asyncio.shield(task)), status

    def clear(self):
        with self.lock:
            self.entries.clear()
            self.bytes = 0
            self.generation += 1


class QueryArtifacts:
    def __init__(self, *, entries=256, ttl=300.0, metadata_ttl=30.0, max_bytes=8 * 1024 * 1024, clock=monotonic):
        self.parsed = ArtifactCache(entries, max_bytes=max_bytes, ttl=ttl, clock=clock)
        self.plans = ArtifactCache(entries, max_bytes=max_bytes, ttl=ttl, clock=clock)
        self.metadata = ArtifactCache(32, max_bytes=max_bytes, ttl=metadata_ttl, clock=clock)
        self.prepared = ArtifactCache(entries, max_bytes=max_bytes, ttl=ttl, clock=clock)
        with _owners_lock:
            _owners.add(self)

    def parse(self, text, parser, profile):
        if (
            not isinstance(text, str)
            or not text.strip()
            or len(text.encode()) > 256 * 1024
        ):
            raise PreparedQueryError("AQL must be nonempty and at most 256 KiB")
        key = fingerprint([COMPILER_REVISION, profile, text])
        ast = self.parsed.get(key)
        if ast is None:
            ast = parser(text)
            self.parsed.put(key, ast)
        return ast

    async def prepare(self, *, scope, revision, ast, types, compile, options=None):
        validate_preparable(ast, types)
        inputs = {name: sample_input(name, kind) for name, kind in types.items()}
        plan = await compile(inputs)
        found = set()
        template = to_slots(plan, found)
        if found != set(types):
            raise PreparedQueryError(
                "The compiler cannot preserve all parameter bindings for this query",
                "PREPARED_QUERY_UNSUPPORTED",
            )
        # Require bindings to survive in the executable pipeline, not just diagnostics.
        pipeline_found = set()
        to_slots(plan.get("pipeline", []), pipeline_found)
        if pipeline_found != set(types):
            raise PreparedQueryError(
                "A parameter was transformed into query structure; use ordinary execution",
                "PREPARED_QUERY_UNSUPPORTED",
            )
        token = uuid4().hex
        record = {
            "scope": scope,
            "revision": revision,
            "types": dict(types),
            "template": template,
            "ast": deepcopy(ast),
            "options": deepcopy(options or {}),
        }
        if not self.prepared.put(token, record):
            raise PreparedQueryError(
                "Prepared query exceeds worker cache capacity", status=413
            )
        return {
            "preparedQueryId": token,
            "parameterTypes": dict(types),
            "expiresInSeconds": self.prepared.ttl,
            "workerLocal": True,
            "compilerRevision": COMPILER_REVISION,
        }

    def lookup(self, token, scope):
        if not isinstance(token, str) or len(token) != 32:
            raise PreparedQueryError(
                "Prepared query not found", "PREPARED_QUERY_NOT_FOUND", 404
            )
        record = self.prepared.get(token)
        if record is None or record["scope"] != scope:
            raise PreparedQueryError(
                "Prepared query not found; prepare it again on this worker",
                "PREPARED_QUERY_NOT_FOUND",
                404,
            )
        return record

    def bind(self, token, *, scope, revision, parameters):
        record = self.lookup(token, scope)
        if record["revision"] != revision:
            raise PreparedQueryError(
                "Query configuration or metadata changed; prepare again",
                "PREPARED_QUERY_STALE",
                409,
            )
        values = validate_parameters(record["types"], parameters)
        return bind_slots(record["template"], values), record

    def clear(self):
        for cache in (self.parsed, self.plans, self.metadata, self.prepared):
            cache.clear()


def artifacts_for(owner):
    artifacts = getattr(owner, "_openehr_query_artifacts", None)
    if not isinstance(artifacts, QueryArtifacts):
        byte_budget = int(os.getenv("KEHRNEL_QUERY_CACHE_MAX_BYTES", str(8 * 1024 * 1024)))
        artifacts = QueryArtifacts(
            max_bytes=max(1024 * 1024, min(32 * 1024 * 1024, byte_budget)),
            entries=max(
                0, min(4096, int(os.getenv("KEHRNEL_QUERY_CACHE_ENTRIES", "256")))
            ),
            ttl=max(1, min(3600, float(os.getenv("KEHRNEL_QUERY_CACHE_TTL", "300")))),
            metadata_ttl=max(
                0, min(300, float(os.getenv("KEHRNEL_QUERY_METADATA_TTL", "30")))
            ),
        )
        owner._openehr_query_artifacts = artifacts
    return artifacts
