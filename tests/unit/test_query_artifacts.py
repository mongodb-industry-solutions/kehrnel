import asyncio
from copy import deepcopy
from types import SimpleNamespace

import pytest
from fastapi import FastAPI, HTTPException, Request

from kehrnel.engine.core.errors import KehrnelError
from kehrnel.engine.core.types import StrategyContext
from kehrnel.engine.core.runtime import _add_query_transform_timing
from kehrnel.engine.domains.openehr.query_cache.cache import (
    ArtifactCache,
    QueryArtifacts,
    artifacts_for,
)
from kehrnel.engine.domains.openehr.query_cache.parameters import (
    ParameterSlot,
    PreparedQueryError,
    bind_slots,
    validate_parameters,
)
from kehrnel.engine.strategies.openehr.rps_dual.strategy import (
    MANIFEST,
    RPSDualStrategy,
)

AQL = "SELECT c/uid/value AS uid FROM EHR e CONTAINS COMPOSITION c WHERE e/ehr_id/value = $ehr LIMIT 10"


class Collection:
    def __init__(self):
        self.reads = 0
        self.doc = None

    async def find_one(self, *args, **kwargs):
        self.reads += 1
        return self.doc

    async def count_documents(self, *args):
        pytest.fail("Query execution must not count a collection")

    def find(self, *args):
        return self

    def limit(self, *args):
        return self

    async def to_list(self, *args, **kwargs):
        return []


class DB(dict):
    def __missing__(self, name):
        self[name] = Collection()
        return self[name]


class Storage:
    def __init__(self):
        self.db = DB()
        self.calls = []

    async def find_one(self, collection, flt):
        return await self.db[collection].find_one(flt)

    async def aggregate(self, collection, pipeline):
        self.calls.append(deepcopy(pipeline))
        await asyncio.sleep(0)
        return [{"uid": "result"}]


@pytest.fixture
def runtime_case():
    storage = Storage()
    ctx = StrategyContext(
        environment_id="tenant-a",
        config=deepcopy(MANIFEST.default_config),
        adapters={"storage": storage},
        manifest=MANIFEST,
        meta={},
    )
    return RPSDualStrategy(), ctx, storage


@pytest.mark.asyncio
async def test_single_flight_snapshot_eviction_expiry_and_failures():
    now = [0]
    cache = ArtifactCache(max_entries=1, ttl=2, clock=lambda: now[0])
    calls = 0

    async def build():
        nonlocal calls
        calls += 1
        await asyncio.sleep(0)
        return {"v": []}

    values = await asyncio.gather(*(cache.get_or_build("a", build) for _ in range(10)))
    assert calls == 1
    values[0][0]["v"].append("mutation")
    assert cache.get("a") == {"v": []}
    cache.put("b", {"new": True})
    assert cache.get("a") is None
    now[0] = 3
    assert cache.get("b") is None
    assert not ArtifactCache(max_bytes=1).put("x", {"large": "payload"})

    async def fail():
        raise ValueError("failure")

    with pytest.raises(ValueError):
        await cache.get_or_build("bad", fail)
    assert "bad" not in cache.entries
    assert not cache.inflight


@pytest.mark.asyncio
async def test_clear_during_build_and_cancelled_waiter():
    cache = ArtifactCache()
    started, release = asyncio.Event(), asyncio.Event()

    async def slow():
        started.set()
        await release.wait()
        return {"old": True}

    old = asyncio.create_task(cache.get_or_build("x", slow))
    await started.wait()
    cache.clear()

    async def fresh():
        return {"new": True}

    assert (await cache.get_or_build("x", fresh))[0] == {"new": True}
    old.cancel()
    with pytest.raises(asyncio.CancelledError):
        await old
    release.set()
    await asyncio.sleep(0)
    await asyncio.sleep(0)
    assert cache.get("x") == {"new": True}
    assert not cache.inflight


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "encoding,values",
    [
        ("string", ["patient-a", "patient-b", "001", "2024-01-01"]),
        ("objectid", ["507f1f77bcf86cd799439011", "507f1f77bcf86cd799439012"]),
        (
            "uuid",
            [
                "8d521378-2616-4f3a-999e-f5f785693bae",
                "8d521378-2616-4f3a-999e-f5f785693baf",
            ],
        ),
    ],
)
async def test_prepared_compiles_once_and_matches_ordinary(
    runtime_case, monkeypatch, encoding, values
):
    strategy, ctx, storage = runtime_case
    ctx.config.setdefault("ids", {})["ehr_id"] = encoding
    prepared = await strategy.prepare_query(
        ctx, {"aql": AQL, "parameterTypes": {"ehr": "identifier"}}
    )
    assert not storage.calls
    expected = [
        (
            await strategy.compile_query(
                ctx, "openehr", {"raw_aql": AQL, "params": {"ehr": value}}
            )
        ).plan["pipeline"]
        for value in values
    ]

    async def forbidden(*args, **kwargs):
        pytest.fail("Prepared execution cannot invoke the compiler")

    monkeypatch.setattr(strategy, "_compile_query_uncached", forbidden)

    async def run(value):
        plan = await strategy.compile_prepared_query(
            ctx,
            {
                "preparedQueryId": prepared["preparedQueryId"],
                "parameters": {"ehr": value},
            },
        )
        await strategy.execute_query(ctx, plan)
        return plan.plan["pipeline"]

    actual = await asyncio.gather(*(run(value) for value in values))
    assert actual == expected
    assert len(storage.calls) == len(values)
    assert actual[0] != actual[1]


@pytest.mark.asyncio
async def test_scope_revision_and_parameter_validation(runtime_case):
    strategy, ctx, storage = runtime_case
    prepared = await strategy.prepare_query(
        ctx, {"aql": AQL, "parameterTypes": {"ehr": "identifier"}}
    )
    payload = {
        "preparedQueryId": prepared["preparedQueryId"],
        "parameters": {"ehr": "p1"},
    }
    ctx.environment_id = "other-tenant"
    with pytest.raises(KehrnelError) as error:
        await strategy.compile_prepared_query(ctx, payload)
    assert error.value.status == 404
    ctx.environment_id = "tenant-a"
    artifacts_for(strategy).metadata.clear()
    storage.db["_shortcuts"].doc = {"items": {"new": "n"}}
    with pytest.raises(KehrnelError) as error:
        await strategy.compile_prepared_query(ctx, payload)
    assert error.value.status == 409
    for bad in (
        {"ehr": None},
        {"ehr": {"$ne": None}},
        {"ehr": ["a"]},
        {},
        {"ehr": "a", "extra": 1},
    ):
        with pytest.raises(PreparedQueryError):
            validate_parameters({"ehr": "identifier"}, bad)
    for types in ({"ehr": []}, {"ehr": "boolean"}):
        with pytest.raises(KehrnelError):
            await strategy.prepare_query(ctx, {"aql": AQL, "parameterTypes": types})


def test_expression_parameters_are_literals_and_typed_dates():
    expr = {"$expr": {"$eq": ["$field", ParameterSlot("value", "string", "value")]}}
    assert bind_slots(expr, {"value": "$anotherField"})["$expr"]["$eq"][1] == {
        "$literal": "$anotherField"
    }
    for kind, invalid in [
        ("integer", True),
        ("integer", 2**64),
        ("number", float("nan")),
        ("number", 2**64),
        ("date", "20240101"),
        ("datetime", "20240101T120000Z"),
        ("date", "2024-99-99"),
        ("datetime", "2024-01-01T12:00:00"),
    ]:
        with pytest.raises(PreparedQueryError):
            validate_parameters({"x": kind}, {"x": invalid})


@pytest.mark.asyncio
async def test_http_cache_and_prepared_preserve_results_and_authorization(monkeypatch):
    from kehrnel.api.domains.openehr.aql import service

    app, db = FastAPI(), DB()
    context = {
        "env_id": "tenant-a",
        "activation": SimpleNamespace(config=deepcopy(MANIFEST.default_config)),
        "synced": {
            "flat_collection": "compositions_rps",
            "search_collection": "compositions_search",
            "codes_collection": "_codes",
            "shortcuts_collection": "_shortcuts",
            "search_enabled": True,
        },
    }
    authorizations, executions = [], []

    async def resolve(request, **kwargs):
        authorizations.append(1)
        return context

    async def execute(**kwargs):
        executions.append(deepcopy(kwargs["pipeline"]))
        return [{"uid": "result"}]

    monkeypatch.setattr(service, "resolve_active_openehr_context", resolve)
    monkeypatch.setattr(service, "execute_aql_query", execute)

    def request():
        return Request(
            {
                "type": "http",
                "method": "POST",
                "path": "/query/aql",
                "headers": [],
                "scheme": "http",
                "server": ("test", 80),
                "app": app,
            }
        )

    r = request()
    one = await service.process_aql_query(
        AQL, "http://test", db, request=r, query_parameters={"ehr": "patient-a"}
    )
    reads = sum(c.reads for c in db.values())
    r = request()
    two = await service.process_aql_query(
        AQL, "http://test", db, request=r, query_parameters={"ehr": "patient-a"}
    )
    assert one.rows == two.rows
    assert r.state._query_plan_cache == "hit"
    assert sum(c.reads for c in db.values()) == reads
    prepared = await service.prepare_aql_query(
        request(), db, {"aql": AQL, "parameterTypes": {"ehr": "identifier"}}
    )
    before = len(executions)
    result = await service.execute_prepared_aql_query(
        request(), db, prepared["preparedQueryId"], {"parameters": {"ehr": "patient-b"}}
    )
    assert result["rows"] == one.rows
    assert len(executions) == before + 1
    assert executions[0] != executions[-1]
    context["env_id"] = "another-tenant"
    with pytest.raises(HTTPException) as error:
        await service.execute_prepared_aql_query(
            request(),
            db,
            prepared["preparedQueryId"],
            {"parameters": {"ehr": "patient-b"}},
        )
    assert error.value.status_code == 404
    assert len(authorizations) >= 5


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "field,kind,values",
    [
        (
            "v/commit_audit/time_committed/value",
            "datetime",
            ["2024-01-01T12:00:00Z", "2025-06-01T14:30:00+02:00"],
        ),
        ("v/commit_audit/time_committed/value", "date", ["2024-01-01", "2025-06-01"]),
        (
            "c/context/other_context/items[at0001]/value/magnitude",
            "number",
            [12.25, -3.5],
        ),
        ("c/context/other_context/items[at0001]/value/magnitude", "integer", [12, 42]),
        (
            "c/context/other_context/items[at0001]/value/value",
            "string",
            ["alpha", "beta"],
        ),
    ],
)
@pytest.mark.parametrize("patient", [True, False])
async def test_scalar_prepared_matches_compilation(
    runtime_case, field, kind, values, patient
):
    strategy, ctx, _ = runtime_case
    query = f"SELECT c/uid/value AS uid FROM EHR e CONTAINS VERSION v CONTAINS COMPOSITION c WHERE {field} >= $value"
    if patient:
        query += " AND e/ehr_id/value = 'patient-a'"
    query += " LIMIT 10"
    prepared = await strategy.prepare_query(
        ctx, {"aql": query, "parameterTypes": {"value": kind}}
    )

    def unwrap(node):
        if isinstance(node, dict):
            if set(node) == {"$literal"}:
                return node["$literal"]
            return {k: unwrap(v) for k, v in node.items()}
        if isinstance(node, list):
            return [unwrap(v) for v in node]
        return node

    for value in values:
        ordinary = await strategy.compile_query(
            ctx, "openehr", {"raw_aql": query, "params": {"value": value}}
        )
        prepared_plan = await strategy.compile_prepared_query(
            ctx,
            {
                "preparedQueryId": prepared["preparedQueryId"],
                "parameters": {"value": value},
            },
        )
        assert unwrap(prepared_plan.plan["pipeline"]) == unwrap(ordinary.plan["pipeline"])


@pytest.mark.asyncio
async def test_exact_plan_cache_scope_and_invalidation(runtime_case, monkeypatch):
    strategy, ctx, storage = runtime_case
    query = {"raw_aql": AQL, "params": {"ehr": "p1"}}
    first = await strategy.compile_query(ctx, "openehr", query)
    reads = sum(c.reads for c in storage.db.values())
    second = await strategy.compile_query(ctx, "openehr", query)
    assert second.explain["query_cache"]["plan"] == "hit"
    assert sum(c.reads for c in storage.db.values()) == reads
    first.plan["pipeline"].clear()
    assert second.plan["pipeline"]
    ctx.meta["query_cache_epoch"] = 1
    third = await strategy.compile_query(ctx, "openehr", query)
    assert third.explain["query_cache"]["plan"] == "miss"
    ctx.config["collections"]["compositions"]["name"] = "new_collection"
    fourth = await strategy.compile_query(ctx, "openehr", query)
    assert fourth.plan["collection"] == "new_collection"


@pytest.mark.asyncio
async def test_transform_timing_includes_parse_and_cache_lookup_per_request(runtime_case, monkeypatch):
    import time

    strategy, ctx, storage = runtime_case
    clock = [100.0]
    monkeypatch.setattr(time, "perf_counter", lambda: clock[0])
    environment = strategy._query_environment
    compile_uncached = strategy._compile_query_uncached
    artifacts = artifacts_for(strategy)
    parse = artifacts.parse
    lookup = artifacts.plans.get_or_build
    compiler_calls = []

    async def load_metadata(*args):
        value = await environment(*args)
        clock[0] += 0.005
        return value

    def parse_aql(*args):
        value = parse(*args)
        clock[0] += 0.007
        return value

    async def compile_plan(*args, **kwargs):
        compiler_calls.append(1)
        value = await compile_uncached(*args, **kwargs)
        clock[0] += 0.011
        return value

    async def lookup_plan(*args):
        value = await lookup(*args)
        clock[0] += 0.003
        return value

    monkeypatch.setattr(strategy, "_query_environment", load_metadata)
    monkeypatch.setattr(strategy, "_compile_query_uncached", compile_plan)
    monkeypatch.setattr(artifacts, "parse", parse_aql)
    monkeypatch.setattr(artifacts.plans, "get_or_build", lookup_plan)
    query = {"raw_aql": AQL, "params": {"ehr": "p1"}}
    first = await strategy.compile_query(ctx, "openehr", query)
    _add_query_transform_timing(first)
    assert first.explain["timings"] == {
        "kehrnel_metadata_ms": 5.0,
        "kehrnel_compile_ms": 11.0,
        "kehrnel_transform_ms": 21.0,
        "kehrnel_query_setup_ms": 26.0,
    }
    second = await strategy.compile_query(ctx, "openehr", query)
    _add_query_transform_timing(second)
    assert second.explain["query_cache"]["plan"] == "hit"
    assert second.explain["timings"] == {
        "kehrnel_metadata_ms": 5.0,
        "kehrnel_compile_ms": 0.0,
        "kehrnel_transform_ms": 10.0,
        "kehrnel_query_setup_ms": 15.0,
    }
    assert len(compiler_calls) == 1
    assert first.explain["timings"]["kehrnel_transform_ms"] == 21.0
    assert not storage.calls
    result = await strategy.execute_query(ctx, second)
    assert len(storage.calls) == 1
    assert result.explain["timings"]["kehrnel_transform_ms"] == 10.0
    assert "kehrnel_db_ms" in result.explain["timings"]
    assert "kehrnel_result_ms" in result.explain["timings"]


@pytest.mark.asyncio
async def test_prepared_transform_timing_is_not_invented_without_a_metadata_span(runtime_case, monkeypatch):
    import time

    strategy, ctx, storage = runtime_case
    prepared = await strategy.prepare_query(ctx, {"aql": AQL, "parameterTypes": {"ehr": "identifier"}})
    clock = [100.0]
    monkeypatch.setattr(time, "perf_counter", lambda: clock[0])
    environment = strategy._query_environment
    artifacts = artifacts_for(strategy)
    bind = artifacts.bind

    async def load_metadata(*args):
        value = await environment(*args)
        clock[0] += 0.005
        return value

    def bind_parameters(*args, **kwargs):
        value = bind(*args, **kwargs)
        clock[0] += 0.004
        return value

    async def forbidden(*args, **kwargs):
        pytest.fail("Prepared execution cannot invoke the compiler")

    monkeypatch.setattr(strategy, "_query_environment", load_metadata)
    monkeypatch.setattr(strategy, "_compile_query_uncached", forbidden)
    monkeypatch.setattr(artifacts, "bind", bind_parameters)
    plan = await strategy.compile_prepared_query(ctx, {
        "preparedQueryId": prepared["preparedQueryId"], "parameters": {"ehr": "p1"},
    })
    _add_query_transform_timing(plan)
    assert plan.explain["query_cache"]["plan"] == "prepared"
    assert plan.explain["timings"] == {
        "kehrnel_compile_ms": 0.0,
        "kehrnel_query_setup_ms": 9.0,
    }
    assert not storage.calls


@pytest.mark.asyncio
async def test_ast_transform_timing_is_not_invented_without_measured_spans(runtime_case, monkeypatch):
    import time
    from kehrnel.engine.core.types import QueryPlan

    strategy, ctx, storage = runtime_case
    clock = [100.0]
    monkeypatch.setattr(time, "perf_counter", lambda: clock[0])
    environment = strategy._query_environment

    async def load_metadata(*args):
        value = await environment(*args)
        clock[0] += 0.005
        return value

    async def compile_plan(*args, **kwargs):
        clock[0] += 0.011
        return QueryPlan(engine="mongo_pipeline", plan={"collection": "compositions", "pipeline": []})

    monkeypatch.setattr(strategy, "_query_environment", load_metadata)
    monkeypatch.setattr(strategy, "_compile_query_uncached", compile_plan)
    plan = await strategy.compile_query(ctx, "openehr", {"ast": {}})
    _add_query_transform_timing(plan)
    assert plan.explain is None
    result = await strategy.execute_query(ctx, plan)
    assert "kehrnel_transform_ms" not in result.explain["timings"]
    assert len(storage.calls) == 1


@pytest.mark.parametrize("setup,metadata", [(None, 1), (2, None), ("2", 1), (True, 0),
    (float("inf"), 1), (2, float("nan")), (-1, 0), (1, 2)])
def test_invalid_or_negative_transform_difference_is_not_reported(setup, metadata):
    from kehrnel.engine.core.types import QueryPlan
    explain = {"query_cache": {"plan": "hit"}, "timings": {
        "kehrnel_query_setup_ms": setup, "kehrnel_metadata_ms": metadata}}
    plan = QueryPlan(engine="mongo_pipeline", explain=explain)
    _add_query_transform_timing(plan)
    assert "kehrnel_transform_ms" not in explain["timings"]


def test_zero_and_explicit_strategy_transform_measurements_remain_valid():
    from kehrnel.engine.core.types import QueryPlan
    explain = {"query_cache": {"plan": "hit"}, "timings": {
        "kehrnel_query_setup_ms": 5.0, "kehrnel_metadata_ms": 5.0}}
    plan = QueryPlan(engine="mongo_pipeline", explain=explain)
    _add_query_transform_timing(plan)
    assert explain["timings"]["kehrnel_transform_ms"] == 0.0
    explain["timings"]["kehrnel_transform_ms"] = 2.5
    _add_query_transform_timing(plan)
    assert explain["timings"]["kehrnel_transform_ms"] == 2.5


def test_timing_enrichment_keeps_the_deployed_strategy_package_identity():
    from pathlib import Path
    from kehrnel.contracts.package_digest import compute_package_digest
    from kehrnel.engine.strategies.openehr.rps_dual import strategy
    root = Path(strategy.__file__).parent
    before = compute_package_digest(root)
    plan = {"engine": "mongo_pipeline", "explain": {
        "strategy": {"id": "openehr.rps_dual", "packageDigest": before},
        "timings": {"kehrnel_query_setup_ms": 5.0, "kehrnel_metadata_ms": 1.0}}}
    _add_query_transform_timing(plan)
    assert plan["explain"]["strategy"]["packageDigest"] == before
    assert compute_package_digest(root) == before


def test_timing_enrichment_preserves_legacy_dictionary_plans():
    plan = {"engine": "mongo_pipeline", "pipeline": []}
    _add_query_transform_timing(plan)
    assert plan == {"engine": "mongo_pipeline", "pipeline": []}


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "query",
    [
        "SELECT FROM",
        AQL.replace("= $ehr", "LIKE $ehr"),
        AQL.replace("e/ehr_id/value", "c/archetype_details/template_id/value"),
    ],
)
async def test_unsupported_prepared_queries_fail_explicitly(runtime_case, query):
    strategy, ctx, _ = runtime_case
    with pytest.raises(KehrnelError) as error:
        await strategy.prepare_query(
            ctx, {"aql": query, "parameterTypes": {"ehr": "identifier"}}
        )
    assert error.value.status == 400


def test_runtime_http_prepare_then_execute_reuses_compiler(tmp_path, monkeypatch):
    from fastapi.testclient import TestClient

    from kehrnel.api.app import create_app
    from kehrnel.engine.core.types import QueryResult

    compiled = []
    original = RPSDualStrategy._compile_query_uncached

    async def compile(self, *args, **kwargs):
        compiled.append(1)
        return await original(self, *args, **kwargs)

    async def execute(self, ctx, plan):
        return QueryResult(
            engine_used=plan.engine, rows=[{"pipeline": plan.plan["pipeline"]}], explain=plan.explain
        )

    monkeypatch.setattr(RPSDualStrategy, "_compile_query_uncached", compile)
    monkeypatch.setattr(RPSDualStrategy, "execute_query", execute)
    app = create_app(str(tmp_path / "registry.json"), str(tmp_path / "bundles"))
    with TestClient(app) as client:
        response = client.post(
            "/v1/environments/perf/activate",
            json={
                "strategy_id": "openehr.rps_dual",
                "version": "0.2.0",
                "config": {"database": "kehrnel_test_openehr"},
                "bindings": {},
                "allow_plaintext_bindings": True,
                "domain": "openehr",
            },
        )
        assert response.status_code == 200, response.text
        from kehrnel.engine.core.store_setup import manifest_digest

        runtime = app.state.strategy_runtime
        activation = runtime.registry.get_activation("perf", "openehr")
        manifest = runtime.registry.get_manifest(activation.strategy_id)
        activation.data_stores[0]["setup"] = {
            "status": "ready",
            "config_hash": activation.config_hash,
            "manifest_digest": manifest_digest(manifest),
            "release": activation.data_stores[0].get("release"),
        }
        response = client.post(
            "/v1/environments/perf/run",
            json={
                "operation": "prepare_query",
                "payload": {
                    "domain": "openehr",
                    "aql": AQL,
                    "parameterTypes": {"ehr": "identifier"},
                },
            },
        )
        assert response.status_code == 200, response.text
        token = response.json()["result"]["preparedQueryId"]
        rows = []
        for value in ("p1", "p2"):
            response = client.post(
                "/v1/environments/perf/run",
                json={
                    "operation": "query",
                    "payload": {
                        "domain": "openehr",
                        "preparedQueryId": token,
                        "parameters": {"ehr": value},
                    },
                },
            )
            assert response.status_code == 200, response.text
            rows.append(response.json()["result"]["rows"])
        assert len(compiled) == 1
        assert rows[0] != rows[1]
        ordinary = client.post("/v1/environments/perf/run", json={"operation": "query", "payload": {
            "domain": "openehr", "aql": AQL, "parameters": {"ehr": "p1"}}})
        assert ordinary.status_code == 200, ordinary.text
        timings = ordinary.json()["result"]["explain"]["timings"]
        assert timings["kehrnel_transform_ms"] == round(timings["kehrnel_query_setup_ms"] - timings["kehrnel_metadata_ms"], 3)
        assert timings["kehrnel_transform_ms"] >= 0
        rt = app.state.strategy_runtime
        rt.invalidate_env_cache("perf", dict_only=True)
        response = client.post(
            "/v1/environments/perf/run",
            json={
                "operation": "query",
                "payload": {
                    "domain": "openehr",
                    "preparedQueryId": token,
                    "parameters": {"ehr": "p1"},
                },
            },
        )
        assert response.status_code in (404, 409), response.text


def test_http_prepared_routes_and_timing_headers(monkeypatch):
    from fastapi.testclient import TestClient

    from kehrnel.api.bridge.app.core.database import get_mongodb_ehr_db
    from kehrnel.api.domains.openehr.aql import service
    from kehrnel.api.domains.openehr.aql.routes import router

    app, db = FastAPI(), DB()
    app.include_router(router)
    app.dependency_overrides[get_mongodb_ehr_db] = lambda: db
    context = {
        "env_id": "tenant-a",
        "activation": SimpleNamespace(config=deepcopy(MANIFEST.default_config)),
        "synced": {
            "flat_collection": "compositions_rps",
            "search_collection": "compositions_search",
            "codes_collection": "_codes",
            "shortcuts_collection": "_shortcuts",
            "search_enabled": True,
        },
    }

    async def resolve(request, **kwargs):
        if request.headers.get("x-active-env") != "tenant-a":
            raise HTTPException(403, "Wrong tenant")
        return context

    async def execute(**kwargs):
        return [{"uid": "p1"}]

    monkeypatch.setattr(service, "resolve_active_openehr_context", resolve)
    monkeypatch.setattr(service, "execute_aql_query", execute)
    with TestClient(app, headers={"x-active-env": "tenant-a"}) as client:
        response = client.post(
            "/query/aql/prepare",
            json={"aql": AQL, "parameterTypes": {"ehr": "identifier"}},
        )
        assert response.status_code == 200, response.text
        route = f"/query/prepared/{response.json()['preparedQueryId']}/execute"
        response = client.post(route, json={"parameters": {"ehr": "patient-a"}})
        assert response.status_code == 200, response.text
        assert response.json()["rows"] == [{"uid": "p1"}]
        assert response.headers["x-kehrnel-query-cache"] == "prepared"
        assert "db_fetch;dur=" in response.headers["server-timing"]
        assert client.post(route, json={"parameters": {"ehr": []}}).status_code == 400
        assert (
            client.post(
                route,
                json={"parameters": {"ehr": "patient-a"}},
                headers={"x-active-env": "other"},
            ).status_code
            == 403
        )


@pytest.mark.asyncio
async def test_prepared_expiry_and_metadata_refresh(runtime_case):
    strategy, ctx, _ = runtime_case
    now = [0.0]
    strategy._openehr_query_artifacts = QueryArtifacts(
        ttl=5, metadata_ttl=1, clock=lambda: now[0]
    )
    prepared = await strategy.prepare_query(
        ctx, {"aql": AQL, "parameterTypes": {"ehr": "identifier"}}
    )
    now[0] = 2
    payload = {
        "preparedQueryId": prepared["preparedQueryId"],
        "parameters": {"ehr": "p1"},
    }
    plan = await strategy.compile_prepared_query(ctx, payload)
    assert plan.explain["query_cache"]["metadata"] == "miss"
    now[0] = 6
    with pytest.raises(KehrnelError) as error:
        await strategy.compile_prepared_query(ctx, payload)
    assert error.value.status == 404
