"""The acceptance service behind the admin API and the CLI.

One instance per process (``app.state.acceptance``). It resolves activations
through the runtime, keeps runs in the activation's factory database and
tracks the in-process task of each active run so it can be cancelled.
"""
from __future__ import annotations

import asyncio
import logging
import uuid
from typing import Any, Dict, List, Optional, Set

from ..errors import KehrnelError
from . import report as _report
from .drivers.openehr_rest import DEFAULT_BASE_PATH, OpenEhrRestDriver
from .executor import RunExecutor
from .expectations import normalise_rows
from .corpus import CORPUS_COLLECTION
from .models import ANALYTICS_INGEST_OP, PHASES, PhaseState, Plan, Run, Suite, now_iso, validate_run_id
from .planner import build_plan, corpus_spec, release_of_store, require_test_store, templates_without_rules
from .registry import SuiteRegistry
from .store import AcceptanceStore

logger = logging.getLogger("kehrnel.acceptance")

COUNT_AQL = "SELECT count(c/uid/value) AS compositions FROM EHR e CONTAINS COMPOSITION c"


def _features(activation) -> Set[str]:
    """Runtime features a scenario may require. Only Atlas Search is recognised today."""
    features: Set[str] = set()
    config = getattr(activation, "config", None) or {}

    def walk(node: Any) -> bool:
        if isinstance(node, dict):
            search = node.get("search")
            if isinstance(search, dict) and search.get("enabled") is True:
                return True
            return any(walk(v) for v in node.values())
        if isinstance(node, list):
            return any(walk(v) for v in node)
        return False

    if walk(config):
        features.add("atlas_search")
    return features


class AcceptanceService:
    def __init__(self, runtime, app=None, registry: Optional[SuiteRegistry] = None):
        self.runtime = runtime
        self.app = app
        self.registry = registry or SuiteRegistry()
        self._tasks: Dict[str, asyncio.Task] = {}
        self._cancels: Dict[str, asyncio.Event] = {}

    # ------------------------------------------------------------ plumbing

    def _activation(self, env_id: str, slot: str):
        self.runtime.ensure_environment_enabled(env_id)
        return self.runtime._require_activation(env_id, slot)

    async def _open_factory(self, env_id: str, activation, manifest):
        factory = self.runtime._activation_factory_database(env_id, activation, manifest)
        db = await self.runtime._open_database(env_id, activation, manifest, factory, "acceptance")
        store = AcceptanceStore(db)
        try:
            await store.ensure_indexes()
        except Exception as exc:  # index creation is best effort on read paths
            logger.debug("acceptance indexes not ensured: %s", exc)
        return db, store

    @staticmethod
    def _close(db) -> None:
        client = getattr(db, "client", None)
        if client is not None and hasattr(client, "close"):
            client.close()

    def _stores(self, env_id: str, activation, manifest) -> List[Dict[str, Any]]:
        return list(self.runtime._activation_data_stores(env_id, activation, manifest))

    async def _count_compositions(self, env_id: str, slot: str, store_id: str, api_key: Optional[str], base_path: Optional[str] = None) -> Optional[int]:
        """How many compositions the sandbox already holds, asked through the native API."""
        if self.app is None:
            return None
        async with OpenEhrRestDriver(self.app, env_id=env_id, slot=slot, data_store=store_id, api_key=api_key, base_path=base_path or DEFAULT_BASE_PATH) as driver:
            answer = await driver.call({"method": "POST", "path": "/query/aql", "json": {"q": COUNT_AQL}})
        if answer.error or answer.status != 200:
            raise KehrnelError(
                code="ACCEPTANCE_STORE_REFUSED",
                status=409,
                message=f"The sandbox did not answer a native AQL count (HTTP {answer.status}): {answer.error_message() or answer.error or 'no detail'}",
                details={"data_store": store_id},
            )
        rows, _ = normalise_rows(answer.body)
        try:
            return int(rows[0][0]) if rows and rows[0] else 0
        except (TypeError, ValueError, IndexError, KeyError):
            return 0

    async def _count_published(self, env_id: str, activation, manifest, store: Dict[str, Any]) -> int:
        """How many documents an operation pack already published into the sandbox (corpus and analytics activity)."""
        prefix = str((activation.config or {}).get("collection_prefix") or "analytics_")
        db = await self.runtime._open_database(env_id, activation, manifest, str(store.get("database")), "acceptance")
        try:
            total = 0
            for name in (CORPUS_COLLECTION, prefix + "activity", prefix + "projection_state"):
                total += int(await db[name].estimated_document_count())
            return total
        finally:
            self._close(db)

    # ------------------------------------------------------------ API

    def list_suites(self, env_id: str, slot: str) -> Dict[str, Any]:
        _, manifest = self._activation(env_id, slot)
        return {"suites": [suite.summary() for suite in self.registry.for_manifest(manifest)]}

    async def plan(self, env_id: str, slot: str, body: Dict[str, Any], *, api_key: Optional[str] = None) -> Dict[str, Any]:
        activation, manifest = self._activation(env_id, slot)
        suite = self.registry.get(manifest, str(body.get("suite_id") or ""), body.get("suite_version"))
        store = require_test_store(self._stores(env_id, activation, manifest), str(body.get("data_store") or ""), activation, manifest)
        seed = (body.get("corpus") or {}).get("seed") if isinstance(body.get("corpus"), dict) else None
        db, acceptance = await self._open_factory(env_id, activation, manifest)
        try:
            active = await acceptance.active_run_for_store(str(store["id"]))
            if active:
                raise KehrnelError(code="ACCEPTANCE_RUN_ACTIVE", status=409, message=f"Run {active.get('run_id')} is still {active.get('status')} on this sandbox.", details=active)
            if suite.corpus.op == ANALYTICS_INGEST_OP:
                existing = await self._count_published(env_id, activation, manifest, store)
                missing = templates_without_rules(corpus_spec(suite), activation.config)
                if missing:
                    raise KehrnelError(
                        code="ACCEPTANCE_RULES_MISSING",
                        status=409,
                        message="The activation has no effective analytics rule for " + ", ".join(missing) + ". Activate with the rules the suite ships (fixtures/rules) and plan again.",
                        details={"templates": missing, "suite_id": suite.id, "suite_version": suite.version},
                    )
            else:
                existing = await self._count_compositions(env_id, slot, str(store["id"]), api_key, suite.base_path)
            if existing:
                raise KehrnelError(
                    code="ACCEPTANCE_STORE_REFUSED",
                    status=409,
                    message=f"This sandbox already holds {existing} compositions. Empty it and run its setup again, then plan the run.",
                    details={"data_store": store.get("id"), "compositions": existing},
                )
            release = await release_of_store(store, db)
            plan = build_plan(env_id=env_id, slot=slot, suite=suite, store=store, release=release, manifest=manifest, features=_features(activation), seed=int(seed) if seed is not None else None)
            await acceptance.save_plan(plan)
        finally:
            self._close(db)
        return {"plan": plan.model_dump(mode="json")}

    async def start(self, env_id: str, slot: str, plan_id: str, *, api_key: Optional[str] = None) -> Dict[str, Any]:
        activation, manifest = self._activation(env_id, slot)
        db, acceptance = await self._open_factory(env_id, activation, manifest)
        try:
            plan = await acceptance.load_plan(str(plan_id or ""))
            if plan is None or plan.environment_id != env_id or plan.slot != slot:
                raise KehrnelError(code="ACCEPTANCE_PLAN_EXPIRED", status=409, message="The plan expired or does not belong to this strategy. Plan the run again.")
            suite = self.registry.get(manifest, plan.suite_id, plan.suite_version)
            store = require_test_store(self._stores(env_id, activation, manifest), str(plan.data_store.get("id")), activation, manifest)
            active = await acceptance.active_run_for_store(str(store["id"]))
            if active:
                raise KehrnelError(code="ACCEPTANCE_RUN_ACTIVE", status=409, message=f"Run {active.get('run_id')} is still {active.get('status')} on this sandbox.", details=active)
            run = Run(run_id=f"run-{uuid.uuid4().hex[:12]}", status="queued", key=plan.key, plan_id=plan.plan_id, started_at=now_iso(), phases=[PhaseState(name=p) for p in PHASES])
            await acceptance.insert_run(run)
            await acceptance.consume_plan(plan.plan_id)
        except Exception:
            self._close(db)
            raise
        cancel = asyncio.Event()
        executor = RunExecutor(runtime=self.runtime, app=self.app, suite=suite, plan=plan, run=run, store=acceptance, activation=activation, manifest=manifest, api_key=api_key, cancel=cancel)
        self._cancels[run.run_id] = cancel
        self._tasks[run.run_id] = asyncio.get_running_loop().create_task(self._run(executor, db))
        return {"run": run.model_dump(mode="json")}

    async def _run(self, executor: RunExecutor, db) -> None:
        run_id = executor.run.run_id
        try:
            await executor.execute()
        except Exception:
            logger.exception("acceptance run %s ended abnormally", run_id)
        finally:
            self._close(db)
            self._tasks.pop(run_id, None)
            self._cancels.pop(run_id, None)

    async def get_run(self, env_id: str, slot: str, run_id: str) -> Dict[str, Any]:
        activation, manifest = self._activation(env_id, slot)
        db, acceptance = await self._open_factory(env_id, activation, manifest)
        try:
            run = await acceptance.get_run(validate_run_id(run_id))
        finally:
            self._close(db)
        if run is None:
            raise KehrnelError(code="ACCEPTANCE_RUN_NOT_FOUND", status=404, message=f"No acceptance run {run_id!r} for this strategy.")
        return {"run": run.model_dump(mode="json")}

    async def list_runs(self, env_id: str, slot: str, *, limit: int = 50, suite_id: Optional[str] = None) -> Dict[str, Any]:
        activation, manifest = self._activation(env_id, slot)
        db, acceptance = await self._open_factory(env_id, activation, manifest)
        try:
            runs = await acceptance.list_runs(limit=limit, suite_id=suite_id)
        finally:
            self._close(db)
        return {"runs": runs}

    async def cancel(self, env_id: str, slot: str, run_id: str) -> Dict[str, Any]:
        activation, manifest = self._activation(env_id, slot)
        run_id = validate_run_id(run_id)
        db, acceptance = await self._open_factory(env_id, activation, manifest)
        try:
            run = await acceptance.get_run(run_id)
            if run is None:
                raise KehrnelError(code="ACCEPTANCE_RUN_NOT_FOUND", status=404, message=f"No acceptance run {run_id!r} for this strategy.")
            if run.status not in ("queued", "running"):
                return {"run": run.model_dump(mode="json"), "cancelled": False}
            cancel = self._cancels.get(run_id)
            if cancel is not None:
                cancel.set()
            else:
                # The run belongs to a process that is gone: close it here.
                run.status = "cancelled"
                run.finished_at = now_iso()
                run.error = {"code": "ACCEPTANCE_RUN_INTERRUPTED", "message": "The worker that ran this is no longer available."}
                await acceptance.finalize_run(run)
            return {"run": run.model_dump(mode="json"), "cancelled": True}
        finally:
            self._close(db)

    async def report(self, env_id: str, slot: str, run_id: str, fmt: str = "json") -> Dict[str, Any]:
        activation, manifest = self._activation(env_id, slot)
        db, acceptance = await self._open_factory(env_id, activation, manifest)
        try:
            run = await acceptance.get_run(validate_run_id(run_id))
        finally:
            self._close(db)
        if run is None:
            raise KehrnelError(code="ACCEPTANCE_RUN_NOT_FOUND", status=404, message=f"No acceptance run {run_id!r} for this strategy.")
        suite_name = None
        try:
            suite_name = self.registry.get(manifest, run.key.suite_id, run.key.suite_version).name
        except KehrnelError:
            pass
        return _report.render(run, fmt, suite_name)

    async def compare(self, env_id: str, run_ids: List[str]) -> Dict[str, Any]:
        ids = [validate_run_id(r) for r in run_ids if str(r or "").strip()]
        if len(ids) != 2:
            raise KehrnelError(code="INVALID_INPUT", status=400, message="Name exactly two runs: ?runs=a,b")
        self.runtime.ensure_environment_enabled(env_id)
        found: Dict[str, Run] = {}
        for activation in self.runtime.registry.list_activations(env_id).values():
            manifest = self.runtime.registry.get_manifest(activation.strategy_id)
            if manifest is None or not self.runtime._uses_mongodb(manifest):
                continue
            db, acceptance = await self._open_factory(env_id, activation, manifest)
            try:
                for run_id in ids:
                    if run_id not in found:
                        run = await acceptance.get_run(run_id)
                        if run is not None:
                            found[run_id] = run
            finally:
                self._close(db)
            if len(found) == 2:
                break
        missing = [r for r in ids if r not in found]
        if missing:
            raise KehrnelError(code="ACCEPTANCE_RUN_NOT_FOUND", status=404, message=f"No acceptance run {missing[0]!r} in this environment.")
        return {"comparison": _report.compare(found[ids[0]], found[ids[1]])}
