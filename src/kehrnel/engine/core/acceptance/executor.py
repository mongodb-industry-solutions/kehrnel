"""Running a plan: generate → load → execute → verify → report.

The executor owns the run record while it is active. It never derives an
expectation from the strategy; it hands the strategy's answer and the
expectation to ``expectations.judge``. Timing is measured around the driver
call with a monotonic clock and recorded as a diagnostic fact of this run.
"""
from __future__ import annotations

import asyncio
import json
import logging
import platform
import re
import time
import uuid
from importlib.metadata import PackageNotFoundError, version as package_version
from typing import Any, Callable, Dict, List, Optional

from ..errors import KehrnelError
from .corpus import CORPUS_COLLECTION, CorpusInventory, load_inventory, resolve_corpus_placeholder
from .drivers.openehr_rest import OpenEhrRestDriver
from .drivers.strategy_op import StrategyOpDriver
from .expectations import judge
from .models import CorpusSpec, Diagnostic, Expectation, Outcome, Plan, Run, Scenario, ScenarioOutcome, Suite, now_iso, outcome_value, summarise
from .planner import generator_payload, read_suite_file
from .store import AcceptanceStore

logger = logging.getLogger("kehrnel.acceptance")

PLACEHOLDER = re.compile(r"\{((?:ehr|composition|corpus|run|template):[A-Za-z0-9_:.-]+)\}")
UPDATE_EVERY_SECONDS = 1.5


class RunCancelled(Exception):
    pass


class RunExecutor:
    def __init__(
        self,
        *,
        runtime,
        app,
        suite: Suite,
        plan: Plan,
        run: Run,
        store: AcceptanceStore,
        activation,
        manifest,
        api_key: Optional[str] = None,
        cancel: Optional[asyncio.Event] = None,
        open_store_db: Optional[Callable[[], Any]] = None,
    ):
        self.runtime = runtime
        self.app = app
        self.suite = suite
        self.plan = plan
        self.run = run
        self.store = store
        self.activation = activation
        self.manifest = manifest
        self.api_key = api_key
        self.cancel = cancel or asyncio.Event()
        self._open_store_db = open_store_db
        self.values: Dict[str, str] = {"run:id": run.run_id}
        self.inventory: Optional[CorpusInventory] = None
        self._decided = {sid: item for group in plan.will_not_run for sid in group.get("scenario_ids", []) for item in [group]}
        self._last_update = 0.0

    # ------------------------------------------------------------ lifecycle

    async def execute(self) -> Run:
        run = self.run
        run.status = "running"
        run.started_at = run.started_at or now_iso()
        await self.store.update_run(run)
        try:
            await self._phase("generate", self._generate)
            await self._phase("load", self._load)
            await self._phase("execute", self._execute)
            await self._phase("verify", self._verify)
            await self._phase("report", self._report)
            run.status = "completed"
        except RunCancelled:
            run.status = "cancelled"
            self._mark_remaining("Run cancelled before this scenario executed.")
            run.summary = summarise(run.outcomes)
        except KehrnelError as exc:
            run.status = "failed"
            run.error = {"code": exc.code, "message": str(exc), "details": getattr(exc, "details", None) or {}}
            self._mark_remaining("Run failed before this scenario executed.")
            run.summary = summarise(run.outcomes)
            logger.warning("acceptance run %s failed: %s", run.run_id, exc)
        except Exception as exc:  # the run must always end in a stored state
            run.status = "failed"
            run.error = {"code": "ACCEPTANCE_RUN_ERROR", "message": f"{type(exc).__name__}: {exc}"}
            self._mark_remaining("Run failed before this scenario executed.")
            run.summary = summarise(run.outcomes)
            logger.exception("acceptance run %s crashed", run.run_id)
        run.finished_at = now_iso()
        for state in run.phases:
            if state.status in ("pending", "running"):
                state.status = "skipped"  # only the phase that raised keeps "failed"
        await self.store.finalize_run(run)
        return run

    async def _phase(self, name: str, body: Callable[[], Any]) -> None:
        self._check_cancel()
        state = self.run.phase(name)
        state.status = "running"
        state.started_at = now_iso()
        await self.store.update_run(self.run, ["phases", "status", "started_at"])
        try:
            await body()
        except RunCancelled:
            state.status = "cancelled"
            state.finished_at = now_iso()
            raise
        except Exception:
            state.status = "failed"
            state.finished_at = now_iso()
            raise
        state.status = "done"
        state.finished_at = now_iso()
        await self.store.update_run(self.run, ["phases", "outcomes", "summary", "manifest", "corpus_tag"])

    def _check_cancel(self) -> None:
        if self.cancel.is_set():
            raise RunCancelled()

    def _mark_remaining(self, message: str) -> None:
        seen = {o.id for o in self.run.outcomes}
        for scenario in self.suite.scenarios:
            if scenario.id not in seen:
                self.run.outcomes.append(self._outcome(scenario, Outcome.not_run, message))

    # ------------------------------------------------------------ phases

    async def _generate(self) -> None:
        """Upload the suite's templates through the native API, then run the strategy's generator."""
        state = self.run.phase("generate")
        templates = [t for t in (self.plan.corpus.get("payload") or {}).get("templates") or [] if isinstance(t, dict)]
        async with self._make_driver("openehr_rest") as driver:
            for index, entry in enumerate(templates):
                self._check_cancel()
                if not entry.get("opt"):
                    continue
                content = read_suite_file(self.suite, str(entry["opt"])).decode("utf-8")
                answer = await driver.call({"method": "POST", "path": "/definition/template/adl1.4", "body_text": content, "content_type": "application/xml"})
                if answer.error or answer.status not in (201, 204, 409):
                    raise KehrnelError(
                        code="ACCEPTANCE_CORPUS_FAILED",
                        status=502,
                        message=f"Template {entry.get('template_id')} could not be uploaded (HTTP {answer.status}): {answer.error_message() or answer.error or 'no detail'}",
                    )
                state.progress = {"done": index + 1, "total": len(templates) + 1}
                state.message = f"template {entry.get('template_id')}"
        self.run.corpus_tag = CORPUS_COLLECTION
        state.message = "generating compositions"
        await self.store.update_run(self.run, ["phases", "corpus_tag"])
        result = await self._generate_corpus()
        state.progress = {"done": len(templates) + 1, "total": len(templates) + 1}
        state.message = None
        self.run.manifest["corpus"] = {
            "op": self.plan.corpus.get("op"),
            "seed": self.plan.corpus.get("seed"),
            "digest": self.plan.corpus.get("digest"),
            "generated": {k: result.get(k) for k in ("patients", "generated_docs", "by_template") if isinstance(result, dict) and k in result},
            "collection": CORPUS_COLLECTION,
        }

    async def _generate_corpus(self) -> Dict[str, Any]:
        payload = dict(self.plan.corpus.get("payload") or {})
        spec = CorpusSpec(op=str(self.plan.corpus.get("op") or "synthetic_generate_batch"), seed=int(self.plan.corpus.get("seed") or 0), payload=payload)
        op_payload = generator_payload(spec)
        op_payload["store_canonical"] = True
        op_payload["canonical_collection"] = CORPUS_COLLECTION
        state = self.run.phase("generate")

        def progress(progress=None, phase=None, stats=None):
            if isinstance(progress, int):
                state.message = f"generating compositions · {progress}%"

        result = await self.runtime.dispatch(
            self.plan.environment_id,
            "op",
            {
                "domain": self.plan.slot,
                "op": spec.op,
                "payload": op_payload,
                "data_store": self.plan.data_store.get("id"),
                "__progress_cb": progress,
                "__should_cancel": self.cancel.is_set,
            },
        )
        if isinstance(result, dict) and result.get("ok") is False:
            raise KehrnelError(code="ACCEPTANCE_CORPUS_FAILED", status=502, message="The strategy's generator did not produce the corpus.", details={"result": result})
        return result if isinstance(result, dict) else {}

    async def _load(self) -> None:
        """Read the canonical corpus back so the reference evaluators can work on it."""
        self.inventory = await self._load_inventory()
        state = self.run.phase("load")
        described = self.inventory.describe()
        state.progress = {"done": described["compositions"], "total": described["compositions"]}
        state.message = f"{described['compositions']} compositions · {described['patients']} patients"
        if described["compositions"] == 0:
            raise KehrnelError(code="ACCEPTANCE_CORPUS_FAILED", status=502, message="The generator wrote no compositions into the sandbox.")
        self.run.manifest.setdefault("corpus", {})["inventory"] = described

    async def _load_inventory(self) -> CorpusInventory:
        db = await self._open_db()
        try:
            return await load_inventory(db, CORPUS_COLLECTION)
        finally:
            client = getattr(db, "client", None)
            if client is not None and hasattr(client, "close"):
                client.close()

    async def _open_db(self):
        if self._open_store_db is not None:
            return await self._open_store_db()
        return await self.runtime._open_database(
            self.plan.environment_id, self.activation, self.manifest, str(self.plan.data_store.get("database")), "acceptance"
        )

    async def _execute(self) -> None:
        state = self.run.phase("execute")
        total = len(self.suite.scenarios)
        state.progress = {"done": 0, "total": total}
        drivers: Dict[str, Any] = {}
        try:
            for index, scenario in enumerate(self.suite.scenarios):
                self._check_cancel()
                decided = self._decided.get(scenario.id)
                if decided:
                    self.run.outcomes.append(self._outcome(scenario, Outcome(decided["outcome"]), decided["reason"]))
                else:
                    driver = drivers.get(scenario.driver)
                    if driver is None:
                        driver = await self._make_driver(scenario.driver).__aenter__()
                        drivers[scenario.driver] = driver
                    self.run.outcomes.append(await self._run_scenario(scenario, driver))
                state.progress = {"done": index + 1, "total": total}
                await self._maybe_update()
        finally:
            for driver in drivers.values():
                await driver.__aexit__(None, None, None)
        self.run.summary = summarise(self.run.outcomes)

    async def _run_scenario(self, scenario: Scenario, driver) -> ScenarioOutcome:
        try:
            request = self._resolve(scenario.request)
            expected = self._resolve_expected(scenario.expected)
        except KehrnelError as exc:
            return self._outcome(scenario, Outcome.blocked, str(exc))
        request = self._attach_fixtures(request)
        answer = await driver.call(request)
        self._capture(request, answer)
        outcome, message, artifact = judge(scenario, answer, self.inventory, expected)
        result = self._outcome(scenario, outcome, message)
        if not answer.error:
            result.diagnostic = Diagnostic(elapsed_ms=answer.elapsed_ms, rows=answer.row_count(), bytes=answer.bytes)
        if artifact is not None:
            try:
                result.artifact_ref = await self.store.save_artifact(self.run.run_id, scenario.id, {"request": self._public_request(request), **artifact})
            except Exception as exc:  # artifacts are a convenience, never a reason to fail a run
                logger.debug("artifact for %s/%s not saved: %s", self.run.run_id, scenario.id, exc)
        return result

    async def _verify(self) -> None:
        outcomes = self.run.outcomes
        ids = [o.id for o in outcomes]
        if len(ids) != len(set(ids)) or set(ids) != {s.id for s in self.suite.scenarios}:
            raise KehrnelError(code="ACCEPTANCE_RUN_ERROR", status=500, message="The run did not produce exactly one outcome per scenario.")
        for item in outcomes:
            if outcome_value(item.outcome) in ("blocked", "not_run", "not_applicable"):
                item.diagnostic = None
        self.run.summary = summarise(outcomes)

    async def _report(self) -> None:
        try:
            kehrnel_version = package_version("kehrnel-core")
        except PackageNotFoundError:
            kehrnel_version = "unknown"
        manifest = self.run.manifest
        manifest["kehrnel_version"] = kehrnel_version
        manifest["strategy"] = {"id": self.run.key.strategy_id, "name": self.run.key.strategy_name, "version": self.run.key.strategy_version}
        manifest["python"] = platform.python_version()
        manifest["host"] = platform.node()
        manifest["suite"] = {"id": self.suite.id, "version": self.suite.version, "name": self.suite.name}
        manifest["mongodb_version"] = await self._mongodb_version()

    async def _mongodb_version(self) -> Optional[str]:
        try:
            db = await self._open_db()
        except Exception:
            return None
        try:
            info = await db.client.server_info()
            return str(info.get("version")) if isinstance(info, dict) else None
        except Exception:
            return None
        finally:
            client = getattr(db, "client", None)
            if client is not None and hasattr(client, "close"):
                client.close()

    # ------------------------------------------------------------ helpers

    def _make_driver(self, driver_id: str):
        env_id = self.plan.environment_id
        store_id = str(self.plan.data_store.get("id"))
        if driver_id == "openehr_rest":
            if self.app is None:
                raise KehrnelError(code="ACCEPTANCE_RUN_ERROR", status=500, message="The native REST driver needs the service application.")
            return OpenEhrRestDriver(self.app, env_id=env_id, slot=self.plan.slot, data_store=store_id, api_key=self.api_key)
        if driver_id == "strategy_op":
            return StrategyOpDriver(self.runtime, env_id=env_id, slot=self.plan.slot, data_store=store_id)
        raise KehrnelError(code="ACCEPTANCE_SUITE_INVALID", status=500, message=f"Unknown driver {driver_id!r}.")

    def _outcome(self, scenario: Scenario, outcome: Outcome, message: Optional[str] = None) -> ScenarioOutcome:
        return ScenarioOutcome(
            id=scenario.id,
            category=scenario.category,
            name=scenario.name,
            requirement_ref=scenario.requirement_ref,
            required=scenario.required,
            outcome=outcome,
            check_mode=scenario.check_mode,
            message=message,
        )

    async def _maybe_update(self) -> None:
        now = time.monotonic()
        if now - self._last_update >= UPDATE_EVERY_SECONDS:
            self._last_update = now
            await self.store.update_run(self.run, ["phases", "outcomes", "summary"])

    def _placeholder(self, name: str) -> str:
        if name in self.values:
            return self.values[name]
        kind = name.split(":", 1)[0]
        if kind == "ehr":
            self.values[name] = str(uuid.uuid4())
            return self.values[name]
        if kind == "composition":
            parts = name.split(":")
            if len(parts) == 3 and parts[2] == "base" and f"{parts[0]}:{parts[1]}" in self.values:
                return self.values[f"{parts[0]}:{parts[1]}"].split("::")[0]
            raise KehrnelError(code="ACCEPTANCE_SCENARIO_BLOCKED", status=409, message=f"{name} was never captured by an earlier scenario.")
        if kind == "corpus":
            if self.inventory is None:
                raise KehrnelError(code="ACCEPTANCE_SCENARIO_BLOCKED", status=409, message="The corpus inventory is not loaded.")
            value = resolve_corpus_placeholder(self.inventory, name)
            if value is None:
                raise KehrnelError(code="ACCEPTANCE_SCENARIO_BLOCKED", status=409, message=f"{name} has no value in this corpus.")
            return value
        raise KehrnelError(code="ACCEPTANCE_SUITE_INVALID", status=500, message=f"Unknown placeholder {name}.")

    def _resolve(self, value: Any) -> Any:
        if isinstance(value, str):
            return PLACEHOLDER.sub(lambda m: self._placeholder(m.group(1)), value)
        if isinstance(value, dict):
            return {key: (item if key == "capture" else self._resolve(item)) for key, item in value.items()}
        if isinstance(value, list):
            return [self._resolve(item) for item in value]
        return value

    def _resolve_expected(self, expected: Expectation) -> Expectation:
        data = expected.model_dump()
        if data.get("value") is not None:
            data["value"] = self._resolve(data["value"])
        if expected.source == "fixture" and expected.ref and not expected.rows:
            payload = json.loads(read_suite_file(self.suite, expected.ref).decode("utf-8"))
            data["rows"] = payload.get("rows") if isinstance(payload, dict) else payload
            if isinstance(payload, dict) and payload.get("columns") and not data.get("columns"):
                data["columns"] = payload["columns"]
        return Expectation.model_validate(data)

    def _attach_fixtures(self, request: Dict[str, Any]) -> Dict[str, Any]:
        request = dict(request)
        if request.get("body_fixture"):
            request["json"] = self._resolve(json.loads(read_suite_file(self.suite, str(request.pop("body_fixture"))).decode("utf-8")))
        if request.get("body_file"):
            request["body_text"] = read_suite_file(self.suite, str(request.pop("body_file"))).decode("utf-8")
        return request

    def _capture(self, request: Dict[str, Any], answer) -> None:
        for name, source in (request.get("capture") or {}).items():
            value = None
            if isinstance(source, dict) and source.get("header"):
                value = answer.headers.get(str(source["header"]).lower())
                if value and str(source["header"]).lower() == "etag":
                    value = value.strip('"')
            elif isinstance(source, dict) and source.get("json"):
                value = _dig(answer.body, str(source["json"]))
            elif isinstance(source, str):
                value = _dig(answer.body, source)
            if value is not None:
                self.values[str(name)] = str(value)

    @staticmethod
    def _public_request(request: Dict[str, Any]) -> Dict[str, Any]:
        public = {k: v for k, v in request.items() if k not in ("json", "body_text", "capture")}
        if "json" in request:
            public["json"] = "<body omitted>"
        if "body_text" in request:
            text = str(request["body_text"])
            public["body_text"] = text if len(text) <= 2000 else text[:2000] + "…"
        return public


def _dig(body: Any, path: str) -> Any:
    current = body
    for step in [s for s in path.split(".") if s]:
        if isinstance(current, dict):
            current = current.get(step)
        elif isinstance(current, list) and step.isdigit():
            index = int(step)
            current = current[index] if index < len(current) else None
        else:
            return None
        if current is None:
            return None
    return current
