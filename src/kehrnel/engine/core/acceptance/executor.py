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
import random
import re
import time
import uuid
from importlib.metadata import PackageNotFoundError, version as package_version
from typing import Any, Callable, Dict, List, Optional

from ..errors import KehrnelError
from .corpus import CORPUS_COLLECTION, SHAPING_FIELD, CorpusInventory, load_inventory, resolve_corpus_object, resolve_corpus_placeholder
from .drivers.openehr_rest import DEFAULT_BASE_PATH, OpenEhrRestDriver
from .drivers.strategy_op import StrategyOpDriver
from .expectations import judge
from .models import ANALYTICS_INGEST_OP, CorpusSpec, Diagnostic, Expectation, Outcome, Plan, Run, Scenario, ScenarioOutcome, Suite, now_iso, outcome_value, summarise
from .planner import read_suite_file
from .store import AcceptanceStore

logger = logging.getLogger("kehrnel.acceptance")

# ``{kind:name}``: ``ehr`` is minted, ``corpus`` is looked up, ``composition:*:base`` is derived;
# any other kind (``ehr_status``, ``directory``, ``contribution``...) must have been captured earlier.
PLACEHOLDER = re.compile(r"\{([a-z][a-z_]*:[A-Za-z0-9_:.-]+)\}")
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
        """Produce the corpus the way the suite's recipe says, then shape it."""
        if str(self.plan.corpus.get("op") or "") == ANALYTICS_INGEST_OP:
            await self._generate_through_operations()
            return
        await self._generate_through_rest()

    async def _generate_through_rest(self) -> None:
        """Upload the suite's templates through the native API, then generate and load compositions through it."""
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
        shaped = None
        shaping = (self.plan.corpus.get("payload") or {}).get("shaping")
        if isinstance(shaping, dict) and (shaping.get("update") or shaping.get("delete")):
            state.message = "shaping versions and deletions"
            await self.store.update_run(self.run, ["phases"])
            shaped = await self._shape(shaping)
        state.progress = {"done": len(templates) + 1, "total": len(templates) + 1}
        state.message = None
        self._record_corpus_manifest(result, shaped)

    def _record_corpus_manifest(self, result: Dict[str, Any], shaped: Optional[Dict[str, int]]) -> None:
        self.run.manifest["corpus"] = {
            "op": self.plan.corpus.get("op"),
            "seed": self.plan.corpus.get("seed"),
            "digest": self.plan.corpus.get("digest"),
            "generated": {k: result.get(k) for k in ("patients", "generated_docs", "by_template") if isinstance(result, dict) and k in result},
            "shaped": shaped,
            "collection": CORPUS_COLLECTION,
        }

    async def _generate_through_operations(self) -> None:
        """Generate compositions and publish each through the strategy's ingest operation, then shape through it too."""
        state = self.run.phase("generate")
        self.run.corpus_tag = CORPUS_COLLECTION
        state.message = "generating and publishing compositions"
        await self.store.update_run(self.run, ["phases", "corpus_tag"])
        result = await self._generate_analytics_corpus()
        shaped = None
        shaping = (self.plan.corpus.get("payload") or {}).get("shaping")
        if isinstance(shaping, dict) and (shaping.get("update") or shaping.get("delete")):
            state.message = "shaping versions and deletions"
            await self.store.update_run(self.run, ["phases"])
            shaped = await self._shape_analytics(shaping)
        state.progress = {"done": 1, "total": 1}
        state.message = None
        self._record_corpus_manifest(result, shaped)

    async def _shaping_candidates(self, shaping: Dict[str, Any]):
        """Which live records to update and which to delete, spread round-robin across templates."""
        inventory = await self._load_inventory()
        by_template: Dict[str, List[Any]] = {}
        for record in sorted(inventory.live, key=lambda r: r.uid or ""):
            if record.uid and record.ehr_id:
                by_template.setdefault(record.template_id, []).append(record)
        order: List[Any] = []
        depth = 0
        while len(order) < sum(len(v) for v in by_template.values()):
            for template_id in sorted(by_template):
                if depth < len(by_template[template_id]):
                    order.append(by_template[template_id][depth])
            depth += 1
        n_update = int(shaping.get("update") or 0)
        n_delete = int(shaping.get("delete") or 0)
        return order[:n_update], order[n_update:n_update + n_delete]

    async def _shape(self, shaping: Dict[str, Any]) -> Dict[str, int]:
        """Give the corpus a history: update some compositions and delete others through the native API.

        The canonical corpus documents are updated with what happened, so the
        reference evaluators see the latest versions and skip deleted records,
        and scenarios can borrow the touched identifiers via ``{corpus:updated:…}``
        and ``{corpus:deleted:…}``. Candidates are spread across templates.
        """
        to_update, to_delete = await self._shaping_candidates(shaping)
        db = await self._open_db()
        try:
            async with self._make_driver("openehr_rest") as driver:
                for record in to_update:
                    self._check_cancel()
                    await self._shape_update(driver, db, record)
                for record in to_delete:
                    self._check_cancel()
                    await self._shape_delete(driver, db, record)
        finally:
            client = getattr(db, "client", None)
            if client is not None and hasattr(client, "close"):
                client.close()
        return {"updated": len(to_update), "deleted": len(to_delete)}

    async def _current_version_uid(self, driver, record) -> str:
        answer = await driver.call({"method": "GET", "path": f"/ehr/{record.ehr_id}/composition/{record.uid}"})
        uid = _dig(answer.body, "uid.value") if isinstance(answer.body, dict) else None
        if answer.error or answer.status != 200 or not uid:
            raise KehrnelError(
                code="ACCEPTANCE_CORPUS_FAILED",
                status=502,
                message=f"Corpus composition {record.uid} could not be read back through the native API (HTTP {answer.status}): {answer.error_message() or answer.error or 'no uid in the answer'}",
            )
        return str(uid)

    async def _shape_update(self, driver, db, record) -> None:
        previous = await self._current_version_uid(driver, record)
        body = json.loads(json.dumps(record.composition, default=str))
        body.pop("uid", None)
        shifted = _shift_start_time(body)
        answer = await driver.call({
            "method": "PUT",
            "path": f"/ehr/{record.ehr_id}/composition/{record.uid}",
            "headers": {"if-match": f'"{previous}"'},
            "json": body,
        })
        new_uid = (answer.headers or {}).get("etag", "").strip('"') or (_dig(answer.body, "uid.value") if isinstance(answer.body, dict) else None)
        if answer.error or answer.status not in (200, 201, 204) or not new_uid:
            raise KehrnelError(
                code="ACCEPTANCE_CORPUS_FAILED",
                status=502,
                message=f"Corpus composition {record.uid} could not be updated through the native API (HTTP {answer.status}): {answer.error_message() or answer.error or 'no version uid returned'}",
            )
        await db[CORPUS_COLLECTION].update_one(
            {"_id": record.uid},
            {"$set": {"canonicalJSON": body, SHAPING_FIELD: {"version": record.version + 1, "version_uid": str(new_uid), "previous_uid": previous, "deleted": False, "start_time_shifted": shifted, "at": now_iso()}}},
        )

    async def _shape_delete(self, driver, db, record) -> None:
        current = await self._current_version_uid(driver, record)
        answer = await driver.call({"method": "DELETE", "path": f"/ehr/{record.ehr_id}/composition/{current}"})
        if answer.error or answer.status not in (204, 200):
            raise KehrnelError(
                code="ACCEPTANCE_CORPUS_FAILED",
                status=502,
                message=f"Corpus composition {record.uid} could not be deleted through the native API (HTTP {answer.status}): {answer.error_message() or answer.error or 'no detail'}",
            )
        await db[CORPUS_COLLECTION].update_one(
            {"_id": record.uid},
            {"$set": {SHAPING_FIELD: {"version": record.version, "version_uid": current, "previous_uid": record.previous_uid, "deleted": True, "at": now_iso()}}},
        )

    async def _generate_corpus(self) -> Dict[str, Any]:
        """Generate the corpus with Kehrnel's template generator and load it through the native API.

        Compositions come from the same generator the strategies' synthetic op
        uses (``kehrnelGenerator`` over each OPT), seeded, so the recipe is
        reproducible. They enter the sandbox the way a customer's data does:
        ``PUT /ehr/{ehr_id}`` for every patient, then ``POST /ehr/{ehr_id}/composition``
        for every composition, so every record has a real version uid and the
        REST surface under test is what stored it. The canonical body of each
        composition is kept in the corpus collection for the reference evaluators.
        """
        payload = dict(self.plan.corpus.get("payload") or {})
        spec = CorpusSpec(op=str(self.plan.corpus.get("op") or ""), seed=int(self.plan.corpus.get("seed") or 0), payload=payload)
        templates = [t for t in payload.get("templates") or [] if isinstance(t, dict) and t.get("template_id")]
        patient_count = int(payload.get("patient_count") or 0)
        if not templates or patient_count <= 0:
            raise KehrnelError(code="ACCEPTANCE_SUITE_INVALID", status=500, message="The suite's corpus names no templates or no patients.")
        state = self.run.phase("generate")
        rng = random.Random(spec.seed)
        random.seed(spec.seed)  # the template generator draws from the module generator
        factories = {str(t["template_id"]): self._template_generator(read_suite_file(self.suite, str(t["opt"]))) for t in templates if t.get("opt")}
        by_template: Dict[str, int] = {}
        generated = 0
        db = await self._open_db()
        try:
            async with self._make_driver("openehr_rest") as driver:
                for index in range(patient_count):
                    self._check_cancel()
                    ehr_id = f"synthetic-ehr-{uuid.UUID(int=rng.getrandbits(128), version=4)}"
                    answer = await driver.call({"method": "PUT", "path": f"/ehr/{ehr_id}"})
                    if answer.error or answer.status not in (201, 204):
                        raise KehrnelError(code="ACCEPTANCE_CORPUS_FAILED", status=502, message=f"EHR {ehr_id} could not be created through the native API (HTTP {answer.status}): {answer.error_message() or answer.error or 'no detail'}")
                    for template in templates:
                        template_id = str(template["template_id"])
                        factory = factories.get(template_id)
                        if factory is None:
                            continue
                        low = int(template.get("min_per_patient", 1))
                        high = max(low, int(template.get("max_per_patient", low)))
                        for _ in range(rng.randint(low, high)):
                            self._check_cancel()
                            composition = factory()
                            composition.pop("uid", None)
                            answer = await driver.call({"method": "POST", "path": f"/ehr/{ehr_id}/composition", "json": composition})
                            version_uid = (answer.headers or {}).get("etag", "").strip('"') or (_dig(answer.body, "uid.value") if isinstance(answer.body, dict) else None)
                            if answer.error or answer.status != 201 or not version_uid:
                                raise KehrnelError(code="ACCEPTANCE_CORPUS_FAILED", status=502, message=f"A {template_id} composition for {ehr_id} was not accepted by the native API (HTTP {answer.status}): {answer.error_message() or answer.error or 'no version uid returned'}")
                            base_uid = str(version_uid).split("::", 1)[0]
                            await db[CORPUS_COLLECTION].insert_one({
                                "_id": base_uid,
                                "ehr_id": ehr_id,
                                "template_id": template_id,
                                "canonicalJSON": composition,
                                SHAPING_FIELD: {"version": 1, "version_uid": str(version_uid), "deleted": False},
                            })
                            generated += 1
                            by_template[template_id] = by_template.get(template_id, 0) + 1
                    state.message = f"generating compositions · patient {index + 1} of {patient_count} · {generated} compositions"
                    await self._maybe_update()
        finally:
            client = getattr(db, "client", None)
            if client is not None and hasattr(client, "close"):
                client.close()
        return {"patients": patient_count, "generated_docs": generated, "by_template": by_template}

    # ------------------------------------------------------------ operation-pack corpus

    @staticmethod
    def _envelope(uid: str, ehr_id: str, template_id: str, version: int, composition: Dict[str, Any]) -> Dict[str, Any]:
        """The source envelope the analytics converter reads (its default field names)."""
        committed = _dig(composition, "context.start_time.value") or now_iso()
        return {
            "_id": uid,
            "ehr_id": ehr_id,
            "template_name": template_id,
            "template_id": template_id,
            "composition_version": version,
            "composition_date": committed,
            "provider_id": "acceptance",
            "synthetic": True,
            "canonicalJSON": composition,
        }

    async def _ingest(self, driver, envelope: Dict[str, Any], *, deleted: bool = False, expect: str = "projected") -> Dict[str, Any]:
        payload: Dict[str, Any] = {"document": envelope, "accepted_at": now_iso()}
        if deleted:
            payload["deleted"] = True
        answer = await driver.call({"op": "analytics_ingest", "payload": payload})
        body = answer.body if isinstance(answer.body, dict) else {}
        if answer.error or answer.status != 200 or not body.get("ok"):
            raise KehrnelError(
                code="ACCEPTANCE_CORPUS_FAILED",
                status=502,
                message=f"Composition {envelope.get('_id')} ({envelope.get('template_name')}) was not accepted by analytics_ingest (HTTP {answer.status}): {answer.error_message() or answer.error or 'no detail'}",
            )
        if body.get("status") != expect or body.get("decision") not in ("write", "unchanged"):
            raise KehrnelError(
                code="ACCEPTANCE_CORPUS_FAILED",
                status=502,
                message=f"Composition {envelope.get('_id')} ({envelope.get('template_name')}) was published as {body.get('status')!r} ({body.get('decision')!r}), expected {expect!r}. The activation's rules do not cover the corpus the way the suite assumes.",
            )
        return body

    async def _generate_analytics_corpus(self) -> Dict[str, Any]:
        """Generate the corpus with Kehrnel's template generator and publish it through ``analytics_ingest``.

        Every composition becomes a source envelope (the converter's default
        field names) and is published one by one, the way a customer's worker
        does. The canonical body and the envelope are kept in the corpus
        collection so the reference evaluators and ``{corpus:document:n}``
        placeholders can use them.
        """
        payload = dict(self.plan.corpus.get("payload") or {})
        spec = CorpusSpec(op=str(self.plan.corpus.get("op") or ""), seed=int(self.plan.corpus.get("seed") or 0), payload=payload)
        templates = [t for t in payload.get("templates") or [] if isinstance(t, dict) and t.get("template_id")]
        patient_count = int(payload.get("patient_count") or 0)
        if not templates or patient_count <= 0:
            raise KehrnelError(code="ACCEPTANCE_SUITE_INVALID", status=500, message="The suite's corpus names no templates or no patients.")
        state = self.run.phase("generate")
        rng = random.Random(spec.seed)
        random.seed(spec.seed)
        factories = {str(t["template_id"]): self._template_generator(read_suite_file(self.suite, str(t["opt"]))) for t in templates if t.get("opt")}
        by_template: Dict[str, int] = {}
        generated = 0
        db = await self._open_db()
        try:
            async with self._make_driver("strategy_op") as driver:
                for index in range(patient_count):
                    self._check_cancel()
                    ehr_id = f"acceptance-patient-{uuid.UUID(int=rng.getrandbits(128), version=4)}"
                    for template in templates:
                        template_id = str(template["template_id"])
                        factory = factories.get(template_id)
                        if factory is None:
                            continue
                        low = int(template.get("min_per_patient", 1))
                        high = max(low, int(template.get("max_per_patient", low)))
                        for _ in range(rng.randint(low, high)):
                            self._check_cancel()
                            composition = factory()
                            composition.pop("uid", None)
                            uid = f"acceptance-{uuid.UUID(int=rng.getrandbits(128), version=4)}"
                            envelope = self._envelope(uid, ehr_id, template_id, 1, composition)
                            await self._ingest(driver, envelope)
                            await db[CORPUS_COLLECTION].insert_one({
                                "_id": uid,
                                "ehr_id": ehr_id,
                                "template_id": template_id,
                                "canonicalJSON": composition,
                                "envelope": {k: v for k, v in envelope.items() if k != "canonicalJSON"},
                                SHAPING_FIELD: {"version": 1, "version_uid": uid, "deleted": False},
                            })
                            generated += 1
                            by_template[template_id] = by_template.get(template_id, 0) + 1
                    state.message = f"publishing compositions · patient {index + 1} of {patient_count} · {generated} compositions"
                    await self._maybe_update()
        finally:
            client = getattr(db, "client", None)
            if client is not None and hasattr(client, "close"):
                client.close()
        return {"patients": patient_count, "generated_docs": generated, "by_template": by_template}

    async def _shape_analytics(self, shaping: Dict[str, Any]) -> Dict[str, int]:
        """Publish a new version of some compositions and a deletion of others through ``analytics_ingest``."""
        to_update, to_delete = await self._shaping_candidates(shaping)
        db = await self._open_db()
        try:
            async with self._make_driver("strategy_op") as driver:
                for record in to_update:
                    self._check_cancel()
                    body = json.loads(json.dumps(record.composition, default=str))
                    shifted = _shift_start_time(body)
                    version = record.version + 1
                    envelope = self._envelope(record.uid, record.ehr_id, record.template_id, version, body)
                    await self._ingest(driver, envelope)
                    await db[CORPUS_COLLECTION].update_one(
                        {"_id": record.uid},
                        {"$set": {"canonicalJSON": body, "envelope": {k: v for k, v in envelope.items() if k != "canonicalJSON"},
                                  SHAPING_FIELD: {"version": version, "version_uid": f"{record.uid}::{version}", "previous_uid": f"{record.uid}::{record.version}", "deleted": False, "start_time_shifted": shifted, "at": now_iso()}}},
                    )
                for record in to_delete:
                    self._check_cancel()
                    version = record.version + 1
                    envelope = self._envelope(record.uid, record.ehr_id, record.template_id, version, record.composition)
                    await self._ingest(driver, envelope, deleted=True, expect="deleted")
                    await db[CORPUS_COLLECTION].update_one(
                        {"_id": record.uid},
                        {"$set": {"envelope": {k: v for k, v in envelope.items() if k != "canonicalJSON"},
                                  SHAPING_FIELD: {"version": version, "version_uid": f"{record.uid}::{version}", "previous_uid": f"{record.uid}::{record.version}", "deleted": True, "at": now_iso()}}},
                    )
        finally:
            client = getattr(db, "client", None)
            if client is not None and hasattr(client, "close"):
                client.close()
        return {"updated": len(to_update), "deleted": len(to_delete)}

    @staticmethod
    def _template_generator(opt_xml: bytes) -> Callable[[], Dict[str, Any]]:
        """A factory of random canonical compositions for one OPT (Kehrnel's own template generator)."""
        import tempfile
        from pathlib import Path

        from kehrnel.engine.domains.openehr.templates.generator import kehrnelGenerator
        from kehrnel.engine.domains.openehr.templates.parser import TemplateParser

        with tempfile.NamedTemporaryFile(suffix=".opt", delete=False) as handle:
            handle.write(opt_xml)
            path = Path(handle.name)
        try:
            generator = kehrnelGenerator(TemplateParser(path))
        finally:
            path.unlink(missing_ok=True)
        return lambda: json.loads(json.dumps(generator.generate_random(), default=str))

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
            return OpenEhrRestDriver(
                self.app, env_id=env_id, slot=self.plan.slot, data_store=store_id, api_key=self.api_key,
                base_path=self.suite.base_path or DEFAULT_BASE_PATH,
            )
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
        if kind == "rule":
            # ``{rule:<template_id>}``: the revision of the rule the suite ships for that template.
            template_id = name.split(":", 1)[1]
            for entry in (self.plan.corpus.get("payload") or {}).get("templates") or []:
                if isinstance(entry, dict) and str(entry.get("template_id")) == template_id and entry.get("rule"):
                    rule = json.loads(read_suite_file(self.suite, str(entry["rule"])).decode("utf-8"))
                    revision = rule.get("revision") if isinstance(rule, dict) else None
                    if revision:
                        self.values[name] = str(revision)
                        return self.values[name]
            raise KehrnelError(code="ACCEPTANCE_SCENARIO_BLOCKED", status=409, message=f"The suite ships no rule for template {template_id!r}.")
        raise KehrnelError(code="ACCEPTANCE_SCENARIO_BLOCKED", status=409, message=f"{name} was never captured by an earlier scenario.")

    def _resolve(self, value: Any) -> Any:
        if isinstance(value, str):
            whole = PLACEHOLDER.fullmatch(value)
            if whole and whole.group(1).startswith("corpus:") and ":document:" in whole.group(1):
                # A whole-string placeholder may stand for a document, not just a scalar.
                if self.inventory is None:
                    raise KehrnelError(code="ACCEPTANCE_SCENARIO_BLOCKED", status=409, message="The corpus inventory is not loaded.")
                document = resolve_corpus_object(self.inventory, whole.group(1))
                if document is None:
                    raise KehrnelError(code="ACCEPTANCE_SCENARIO_BLOCKED", status=409, message=f"{whole.group(1)} has no value in this corpus.")
                return json.loads(json.dumps(document, default=str))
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
        for dotted, ref in (request.pop("text_files", None) or {}).items():
            # ``text_files``: {"payload.opt_xml": "fixtures/templates/x.opt"} puts a file's text at a path of the request.
            _set_path(request, str(dotted), read_suite_file(self.suite, str(ref)).decode("utf-8"))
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


def _set_path(target: Dict[str, Any], dotted: str, value: Any) -> None:
    steps = [s for s in dotted.split(".") if s]
    current = target
    for step in steps[:-1]:
        nxt = current.get(step)
        if not isinstance(nxt, dict):
            nxt = {}
            current[step] = nxt
        current = nxt
    if steps:
        current[steps[-1]] = value


def _shift_start_time(composition: Dict[str, Any], days: int = 1) -> bool:
    """Move ``context/start_time`` forward so an updated version differs in a queried value. Returns whether it did."""
    from datetime import datetime, timedelta

    context = composition.get("context")
    start = context.get("start_time") if isinstance(context, dict) else None
    value = start.get("value") if isinstance(start, dict) else None
    if not isinstance(value, str):
        return False
    try:
        moment = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError:
        return False
    shifted = moment + timedelta(days=days)
    start["value"] = shifted.strftime("%Y-%m-%dT%H:%M:%S") if moment.tzinfo is None and "." not in value else shifted.isoformat()
    return True
