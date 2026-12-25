"""A run end to end with a fake driver and an in-memory store: phases, outcomes, diagnostics, cancel, report, compare."""
from __future__ import annotations

import asyncio
import json
from typing import Any, Dict, List

import pytest

from kehrnel.engine.core.acceptance import report as _report
from kehrnel.engine.core.acceptance.corpus import CorpusInventory
from kehrnel.engine.core.acceptance.drivers.base import DriverAnswer
from kehrnel.engine.core.acceptance.executor import RunExecutor
from kehrnel.engine.core.acceptance.models import PHASES, ComparisonKey, Outcome, PhaseState, Plan, Run, Suite, now_iso
from kehrnel.engine.core.errors import KehrnelError


class MemoryStore:
    def __init__(self):
        self.runs: Dict[str, dict] = {}
        self.artifacts: Dict[str, dict] = {}
        self.updates = 0

    async def update_run(self, run, fields=None):
        self.updates += 1
        if self.runs.get(run.run_id, {}).get("status") in ("completed", "failed", "cancelled"):
            return
        self.runs[run.run_id] = run.model_dump(mode="json")

    async def finalize_run(self, run):
        self.runs[run.run_id] = run.model_dump(mode="json")

    async def save_artifact(self, run_id, scenario_id, content):
        self.artifacts[f"{run_id}/{scenario_id}"] = content
        return f"{run_id}/{scenario_id}"


class FakeDriver:
    """Answers by path: counts from a fixed corpus, lifecycle echoes, one failure."""

    def __init__(self, answers: Dict[str, Any], calls: List[dict], delay: float = 0.0):
        self.answers, self.calls, self.delay = answers, calls, delay

    async def __aenter__(self):
        return self

    async def __aexit__(self, *exc):
        return None

    async def call(self, request):
        self.calls.append(request)
        if self.delay:
            await asyncio.sleep(self.delay)
        key = f"{request.get('method')} {request.get('path')}"
        answer = self.answers.get(key) or self.answers.get(request.get("path"))
        if callable(answer):
            answer = answer(request)
        if answer is None:
            return DriverAnswer(status=404, body={"error": {"code": "NOT_FOUND", "message": key}}, elapsed_ms=1, bytes=10)
        return answer


SUITE = {
    "id": "fake.suite", "version": "1", "kind": "conformance", "contract_ids": ["openehr.rest", "openehr.aql"],
    "corpus": {"seed": 7, "payload": {"patient_count": 2, "templates": [{"template_id": "t", "min_per_patient": 1, "max_per_patient": 1}]}},
    "scenarios": [
        {"id": "ehr-1", "category": "EHR", "name": "Create EHR", "driver": "openehr_rest",
         "request": {"method": "PUT", "path": "/ehr/{ehr:main}", "capture": {"ehr:created": {"json": "ehr_id.value"}}},
         "expected": {"source": "lifecycle", "status": 201, "value": {"ehr_id": {"value": "{ehr:main}"}}}},
        {"id": "aql-1", "category": "AQL", "name": "Count", "driver": "openehr_rest",
         "request": {"method": "POST", "path": "/query/aql", "body_text": "SELECT count(c) FROM EHR e CONTAINS COMPOSITION c"},
         "expected": {"source": "evaluator", "ref": "count_compositions", "status": 200}},
        {"id": "aql-2", "category": "AQL", "name": "Per patient", "driver": "openehr_rest",
         "request": {"method": "POST", "path": "/query/aql", "body_text": "SELECT count(c) FROM EHR e[ehr_id/value='{corpus:ehr_id:0}'] CONTAINS COMPOSITION c"},
         "expected": {"source": "evaluator", "ref": "count_compositions", "value": {"ehr_id": "{corpus:ehr_id:0}"}, "status": 200}},
        {"id": "aql-3", "category": "AQL", "name": "Wrong answer", "driver": "openehr_rest",
         "request": {"method": "POST", "path": "/query/wrong"},
         "expected": {"source": "evaluator", "ref": "distinct_ehr_count", "status": 200}},
        {"id": "aql-s", "category": "AQL", "name": "Needs search", "driver": "openehr_rest", "requires": ["atlas_search"],
         "request": {"method": "POST", "path": "/query/aql"}, "expected": {"source": "rule", "ref": "accepted"}},
        {"id": "comp-1", "category": "COMPOSITION", "name": "Never captured", "driver": "openehr_rest",
         "request": {"method": "GET", "path": "/ehr/{ehr:main}/composition/{composition:nope}"},
         "expected": {"source": "lifecycle", "status": 200}},
    ],
}

CORPUS = [
    {"ehr_id": "p1", "template_id": "t", "canonicalJSON": {"context": {"start_time": {"value": "2024-01-01T00:00:00Z"}}}},
    {"ehr_id": "p1", "template_id": "t", "canonicalJSON": {"context": {"start_time": {"value": "2024-02-01T00:00:00Z"}}}},
    {"ehr_id": "p2", "template_id": "t", "canonicalJSON": {"context": {"start_time": {"value": "2024-03-01T00:00:00Z"}}}},
]


def _answers():
    def put_ehr(request):
        ehr_id = request["path"].rsplit("/", 1)[-1]
        return DriverAnswer(status=201, body={"ehr_id": {"value": ehr_id}}, elapsed_ms=18, bytes=410)

    def count(request):
        text = request.get("body_text") or ""
        rows = [[2]] if "ehr_id/value='p1'" in text else [[0]] if "ehr_id/value=" in text else [[3]]
        return DriverAnswer(status=200, body={"columns": [{"name": "count"}], "rows": rows}, elapsed_ms=412, bytes=1229)

    return {
        "PUT": None,
        "/query/aql": count,
        "/query/wrong": DriverAnswer(status=200, body={"rows": [[9]]}, elapsed_ms=5, bytes=20),
        "PUT /ehr/{ehr}": put_ehr,
    }


class FakeExecutor(RunExecutor):
    def __init__(self, *args, answers, calls, delay=0.0, **kwargs):
        super().__init__(*args, **kwargs)
        self._answers, self._calls, self._delay = answers, calls, delay
        self.generated = 0

    def _make_driver(self, driver_id):
        answers = dict(self._answers)

        def put_ehr(request):
            return DriverAnswer(status=201, body={"ehr_id": {"value": request["path"].rsplit("/", 1)[-1]}}, elapsed_ms=18, bytes=410)

        def route(request):
            if request["method"] == "PUT" and request["path"].startswith("/ehr/"):
                return put_ehr(request)
            answer = answers.get(request["path"])
            return answer(request) if callable(answer) else answer

        class Router(FakeDriver):
            async def call(inner, request):
                inner.calls.append(request)
                if inner.delay:
                    await asyncio.sleep(inner.delay)
                answer = route(request)
                return answer if answer is not None else DriverAnswer(status=404, body={"error": {"code": "NOT_FOUND", "message": "x"}}, elapsed_ms=1, bytes=5)

        return Router(answers, self._calls, self._delay)

    async def _generate_corpus(self):
        self.generated += 1
        return {"patients": 2, "generated_docs": 3, "by_template": {"t": 3}}

    async def _load_inventory(self):
        return CorpusInventory.from_documents(CORPUS)

    async def _mongodb_version(self):
        return "8.0.0"


def _plan(suite: Suite, env="env-1", store="store-2", release="sha256:r1", corpus_digest=None, will_not_run=None) -> Plan:
    key = ComparisonKey(suite_id=suite.id, suite_version=suite.version, corpus_digest=corpus_digest or suite.corpus.digest(), strategy_id="openehr.rps_dual", strategy_name="openEHR RPS Dual", strategy_version="1.4", configuration_release_digest=release, configuration_release_version=4, data_store_id=store, environment_id=env)
    return Plan(plan_id="plan-1", created_at=now_iso(), expires_at=now_iso(), environment_id=env, slot="openehr", suite_id=suite.id, suite_version=suite.version,
                data_store={"id": store, "database": "acceptance_db", "purpose": "test"}, configuration_release={"digest": release, "version": 4},
                corpus={"seed": 7, "digest": key.corpus_digest, "description": "synthetic", "payload": suite.corpus.payload, "op": "synthetic_generate_batch"},
                scenarios={"total": len(suite.scenarios), "required": len(suite.scenarios), "optional": 0, "will_run": len(suite.scenarios) - 1},
                will_not_run=will_not_run if will_not_run is not None else [{"count": 1, "reason": "atlas_search unavailable in this environment (blocked)", "outcome": "blocked", "scenario_ids": ["aql-s"]}], key=key)


def _run(plan: Plan, run_id="run-1") -> Run:
    return Run(run_id=run_id, key=plan.key, plan_id=plan.plan_id, phases=[PhaseState(name=p) for p in PHASES])


async def _execute(run_id="run-1", delay=0.0, cancel_after=None):
    suite = Suite.model_validate(SUITE)
    plan = _plan(suite)
    run = _run(plan, run_id)
    store = MemoryStore()
    calls: List[dict] = []
    cancel = asyncio.Event()
    executor = FakeExecutor(runtime=None, app=None, suite=suite, plan=plan, run=run, store=store, activation=None, manifest=None, cancel=cancel, answers=_answers(), calls=calls, delay=delay)
    if cancel_after is not None:
        async def trip():
            await asyncio.sleep(cancel_after)
            cancel.set()
        asyncio.get_running_loop().create_task(trip())
    result = await executor.execute()
    return result, store, calls, executor


@pytest.mark.asyncio
async def test_a_run_walks_the_phases_and_judges_every_scenario_once():
    run, store, calls, executor = await _execute()
    assert run.status == "completed" and run.error is None
    assert [p.status for p in run.phases] == ["done"] * 5
    assert executor.generated == 1
    by_id = {o.id: o for o in run.outcomes}
    assert set(by_id) == {s["id"] for s in SUITE["scenarios"]}
    assert by_id["ehr-1"].outcome == "passed"
    assert by_id["aql-1"].outcome == "passed"          # 3 compositions, evaluator agrees
    assert by_id["aql-2"].outcome == "passed"          # placeholder resolved to the first patient; corpus and strategy agree on 2
    assert by_id["aql-3"].outcome == "failed" and "Rows differ" in by_id["aql-3"].message
    assert by_id["aql-s"].outcome == "blocked" and by_id["aql-s"].diagnostic is None
    assert by_id["comp-1"].outcome == "blocked" and "never captured" in by_id["comp-1"].message
    # Diagnostics only where the strategy was actually called.
    assert by_id["aql-1"].diagnostic.elapsed_ms == 412 and by_id["aql-1"].diagnostic.rows == 1 and by_id["aql-1"].diagnostic.bytes == 1229
    assert by_id["comp-1"].diagnostic is None
    # The EHR placeholder resolved to one uuid and the capture kept it.
    created = [c for c in calls if c["method"] == "PUT"][0]["path"].rsplit("/", 1)[-1]
    assert executor.values["ehr:main"] == created == executor.values["ehr:created"]
    # Summary and manifest.
    assert run.summary["outcomes"]["passed"] == 3 and run.summary["required"]["total"] == 6
    assert run.manifest["mongodb_version"] == "8.0.0" and run.manifest["corpus"]["inventory"]["compositions"] == 3
    assert run.manifest["strategy"]["id"] == "openehr.rps_dual"
    # Artifacts exist for the failure only.
    assert set(store.artifacts) == {"run-1/aql-3"}
    assert store.artifacts["run-1/aql-3"]["expected"] == {"rows": [[2]]}
    assert store.runs["run-1"]["status"] == "completed"


@pytest.mark.asyncio
async def test_cancelling_marks_the_rest_not_run_and_keeps_executed_outcomes():
    run, store, calls, _ = await _execute(run_id="run-c", delay=0.05, cancel_after=0.12)
    assert run.status == "cancelled"
    outcomes = {o.id: o.outcome for o in run.outcomes}
    assert outcomes["ehr-1"] == "passed"
    assert "not_run" in outcomes.values()
    assert all(o.diagnostic is None for o in run.outcomes if o.outcome == "not_run")
    assert run.summary["scenarios"] == 6
    assert run.phases[2].status == "cancelled"  # the interrupted phase; later phases are "skipped"
    assert all(p.status == "skipped" for p in run.phases[3:])
    assert store.runs["run-c"]["status"] == "cancelled"


@pytest.mark.asyncio
async def test_report_hides_environment_and_database_and_compare_lists_changes():
    first, *_ = await _execute(run_id="run-a")
    second, *_ = await _execute(run_id="run-b")
    second.outcomes[3].outcome = Outcome.passed  # aql-3 fixed in the second run
    second.key = second.key.model_copy(update={"configuration_release_digest": "sha256:r2", "configuration_release_version": 5})
    markdown = _report.render(first, "markdown", "Fake suite")
    assert markdown["filename"] == "acceptance-run-a.md" and markdown["format"] == "markdown"
    assert "env-1" not in markdown["content"] and "acceptance_db" not in markdown["content"]
    assert "Diagnostic timing (this run only, not a benchmark)" in markdown["content"]
    assert "Required scenarios: 3 of 6 passed." in markdown["content"]
    public = json.loads(_report.render(first, "json")["content"])
    assert "environment_id" not in public["key"] and "host" not in public["manifest"]
    comparison = _report.compare(first, second)
    assert comparison["changed"] == [{"id": "aql-3", "category": "AQL", "name": "Wrong answer", "from": "failed", "to": "passed"}]
    assert comparison["unchanged"] == 5
    foreign = second.model_copy(deep=True)
    foreign.key = foreign.key.model_copy(update={"corpus_digest": "sha256:other"})
    with pytest.raises(KehrnelError) as excinfo:
        _report.compare(first, foreign)
    assert excinfo.value.code == "RUNS_NOT_COMPARABLE" and excinfo.value.details == {"differs": ["corpus_digest"]}
