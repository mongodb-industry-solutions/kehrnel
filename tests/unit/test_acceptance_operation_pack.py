"""The analytics operation pack: it loads, its rules cover its corpus, and a run through
``analytics_ingest`` with a faithful fake of the strategy passes every scenario."""
from __future__ import annotations

import asyncio
import json
import re
from pathlib import Path
from typing import Any, Dict, List

import pytest

from kehrnel.engine.core.acceptance import report as _report
from kehrnel.engine.core.acceptance.corpus import CORPUS_COLLECTION, CorpusInventory, evaluate_reference, resolve_corpus_object
from kehrnel.engine.core.acceptance.drivers.base import DriverAnswer
from kehrnel.engine.core.acceptance.drivers.strategy_op import StrategyOpDriver
from kehrnel.engine.core.acceptance.executor import RunExecutor
from kehrnel.engine.core.acceptance.expectations import judge
from kehrnel.engine.core.acceptance.models import ANALYTICS_INGEST_OP, PHASES, ComparisonKey, Expectation, PhaseState, Plan, Run, Scenario, Suite, now_iso, outcome_value
from kehrnel.engine.core.acceptance.planner import build_plan, classify, corpus_spec, templates_without_rules
from kehrnel.engine.core.acceptance.registry import SuiteRegistry
from kehrnel.engine.core.errors import KehrnelError
from kehrnel.engine.core.manifest import StrategyManifest

ROOT = Path(__file__).resolve().parents[2]
SUITE_DIR = ROOT / "src/kehrnel/acceptance/suites/openehr.analytics.operation-pack/0.1.0"


def _manifest(relative: str) -> StrategyManifest:
    return StrategyManifest.model_validate(json.loads((ROOT / relative).read_text(encoding="utf-8")))


@pytest.fixture(scope="module")
def analytics():
    return _manifest("src/kehrnel/engine/strategies/openehr/analytics/manifest.json")


@pytest.fixture(scope="module")
def suite(analytics):
    return SuiteRegistry().get(analytics, "openehr.analytics.operation-pack")


@pytest.fixture(scope="module")
def rules(suite):
    return [json.loads((SUITE_DIR / t["rule"]).read_text()) for t in suite.corpus.payload["templates"]]


def test_the_pack_loads_and_names_only_promoted_operations(suite, analytics):
    assert suite.kind == "operation-pack"
    assert suite.version == "0.1.0"
    assert suite.contract_ids == ["openehr.analytics.operations"]
    assert suite.corpus.op == ANALYTICS_INGEST_OP
    assert len(suite.scenarios) >= 24
    assert all(s.driver == "strategy_op" for s in suite.scenarios)
    claimed = {op.name for op in analytics.ops}
    for scenario in suite.scenarios:
        assert scenario.request["op"] in claimed, scenario.id
        assert scenario.advertised_by == [scenario.request["op"]]
    # Every operation the contract promotes is exercised.
    contract = next(c for c in analytics.interaction_contracts if c.id == "openehr.analytics.operations")
    assert set(contract.operations) <= {s.request["op"] for s in suite.scenarios}
    assert classify(suite.scenarios, features=set(), manifest=analytics) == {}
    assert {s.category for s in suite.scenarios} == {"Rules & setup", "Projection agreement", "Plans & jobs", "Authoring", "Rejections"}


def test_the_pack_applies_to_the_analytics_strategy_only(analytics):
    registry = SuiteRegistry()
    assert [s.id for s in registry.for_manifest(analytics)] == ["openehr.analytics.operation-pack"]
    for pack in ("rps_dual", "rps_dual_ibm"):
        ids = [s.id for s in registry.for_manifest(_manifest(f"src/kehrnel/engine/strategies/openehr/{pack}/manifest.json"))]
        assert "openehr.analytics.operation-pack" not in ids


def test_shipped_rules_are_the_strategys_own_derivation_and_cover_the_corpus(suite, rules):
    from kehrnel.engine.domains.openehr.analytics.default_mapping import finalize_proposal, propose_from_opt

    spec = corpus_spec(suite)
    assert templates_without_rules(spec, {"rules": rules}) == []
    assert templates_without_rules(spec, {"rules": []}) == ["sample_laboratory_v0.4", "sample_immunization_list_v0.5"]
    assert templates_without_rules(spec, {"rules": rules[:1]}) == ["sample_immunization_list_v0.5"]
    assert templates_without_rules(spec, {"rules": [{"broken": True}]}) == ["sample_laboratory_v0.4", "sample_immunization_list_v0.5"]
    lab = suite.corpus.payload["templates"][0]
    derived = finalize_proposal(propose_from_opt((SUITE_DIR / lab["opt"]).read_bytes(), epoch=1, effective_at=rules[0]["effective_at"]))
    assert {k: v for k, v in derived.items() if k != "_id"} == rules[0]  # the config schema has no _id on a rule
    assert "_id" not in rules[0] and rules[0]["revision"]
    # A REST suite's corpus never asks for rules.
    rest = SuiteRegistry().get(_manifest("src/kehrnel/engine/strategies/openehr/rps_dual/manifest.json"), "openehr.rest-aql")
    assert templates_without_rules(corpus_spec(rest), {}) == []


def test_pack_files_carry_no_customer_or_environment_identifiers():
    text = "\n".join(p.read_text(encoding="utf-8", errors="ignore") for p in SUITE_DIR.rglob("*") if p.is_file())
    assert not re.search(r"tieto|catsalut|hc3|mongodb://", text, re.I)


def test_plan_digest_is_stable_for_the_pack(suite, analytics):
    store = {"id": "store-3", "database": "acceptance_analytics", "purpose": "test"}
    release = {"digest": "sha256:r", "version": 1, "kind": "activation-config"}
    first = build_plan(env_id="e", slot="openehr:analytics", suite=suite, store=store, release=release, manifest=analytics, features=set())
    second = build_plan(env_id="e", slot="openehr:analytics", suite=suite, store=store, release=release, manifest=analytics, features=set())
    assert first.key.corpus_digest == second.key.corpus_digest
    assert first.corpus["op"] == ANALYTICS_INGEST_OP
    assert "4 updated and 4 deleted" in first.corpus["description"]


# --- corpus objects and the analytics evaluator -------------------------------

DOCS = [
    {"_id": "c1", "ehr_id": "p1", "template_id": "lab", "canonicalJSON": {"_type": "COMPOSITION"}, "envelope": {"_id": "c1", "ehr_id": "p1", "template_name": "lab", "template_id": "lab", "provider_id": "acceptance"}, "acceptance": {"version": 1, "deleted": False}},
    {"_id": "c2", "ehr_id": "p1", "template_id": "imm", "canonicalJSON": {"_type": "COMPOSITION"}, "envelope": {"_id": "c2", "ehr_id": "p1", "template_name": "imm", "template_id": "imm"}, "acceptance": {"version": 2, "deleted": False}},
    {"_id": "c3", "ehr_id": "p2", "template_id": "lab", "canonicalJSON": {"_type": "COMPOSITION"}, "envelope": {"_id": "c3", "ehr_id": "p2", "template_name": "lab", "template_id": "lab"}, "acceptance": {"version": 2, "deleted": True}},
    {"_id": "c4", "ehr_id": "p3", "template_id": "lab", "canonicalJSON": {"_type": "COMPOSITION"}, "acceptance": {"version": 1, "deleted": False}},
]


def test_corpus_documents_and_group_counts_follow_the_live_corpus():
    inventory = CorpusInventory.from_documents(DOCS)
    first = resolve_corpus_object(inventory, "corpus:document:0")
    assert first["_id"] == "c1" and first["composition_version"] == 1 and first["canonicalJSON"] == {"_type": "COMPOSITION"} and first["provider_id"] == "acceptance"
    assert resolve_corpus_object(inventory, "corpus:updated:document:0")["composition_version"] == 2
    deleted = resolve_corpus_object(inventory, "corpus:deleted:document:0")
    assert deleted["_id"] == "c3" and deleted["composition_version"] == 2
    # A record without a stored envelope still yields one from what the corpus knows.
    assert resolve_corpus_object(inventory, "corpus:document:2")["template_name"] == "lab"
    assert resolve_corpus_object(inventory, "corpus:document:9") is None
    assert resolve_corpus_object(inventory, "corpus:ehr_id:0") is None
    assert evaluate_reference(inventory, "analytics_group_count", {"measure": "compositions", "group_by": "all"})["rows"] == [["All", 3]]
    assert evaluate_reference(inventory, "analytics_group_count", {"measure": "compositions", "group_by": "template_name"})["rows"] == [["imm", 1], ["lab", 2]]
    assert evaluate_reference(inventory, "analytics_group_count", {"measure": "patients", "group_by": "all"})["rows"] == [["All", 2]]
    assert evaluate_reference(inventory, "analytics_group_count", {"measure": "compositions", "group_by": "all", "template_id": "lab"})["rows"] == [["All", 2]]


def test_object_rows_are_the_native_shape_of_an_operation():
    inventory = CorpusInventory.from_documents(DOCS)
    expected = Expectation(source="evaluator", ref="analytics_group_count", value={"measure": "compositions", "group_by": "template_name"}, columns=["group", "value"])
    # Declared columns order the keyed rows, whatever order the operation emits them in.
    body = {"rows": [{"value": 2, "group": "lab"}, {"group": "imm", "value": 1}], "executed": True}
    op_scenario = Scenario(id="q", category="c", name="n", driver="strategy_op", request={"op": "analytics_query"}, expected=expected)
    assert judge(op_scenario, DriverAnswer(status=200, body=body), inventory)[0].value == "passed"
    rest_scenario = Scenario(id="q", category="c", name="n", driver="openehr_rest", request={"method": "POST", "path": "/query/aql"}, expected=expected)
    assert judge(rest_scenario, DriverAnswer(status=200, body=body), inventory)[0].value == "partial"


def test_strategy_op_driver_answers_rejections_like_the_http_route():
    import jsonschema

    class Runtime:
        def __init__(self, exc):
            self.exc = exc

        async def dispatch(self, env_id, op, payload):
            raise self.exc

    async def call(exc):
        async with StrategyOpDriver(Runtime(exc), env_id="e", slot="openehr:analytics", data_store="store-1") as driver:
            return await driver.call({"op": "analytics_query", "payload": {"query": {}}})

    rejected = asyncio.run(call(ValueError("Unsupported analytical query")))
    assert rejected.status == 400 and rejected.body["error"]["code"] == "OP_REJECTED" and not rejected.error
    schema = asyncio.run(call(jsonschema.ValidationError("'accepted_at' is a required property")))
    assert schema.status == 400
    crashed = asyncio.run(call(RuntimeError("boom")))
    assert crashed.status == 0 and crashed.error and "RuntimeError" in crashed.error
    forbidden = asyncio.run(call(KehrnelError(code="STORE_REFUSED", status=409, message="no")))
    assert forbidden.status == 409 and forbidden.body["error"]["code"] == "STORE_REFUSED"


# --- a whole run against a faithful fake of the analytics strategy -------------


class MemoryStore:
    def __init__(self):
        self.runs: Dict[str, dict] = {}
        self.artifacts: Dict[str, dict] = {}

    async def update_run(self, run, fields=None):
        self.runs[run.run_id] = run.model_dump(mode="json")

    async def finalize_run(self, run):
        self.runs[run.run_id] = run.model_dump(mode="json")

    async def save_artifact(self, run_id, scenario_id, content):
        self.artifacts[f"{run_id}/{scenario_id}"] = content
        return f"{run_id}/{scenario_id}"


class Cursor:
    def __init__(self, rows):
        self.rows = rows

    async def to_list(self, length=None):
        return self.rows


class Collection:
    def __init__(self):
        self.docs: Dict[str, dict] = {}

    async def insert_one(self, document):
        self.docs[document["_id"]] = json.loads(json.dumps(document, default=str))

    async def update_one(self, query, update):
        doc = self.docs[query["_id"]]
        for key, value in update.get("$set", {}).items():
            doc[key] = json.loads(json.dumps(value, default=str))

    def find(self, query, projection=None):
        return Cursor([dict(d) for d in self.docs.values()])

    async def estimated_document_count(self):
        return len(self.docs)


class Database:
    def __init__(self):
        self.collections: Dict[str, Collection] = {}

    def __getitem__(self, name):
        return self.collections.setdefault(name, Collection())


class FakeAnalytics:
    """What the analytics strategy would answer, derived from what was ingested."""

    def __init__(self, rules: List[dict]):
        self.rules = rules
        self.published: Dict[str, dict] = {}
        self.calls: List[dict] = []

    async def __aenter__(self):
        return self

    async def __aexit__(self, *exc):
        return None

    def _live(self):
        return [d for d in self.published.values() if not d["deleted"]]

    async def call(self, request):
        self.calls.append(request)
        op, payload = request["op"], request.get("payload") or {}
        try:
            return DriverAnswer(status=200, body=self._answer(op, payload), elapsed_ms=1, bytes=10)
        except ValueError as exc:
            return DriverAnswer(status=400, body={"error": {"code": "OP_REJECTED", "message": str(exc)}}, elapsed_ms=1, bytes=10)

    def _answer(self, op, payload) -> Dict[str, Any]:
        if op == "analytics_ingest":
            document = payload["document"]
            if "accepted_at" not in payload or not document.get("ehr_id"):
                raise ValueError("'accepted_at' is a required property")
            entry = self.published.get(document["_id"])
            if entry and int(document["composition_version"]) <= entry["version"]:
                return {"ok": True, "composition_id": document["_id"], "decision": "stale", "status": entry["status"], "facts": 0}
            status = "deleted" if payload.get("deleted") else "projected"
            self.published[document["_id"]] = {"ehr_id": document["ehr_id"], "template": document["template_name"], "version": int(document["composition_version"]), "deleted": status == "deleted", "status": status}
            return {"ok": True, "composition_id": document["_id"], "decision": "write", "status": status, "facts": 0 if status == "deleted" else 3}
        if op == "analytics_preview":
            version = int(payload["document"]["composition_version"])
            if payload.get("deleted"):
                return {"ok": True, "state": {"status": "deleted", "source_version": version}, "facts": [], "activity": None}
            return {"ok": True, "state": {"status": "projected", "source_version": version}, "facts": [{}], "activity": {"context": {"patient_id": payload["document"]["ehr_id"]}}}
        if op == "analytics_query":
            q = payload["query"]
            if q.get("view") not in ("activity", "clinical"):
                raise ValueError("Unsupported analytical query")
            if not (q.get("template") or (q.get("start") and q.get("end"))):
                raise ValueError("activity requires a predicate on an indexed leading field; narrow the scope or use prepared activity summaries")
            rows = self._live()
            if q.get("template"):
                rows = [r for r in rows if r["template"] == q["template"]]
            groups: Dict[str, List[dict]] = {}
            for row in rows:
                groups.setdefault("All" if q.get("group_by", "all") == "all" else row["template"], []).append(row)
            measure = q.get("measure", "compositions")
            out = [{"value": len({r["ehr_id"] for r in v}) if measure == "patients" else len(v), "group": k} for k, v in groups.items()]  # value first, as the strategy answers
            return {"rows": out, "executed": True, "selection": {"engine": q.get("engine", "native")}}
        if op == "analytics_timeline":
            if payload["start"] >= payload["end"]:
                raise ValueError("Timeline requires a bounded non-empty time window")
            rows = [{"dataset": "activity", "_id": uid, "context": {"patient_id": d["ehr_id"]}} for uid, d in self.published.items() if d["ehr_id"] == payload["patient_id"] and not d["deleted"]]
            return {"rows": rows, "has_more": False}
        if op == "analytics_coverage":
            return {"ok": True, "rows": [d for d in self.published.values() if d["status"] == "needs_rules"]}
        if op == "analytics_rules":
            return {"ok": True, "revision": "set", "rules": [{"revision": r["revision"], "epoch": r["epoch"]} for r in self.rules]}
        if op == "analytics_validate_setup":
            return {"ok": True, "configuration": {}, "database_writes": False}
        if op == "analytics_serving_catalog":
            return {"catalog": {}, "contract": "openehr-business-analytics/v1"}
        if op == "analytics_business_catalog":
            if not payload.get("as_of"):
                raise ValueError("'as_of' is a required property")
            return {"ok": True, "rows": []}
        if op in ("analytics_index_status", "analytics_source_inspection_plan"):
            return {"ok": True}
        if op == "analytics_reprocessing_plan":
            assert payload["rule_revision"] in {r["revision"] for r in self.rules}
            return {"ok": True, "submitted": False, "source_writes": False, "execution": "external_worker", "job": {}}
        if op == "analytics_jobs":
            return {"ok": True, "rows": []}
        if op == "analytics_default_mapping":
            assert payload["opt_xml"].lstrip().startswith("<"), "the OPT text was not attached"
            return {"ok": True, "proposal": {"fields": []}}
        if op == "analytics_validate_draft":
            assert payload["opt_xml"].lstrip().startswith("<")
            return {"rule": {"revision": "draft"}, "revision": "draft"}
        if op == "analytics_patient_snapshot":
            if not payload["document"].get("snapshot", {}).get("as_of"):
                raise ValueError("Patient metadata requires an explicit snapshot time")
            return {"ok": True}
        raise AssertionError(f"unexpected operation {op}")


class PackExecutor(RunExecutor):
    def __init__(self, *args, fake: FakeAnalytics, db: Database, **kwargs):
        super().__init__(*args, open_store_db=self._db, **kwargs)
        self.fake, self.db = fake, db

    async def _db(self):
        return self.db

    def _make_driver(self, driver_id):
        assert driver_id == "strategy_op"
        return self.fake

    async def _mongodb_version(self):
        return "8.0.0"


def _small_suite(suite: Suite) -> Suite:
    data = suite.model_dump(mode="json")
    data["corpus"]["payload"]["patient_count"] = 3
    data["corpus"]["payload"]["shaping"] = {"update": 1, "delete": 1}
    data["source"] = suite.source
    small = Suite.model_validate({k: v for k, v in data.items() if k != "source"})
    small.source = suite.source
    return small


def _plan(suite: Suite) -> Plan:
    spec = corpus_spec(suite)
    key = ComparisonKey(suite_id=suite.id, suite_version=suite.version, corpus_digest=spec.digest(), strategy_id="openehr.analytics", strategy_name="openEHR Analytical Facts", strategy_version="0.1.0", configuration_release_digest="sha256:r", configuration_release_version=1, data_store_id="store-3", environment_id="e")
    return Plan(plan_id="plan-1", created_at=now_iso(), expires_at=now_iso(), environment_id="e", slot="openehr:analytics", suite_id=suite.id, suite_version=suite.version,
                data_store={"id": "store-3", "database": "acceptance_analytics", "purpose": "test"}, configuration_release={"digest": "sha256:r", "version": 1},
                corpus={"seed": spec.seed, "digest": spec.digest(), "description": "synthetic", "payload": spec.payload, "definition_digests": spec.definition_digests, "op": spec.op},
                scenarios={"total": len(suite.scenarios), "required": len(suite.scenarios), "optional": 0, "will_run": len(suite.scenarios)}, will_not_run=[], key=key)


def test_a_run_publishes_the_corpus_through_the_operations_and_every_scenario_passes(suite, rules):
    small = _small_suite(suite)
    plan = _plan(small)
    run = Run(run_id="run-pack", key=plan.key, plan_id=plan.plan_id, phases=[PhaseState(name=p) for p in PHASES])
    fake, db, store = FakeAnalytics(rules), Database(), MemoryStore()
    executor = PackExecutor(runtime=None, app=None, suite=small, plan=plan, run=run, store=store, activation=None, manifest=None, fake=fake, db=db)
    result = asyncio.run(executor.execute())

    assert result.status == "completed", result.error
    assert [p.status for p in result.phases] == ["done"] * len(PHASES)
    corpus = result.manifest["corpus"]
    generated = corpus["generated"]["generated_docs"]
    assert corpus["op"] == ANALYTICS_INGEST_OP and corpus["generated"]["patients"] == 3 and generated >= 6
    assert corpus["shaped"] == {"updated": 1, "deleted": 1}
    assert corpus["inventory"]["compositions"] == generated - 1 and corpus["inventory"]["updated"] == 1 and corpus["inventory"]["deleted"] == 1
    # Every composition went through analytics_ingest: creates, then one new version and one deletion.
    ingests = [c for c in fake.calls if c["op"] == "analytics_ingest" and c["payload"].get("accepted_at")]  # the rejection scenario sends none
    assert len(ingests) == generated + 2
    assert sum(1 for c in ingests if c["payload"].get("deleted")) == 1
    versions = sorted(c["payload"]["document"]["composition_version"] for c in ingests)
    assert versions[-2:] == [2, 2]
    # The corpus keeps the envelope (without the body) next to the canonical composition.
    documents = db[CORPUS_COLLECTION].docs
    assert len(documents) == generated
    assert all("canonicalJSON" not in d["envelope"] and d["envelope"]["provider_id"] == "acceptance" and d["envelope"]["template_name"] == d["template_id"] for d in documents.values())
    assert sum(1 for d in documents.values() if d["acceptance"]["deleted"]) == 1
    outcomes = {o.id: o for o in result.outcomes}
    failures = {k: v.message for k, v in outcomes.items() if outcome_value(v.outcome) != "passed"}
    assert failures == {}, failures
    assert _report.gate(result)["ok"] is True
    # The OPT text reached the authoring operations and the rule placeholders resolved.
    mapping = next(c for c in fake.calls if c["op"] == "analytics_default_mapping")
    assert mapping["payload"]["opt_xml"].lstrip().startswith("<") and "text_files" not in mapping
    plan_call = next(c for c in fake.calls if c["op"] == "analytics_reprocessing_plan")
    assert plan_call["payload"]["rule_revision"] == rules[0]["revision"]
    # The run's public record holds no OPT text or opt bodies in request artifacts.
    assert all("opt_xml" not in json.dumps(a.get("request", {})) or a["request"].get("payload") == "<body omitted>" or isinstance(a["request"].get("payload"), dict) for a in store.artifacts.values())


def test_a_corpus_the_rules_do_not_cover_fails_the_generate_phase_honestly(suite, rules):
    small = _small_suite(suite)
    plan = _plan(small)
    run = Run(run_id="run-held", key=plan.key, plan_id=plan.plan_id, phases=[PhaseState(name=p) for p in PHASES])

    class Holding(FakeAnalytics):
        def _answer(self, op, payload):
            if op == "analytics_ingest":
                return {"ok": True, "composition_id": payload["document"]["_id"], "decision": "write", "status": "needs_rules", "facts": 0}
            return super()._answer(op, payload)

    executor = PackExecutor(runtime=None, app=None, suite=small, plan=plan, run=run, store=MemoryStore(), activation=None, manifest=None, fake=Holding(rules), db=Database())
    result = asyncio.run(executor.execute())
    assert result.status == "failed"
    assert result.error["code"] == "ACCEPTANCE_CORPUS_FAILED" and "needs_rules" in result.error["message"]
    assert result.phases[0].status == "failed" and all(p.status == "skipped" for p in result.phases[1:])
    assert all(outcome_value(o.outcome) == "not_run" for o in result.outcomes)
    assert _report.gate(result) == {"ok": False, "run_id": "run-held", "status": "failed", "required_failed": [], "required_unverified": sorted(s.id for s in small.scenarios if s.required), "summary": result.summary}
