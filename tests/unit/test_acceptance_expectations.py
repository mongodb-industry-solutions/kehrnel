"""Reference evaluators over canonical compositions and the judgement of answers."""
from __future__ import annotations

import json
from pathlib import Path

from kehrnel.engine.core.acceptance.corpus import CorpusInventory, evaluate_reference, resolve_corpus_placeholder, rm_path_values
from kehrnel.engine.core.acceptance.drivers.base import DriverAnswer
from kehrnel.engine.core.acceptance.expectations import compare_rows, fragment_mismatch, judge, normalise_rows
from kehrnel.engine.core.acceptance.models import Expectation, Outcome, Scenario

ROOT = Path(__file__).resolve().parents[2]
SAMPLES = ROOT / "src/kehrnel/engine/strategies/openehr/rps_dual/samples/reference/canonical"


def _composition(template_dir: str, index: int = 0) -> dict:
    files = sorted((SAMPLES / template_dir).glob("*.json"))
    return json.loads(files[index].read_text(encoding="utf-8"))


def _inventory() -> CorpusInventory:
    documents = []
    for i in range(3):
        documents.append({"ehr_id": "ehr-a", "template_id": "sample_laboratory_v0.4", "canonicalJSON": _composition("sample_laboratory_v0_4", i)})
    documents.append({"ehr_id": "ehr-b", "template_id": "sample_laboratory_v0.4", "canonicalJSON": _composition("sample_laboratory_v0_4", 3)})
    documents.append({"ehr_id": "ehr-b", "template_id": "sample_immunization_list_v0.5", "canonicalJSON": _composition("sample_immunization_list_v0_5", 0)})
    return CorpusInventory.from_documents(documents)


def test_rm_path_walker_handles_attributes_lists_and_predicates():
    composition = _composition("sample_laboratory_v0_4")
    assert rm_path_values(composition, "archetype_details/template_id/value") == ["sample_laboratory_v0.4"]
    assert len(rm_path_values(composition, "context/start_time/value")) == 1
    centre = rm_path_values(composition, "context/other_context[at0001]/items[openEHR-EHR-CLUSTER.admin_salut.v0]/items[at0005]/items[at0011]/value/defining_code/code_string")
    assert len(centre) == 1 and isinstance(centre[0], str)
    assert rm_path_values(composition, "context/other_context[at0001]/items[openEHR-EHR-CLUSTER.admin_salut.v0,'Administrative context']") != []
    assert rm_path_values(composition, "context/other_context[at0001]/items[openEHR-EHR-CLUSTER.admin_salut.v0,'Nope']") == []
    assert rm_path_values(composition, "nowhere/at_all") == []


def test_reference_evaluators_derive_expected_rows_from_the_corpus():
    inventory = _inventory()
    assert inventory.describe() == {"compositions": 5, "patients": 2, "templates": {"sample_laboratory_v0.4": 4, "sample_immunization_list_v0.5": 1}, "updated": 0, "deleted": 0}
    assert evaluate_reference(inventory, "count_compositions", {})["rows"] == [[5]]
    assert evaluate_reference(inventory, "count_compositions", {"template_id": "sample_laboratory_v0.4"})["rows"] == [[4]]
    assert evaluate_reference(inventory, "count_compositions", {"ehr_id": "ehr-b"})["rows"] == [[2]]
    assert evaluate_reference(inventory, "distinct_ehr_count", {})["rows"] == [[2]]
    assert evaluate_reference(inventory, "distinct_ehr_ids", {"template_id": "sample_immunization_list_v0.5"})["rows"] == [["ehr-b"]]
    ordered = evaluate_reference(inventory, "compositions_ordered", {"template_id": "sample_laboratory_v0.4", "limit": 2, "descending": True})
    assert ordered["ordered"] is True and len(ordered["rows"]) == 2
    assert ordered["rows"][0][1] >= ordered["rows"][1][1]
    settings = evaluate_reference(inventory, "distinct_values", {"path": "context/setting/defining_code/code_string"})
    assert settings["rows"] and all(len(row) == 1 for row in settings["rows"])
    assert resolve_corpus_placeholder(inventory, "corpus:ehr_id:0") == "ehr-a"
    assert resolve_corpus_placeholder(inventory, "corpus:ehr_id:9") is None


def test_shaped_corpus_hides_deleted_records_and_exposes_versions():
    documents = [
        {"_id": "c-1", "ehr_id": "ehr-a", "template_id": "sample_laboratory_v0.4", "canonicalJSON": _composition("sample_laboratory_v0_4", 0)},
        {"_id": "c-2", "ehr_id": "ehr-a", "template_id": "sample_laboratory_v0.4", "canonicalJSON": _composition("sample_laboratory_v0_4", 1),
         "acceptance": {"version": 2, "version_uid": "c-2::srv::2", "previous_uid": "c-2::srv::1", "deleted": False}},
        {"_id": "c-3", "ehr_id": "ehr-b", "template_id": "sample_laboratory_v0.4", "canonicalJSON": _composition("sample_laboratory_v0_4", 2),
         "acceptance": {"version": 1, "version_uid": "c-3::srv::1", "deleted": True}},
    ]
    inventory = CorpusInventory.from_documents(documents)
    assert len(inventory) == 2 and inventory.describe()["deleted"] == 1 and inventory.describe()["updated"] == 1
    assert evaluate_reference(inventory, "count_compositions", {})["rows"] == [[2]]
    assert evaluate_reference(inventory, "count_compositions", {"ehr_id": "ehr-b"})["rows"] == [[0]]
    assert [r.uid for r in inventory.select(include_deleted=True)] == ["c-1", "c-2", "c-3"]
    # c/uid/value is the version uid once the API assigned one; the base id is only a fallback.
    assert evaluate_reference(inventory, "composition_uids", {})["rows"] == [["c-1"], ["c-2::srv::2"]]
    assert evaluate_reference(inventory, "composition_uids", {"offset": 1, "limit": 5})["rows"] == [["c-2::srv::2"]]
    assert resolve_corpus_placeholder(inventory, "corpus:updated:ehr:0") == "ehr-a"
    assert resolve_corpus_placeholder(inventory, "corpus:updated:uid:0") == "c-2"
    assert resolve_corpus_placeholder(inventory, "corpus:updated:version:0") == "c-2::srv::2"
    assert resolve_corpus_placeholder(inventory, "corpus:updated:previous:0") == "c-2::srv::1"
    assert resolve_corpus_placeholder(inventory, "corpus:deleted:version:0") == "c-3::srv::1"
    assert resolve_corpus_placeholder(inventory, "corpus:deleted:uid:1") is None


def test_unsupported_formats_and_missing_routes_are_not_failures():
    fmt = Scenario(id="f", category="COMPOSITION", name="f", driver="openehr_rest", request={"method": "GET", "path": "/x"}, expected=Expectation(source="lifecycle", status=200, value={}), tags=["format"])
    assert judge(fmt, DriverAnswer(status=406, body={"detail": "no representation"}), None)[0] == Outcome.unsupported
    plain = fmt.model_copy(update={"tags": []})
    assert judge(plain, DriverAnswer(status=406, body={"detail": "no representation"}), None)[0] == Outcome.failed
    route = Scenario(id="r", category="Stored queries", name="r", driver="openehr_rest", request={"method": "GET", "path": "/definition/query/x"}, expected=Expectation(source="rule", ref="accepted", status=200))
    assert judge(route, DriverAnswer(status=404, body={"detail": "Not Found"}), None)[0] == Outcome.unsupported
    assert judge(route, DriverAnswer(status=404, body={"detail": "Stored query 'x' not found."}), None)[0] == Outcome.failed
    rejection = route.model_copy(update={"expected": Expectation(source="rejection", status=404)})
    assert judge(rejection, DriverAnswer(status=404, body={"detail": "Not Found"}), None)[0] == Outcome.passed


def test_compare_rows_is_order_insensitive_unless_asked():
    assert compare_rows([[1], [2]], [[2], [1]]) is None
    assert compare_rows([[1]], [[1.0]]) is None
    assert "Expected 2 rows, got 1" in compare_rows([[1], [2]], [[1]])
    assert "differ" in compare_rows([["a"]], [["b"]])
    assert compare_rows([["e1", "2024"], ["e2", "2023"]], [["e2", "2023"], ["e1", "2024"]], ordered=True, order_column=1, descending=True).startswith("Rows are right but not")
    assert compare_rows([["e1", "2024"], ["e2", "2023"]], [["e1", "2024"], ["e2", "2023"]], ordered=True, order_column=1, descending=True) is None


def test_compare_rows_treats_date_times_by_instant_not_spelling():
    assert compare_rows([["e1", "2025-01-02T03:04:05"]], [["e1", "2025-01-02T03:04:05+00:00"]]) is None
    assert compare_rows([["e1", "2025-01-02T03:04:05"]], [["e1", "2025-01-02T03:04:05Z"]]) is None
    assert compare_rows([["e1", "2025-01-02T03:04:05"]], [["e1", "2025-01-02T04:04:05+01:00"]]) is None
    assert "differ" in compare_rows([["e1", "2025-01-02T03:04:05"]], [["e1", "2025-01-02T03:04:06"]])


def test_compare_rows_accepts_any_valid_cut_among_ties_when_candidates_are_known():
    candidates = [["e1", "2024"], ["e2", "2024"], ["e3", "2024"], ["e4", "2023"]]
    expected = candidates[:2]  # the evaluator's cut for LIMIT 2
    assert compare_rows(expected, [["e3", "2024"], ["e1", "2024"]], ordered=True, order_column=1, candidates=candidates) is None
    # a row outside the corpus, or a wrong order value, is still a failure
    assert "differ" in compare_rows(expected, [["e9", "2024"], ["e1", "2024"]], ordered=True, order_column=1, candidates=candidates)
    assert "differ" in compare_rows(expected, [["e4", "2023"], ["e1", "2024"]], ordered=True, order_column=1, candidates=candidates)
    # without candidates the comparison stays exact
    assert "differ" in compare_rows(expected, [["e3", "2024"], ["e1", "2024"]], ordered=True, order_column=1)


def test_object_rows_are_compared_by_value_and_reported_as_partial():
    body = {"columns": [{"name": "ehrId"}, {"name": "n"}], "rows": [{"ehrId": "e1", "n": 2}, {"ehrId": "e2", "n": 1}]}
    rows, deviates = normalise_rows(body)
    assert deviates and rows == [["e1", 2], ["e2", 1]]
    assert normalise_rows({"rows": [["e1", 2]]}) == ([["e1", 2]], False)
    scenario = _scenario({"source": "fixture", "rows": [["e2", 1], ["e1", 2]]})
    outcome, message, _ = judge(scenario, DriverAnswer(status=200, body=body), None)
    assert outcome == Outcome.partial and "objects keyed by column name" in message
    wrong = {"columns": body["columns"], "rows": [{"ehrId": "e1", "n": 3}, {"ehrId": "e2", "n": 1}]}
    assert judge(scenario, DriverAnswer(status=200, body=wrong), None)[0] == Outcome.failed


def test_fragment_mismatch_reports_the_first_difference():
    assert fragment_mismatch({"a": {"b": 1}, "c": [1, 2]}, {"a": {"b": 1}}) is None
    assert fragment_mismatch([{"id": "x"}, {"id": "y"}], [{"id": "y"}]) is None
    assert fragment_mismatch({"a": {"b": 1}}, {"a": {"b": 2}}) == "$.a.b is 1, expected 2"
    assert fragment_mismatch({"a": {}}, {"a": {"b": 2}}) == "$.a.b is missing"


def _scenario(expected: dict, request: dict | None = None) -> Scenario:
    return Scenario(id="s", category="AQL", name="s", driver="openehr_rest", request=request or {"method": "POST", "path": "/query/aql"}, expected=Expectation(**expected))


def test_judge_maps_answers_to_outcomes():
    inventory = _inventory()
    aql = _scenario({"source": "evaluator", "ref": "count_compositions", "columns": ["compositions"]})
    ok = DriverAnswer(status=200, body={"columns": [{"name": "compositions"}], "rows": [[5]]}, elapsed_ms=3, bytes=40)
    assert judge(aql, ok, inventory)[0] == Outcome.passed
    wrong = DriverAnswer(status=200, body={"columns": [{"name": "compositions"}], "rows": [[4]]})
    outcome, message, artifact = judge(aql, wrong, inventory)
    assert outcome == Outcome.failed and "Rows differ" in message and artifact["expected"] == {"rows": [[5]]}
    renamed = DriverAnswer(status=200, body={"columns": [{"name": "n"}], "rows": [[5]]})
    assert judge(aql, renamed, inventory)[0] == Outcome.partial
    assert judge(aql, DriverAnswer(status=0, error="ConnectError: refused"), inventory)[0] == Outcome.blocked
    assert judge(aql, DriverAnswer(status=422, body={"error": {"code": "AQL_FEATURE_UNSUPPORTED", "message": "no"}}), inventory)[0] == Outcome.unsupported
    assert judge(aql, DriverAnswer(status=500, body={"error": {"code": "INTERNAL_ERROR", "message": "boom"}}), inventory)[0] == Outcome.failed

    rejection = _scenario({"source": "rejection", "status": 400})
    assert judge(rejection, DriverAnswer(status=400, body={"error": {"code": "INVALID_AQL"}}), inventory)[0] == Outcome.passed
    assert judge(rejection, DriverAnswer(status=200, body={"rows": []}), inventory)[0] == Outcome.failed
    coded = _scenario({"source": "rejection", "status": 409, "error_code": "EHR_EXISTS"})
    assert judge(coded, DriverAnswer(status=409, body={"error": {"code": "CONFLICT"}}), inventory)[0] == Outcome.partial

    lifecycle = _scenario({"source": "lifecycle", "status": 201, "value": {"ehr_id": {"value": "abc"}}}, {"method": "PUT", "path": "/ehr/abc"})
    assert judge(lifecycle, DriverAnswer(status=201, body={"ehr_id": {"value": "abc"}, "time_created": {}}), inventory)[0] == Outcome.passed
    outcome, message, _ = judge(lifecycle, DriverAnswer(status=201, body={"_id": {"value": "abc"}}), inventory)
    assert outcome == Outcome.partial and "ehr_id is missing" in message

    rule = _scenario({"source": "rule", "ref": "row_count", "row_count": 0})
    assert judge(rule, DriverAnswer(status=200, body={"rows": []}), inventory)[0] == Outcome.passed
    assert judge(rule, DriverAnswer(status=200, body={"rows": [[1]]}), inventory)[0] == Outcome.failed
