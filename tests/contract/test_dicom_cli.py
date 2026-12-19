"""`kehrnel dicom`: CLI paths and parameters reach the DICOMweb domain API intact."""
import json
import urllib.parse

import pytest
import typer
from fastapi.testclient import TestClient
from typer.testing import CliRunner

from kehrnel.api.app import create_app
from kehrnel.api.domains.dicom import routes
from kehrnel.api.strategies.dicom.tiered_store import routes as strategy_routes
from kehrnel.cli import dicom, unified

STUDY = "2.25.100"


@pytest.fixture
def seen(monkeypatch, tmp_path):
    calls = []

    async def dispatch(request, op, payload):
        calls.append((request.headers.get("x-active-env"), op, payload))
        if op == "dicomweb_search":
            return {"records": [{"studyUid": STUDY, "modalities": ["MR"]}], "more": False}
        return {"headers": [{"00080018": {"vr": "UI", "Value": ["2.25.300"]}}]}

    async def strategy_run(request, op, payload=None):
        calls.append((request.headers.get("x-active-env"), op, payload))
        return {"ok": True, "op": op}

    monkeypatch.setattr(routes, "_dispatch", dispatch)
    monkeypatch.setattr(strategy_routes, "run", strategy_run)
    client = TestClient(create_app(str(tmp_path / "registry.json")))

    def http_raw(method, url, api_key=None, *, body=None, content_type=None, accept="application/json", headers=None):
        parts = urllib.parse.urlsplit(url)
        response = client.request(method, parts.path + (f"?{parts.query}" if parts.query else ""), content=body,
                                  headers={"accept": accept, **({"content-type": content_type} if content_type else {}),
                                           **(headers or {})})
        return response.status_code, response.content, response.headers.get("content-type", "")

    monkeypatch.setattr(unified, "_http_raw", http_raw)
    monkeypatch.setattr(unified, "_resolve_runtime_url", lambda _=None: "http://runtime")
    return calls


def run(*args):
    result = CliRunner().invoke(unified.app, ["dicom", *args, "--env", "mr-lab"])
    return result.exit_code, json.loads(result.stdout)


def test_search_sends_filters_and_environment(seen):
    code, out = run("search", "studies", "-q", "StudyDate=20260301-20260331", "-q", "ModalitiesInStudy=MR")
    assert code == 0 and out["status"] == 200, out
    env, op, payload = seen[0]
    assert env == "mr-lab" and op == "dicomweb_search" and payload["level"] == "studies"
    assert out["response"][0]["0020000D"]["Value"] == [STUDY]


def test_metadata_and_capabilities(seen):
    code, out = run("metadata", STUDY)
    assert code == 0 and seen[-1][1] == "dicomweb_metadata" and seen[-1][2]["studyUid"] == STUDY
    code, out = run("capabilities")
    assert code == 0 and out["response"]["strategy"] == "dicom.tiered_store"


def test_rejected_filter_exits_non_zero(seen):
    code, out = run("search", "studies", "-q", "PatientName=DOE")
    assert code == 1 and out["status"] == 400


@pytest.mark.parametrize("args, path", [
    (("series", "2.25.1", None), "studies/2.25.1/series"),
    (("instances", "2.25.1", "2.25.2"), "studies/2.25.1/series/2.25.2/instances"),
    (("instances", None, None), "instances"),
])
def test_search_paths(args, path):
    assert dicom.search_path(*args) == path


def test_invalid_scopes():
    for args in (("studies", "2.25.1", None), ("series", None, "2.25.2"), ("patients", None, None)):
        with pytest.raises(typer.BadParameter):
            dicom.search_path(*args)
    with pytest.raises(typer.BadParameter):
        dicom.metadata_path("2.25.1", None, "2.25.3")
    assert dicom.metadata_path("2.25.1", "2.25.2", "2.25.3") == "studies/2.25.1/series/2.25.2/instances/2.25.3/metadata"


def test_strategy_wrappers_send_bodies_to_the_strategy_api(seen, tmp_path):
    batch = tmp_path / "batch.json"
    batch.write_text(json.dumps({"studies": [{"_id": STUDY}]}))
    code, out = run("ingest", str(batch))
    assert code == 0 and seen[-1] == ("mr-lab", "dicom_ingest", {"studies": [{"_id": STUDY}]})
    generated = tmp_path / "generated.json"
    generated.write_text(json.dumps({"ok": True, "generatorVersion": "2.0.0", "studies": [{"_id": STUDY}],
                                     "instances": [{"_id": str(n)} for n in range(5)]}))
    seen.clear()
    code, out = run("ingest", str(generated), "--batch-size", "2")
    assert code == 0 and out["response"]["batches"] == 4
    assert [list(payload) for _, _, payload in seen] == [["studies"], ["instances"], ["instances"], ["instances"]]
    code, out = run("rules", "preview", str(batch))
    assert code == 0 and seen[-1][1] == "dicom_rule_preview"
    code, out = run("summaries", "search-plan", str(batch))
    assert code == 0 and seen[-1][1] == "dicom_metadata_search_plan"
    code, out = run("rules", "catalog")
    assert code == 0 and seen[-1][1] == "dicom_rule_catalog"


def test_synthetic_options_and_output_file(seen, tmp_path):
    target = tmp_path / "out" / "batch.json"
    code, out = run("synthetic", "--modality", "CT", "--modality", "PT", "--instances", "3", "--out", str(target))
    assert code == 0 and out["output"] == str(target)
    assert seen[-1][1:] == ("dicom_generate_synthetic", {"modalities": ["CT", "PT"], "instances": 3})
    assert json.loads(target.read_text())["op"] == "dicom_generate_synthetic"


def test_strategy_wrapper_argument_errors(seen, tmp_path):
    body = tmp_path / "body.json"
    body.write_text("[]")
    for args in (("rules", "preview"), ("rules", "catalog", str(body)), ("summaries", "nope"), ("ingest", str(body))):
        result = CliRunner().invoke(unified.app, ["dicom", *args, "--env", "mr-lab"])
        assert result.exit_code == 2, args
