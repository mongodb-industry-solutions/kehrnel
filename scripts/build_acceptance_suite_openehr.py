#!/usr/bin/env python3
"""Build the built-in ``openehr.rest-aql`` acceptance suite from its sources.

Sources: the AQL grammar contract cases (tests/fixtures/kehrnel-aql-contract.json),
the anonymised stored queries (tests/fixtures/openehr-stored-queries.json) and
the RPS Dual reference sample pack (templates and one canonical composition).
Run after changing any of them; the suite file is checked in.
"""
from __future__ import annotations

import json
import re
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
SUITE_DIR = ROOT / "src/kehrnel/acceptance/suites/openehr.rest-aql/1.0.4"
FIXTURES = SUITE_DIR / "fixtures"
RPS_DUAL = "kehrnel.engine.strategies.openehr.rps_dual"
REFERENCE = ROOT / "src/kehrnel/engine/strategies/openehr/rps_dual/samples/reference"

LAB = "sample_laboratory_v0.4"
IMM = "sample_immunization_list_v0.5"
LAB_ARCHETYPE = "openEHR-EHR-COMPOSITION.report-result.v1"
IMM_ARCHETYPE = "openEHR-EHR-COMPOSITION.vaccination_list.v0"
REST = "openEHR REST API 1.0.4"
AQL = "AQL 1.1.0"


def rest(scenario_id, category, name, ref, request, expected, **extra):
    return {"id": scenario_id, "category": category, "name": name, "requirement_ref": ref, "driver": "openehr_rest", "request": request, "expected": expected, **extra}


def aql_request(text, **query):
    request = {"method": "POST", "path": "/query/aql", "body_text": text, "content_type": "text/plain"}
    if query:
        request["query"] = query
    return request


def build() -> dict:
    scenarios = []

    # --- Templates -----------------------------------------------------------
    scenarios += [
        rest("tpl-1", "Templates", "List ADL 1.4 templates includes the suite templates", f"{REST} · definition/template/adl1.4 GET",
             {"method": "GET", "path": "/definition/template/adl1.4"},
             {"source": "lifecycle", "status": 200, "value": [{"template_id": LAB}, {"template_id": IMM}]}),
        rest("tpl-2", "Templates", "Get a template by id returns its OPT", f"{REST} · definition/template/adl1.4/{{template_id}} GET",
             {"method": "GET", "path": f"/definition/template/adl1.4/{LAB}", "headers": {"accept": "application/xml"}},
             {"source": "rule", "ref": "accepted", "status": 200}),
        rest("tpl-3", "Templates", "Uploading an existing template is a conflict", f"{REST} · definition/template/adl1.4 POST (409)",
             {"method": "POST", "path": "/definition/template/adl1.4", "body_file": f"{RPS_DUAL}:samples/reference/templates/sample_laboratory_v0_4.opt", "content_type": "application/xml"},
             {"source": "rejection", "status": 409}),
    ]

    # --- EHR ------------------------------------------------------------------
    scenarios += [
        rest("ehr-1", "EHR & EHR_STATUS", "Create EHR with a client-supplied id", f"{REST} · ehr/{{ehr_id}} PUT",
             {"method": "PUT", "path": "/ehr/{ehr:main}", "headers": {"prefer": "return=representation"}},
             {"source": "lifecycle", "status": 201, "value": {"ehr_id": {"value": "{ehr:main}"}}}),
        rest("ehr-2", "EHR & EHR_STATUS", "Get EHR by id", f"{REST} · ehr/{{ehr_id}} GET",
             {"method": "GET", "path": "/ehr/{ehr:main}"},
             {"source": "lifecycle", "status": 200, "value": {"ehr_id": {"value": "{ehr:main}"}}}),
        rest("ehr-3", "EHR & EHR_STATUS", "Unknown EHR is not found", f"{REST} · ehr/{{ehr_id}} GET (404)",
             {"method": "GET", "path": "/ehr/{ehr:missing}"},
             {"source": "rejection", "status": 404}),
        rest("ehr-4", "EHR & EHR_STATUS", "Create EHR with a server-assigned id", f"{REST} · ehr POST",
             {"method": "POST", "path": "/ehr", "headers": {"prefer": "return=representation"}, "capture": {"ehr:auto": {"json": "ehr_id.value"}}},
             {"source": "lifecycle", "status": 201}),
        rest("ehr-5", "EHR & EHR_STATUS", "Creating an EHR that exists is a conflict", f"{REST} · ehr/{{ehr_id}} PUT (409)",
             {"method": "PUT", "path": "/ehr/{ehr:main}"},
             {"source": "rejection", "status": 409}),
        rest("ehr-6", "EHR & EHR_STATUS", "Get EHR_STATUS of an EHR", f"{REST} · ehr/{{ehr_id}}/ehr_status GET",
             {"method": "GET", "path": "/ehr/{ehr:main}/ehr_status"},
             {"source": "lifecycle", "status": 200}),
    ]

    # --- AQL over the corpus (before any lifecycle composition is written) ---
    scenarios += [
        rest("aql-1", "AQL", "COUNT of all compositions", f"{AQL} · aggregate functions",
             aql_request("SELECT count(c/uid/value) AS compositions FROM EHR e CONTAINS COMPOSITION c"),
             {"source": "evaluator", "ref": "count_compositions", "status": 200, "columns": ["compositions"]}),
        rest("aql-2", "AQL", "COUNT of laboratory compositions by template id", f"{AQL} · WHERE on archetype_details",
             aql_request(f"SELECT count(c/uid/value) AS compositions FROM EHR e CONTAINS COMPOSITION c WHERE c/archetype_details/template_id/value = '{LAB}'"),
             {"source": "evaluator", "ref": "count_compositions", "value": {"template_id": LAB}, "status": 200}),
        rest("aql-3", "AQL", "COUNT of immunization compositions by archetype predicate", f"{AQL} · archetype predicate in FROM",
             aql_request(f"SELECT count(c/uid/value) AS compositions FROM EHR e CONTAINS COMPOSITION c[{IMM_ARCHETYPE}]"),
             {"source": "evaluator", "ref": "count_compositions", "value": {"template_id": IMM}, "status": 200}),
        rest("aql-4", "AQL", "Laboratory compositions, newest first, LIMIT 10", f"{AQL} · ORDER BY DESC, LIMIT",
             aql_request(f"SELECT e/ehr_id/value AS ehrId, c/context/start_time/value AS startTime FROM EHR e CONTAINS COMPOSITION c[{LAB_ARCHETYPE}] WHERE c/archetype_details/template_id/value = '{LAB}' ORDER BY c/context/start_time/value DESC LIMIT 10"),
             {"source": "evaluator", "ref": "compositions_ordered", "value": {"template_id": LAB, "limit": 10, "descending": True}, "status": 200, "columns": ["ehrId", "startTime"]}),
        rest("aql-5", "AQL", "Immunization lists, oldest first, LIMIT 5", f"{AQL} · ORDER BY ASC, LIMIT",
             aql_request(f"SELECT e/ehr_id/value AS ehrId, c/context/start_time/value AS startTime FROM EHR e CONTAINS COMPOSITION c[{IMM_ARCHETYPE}] ORDER BY c/context/start_time/value ASC LIMIT 5"),
             {"source": "evaluator", "ref": "compositions_ordered", "value": {"template_id": IMM, "limit": 5, "descending": False}, "status": 200}),
        rest("aql-6", "AQL", "Compositions of one patient via EHR predicate", f"{AQL} · EHR[ehr_id/value=…]",
             aql_request("SELECT count(c/uid/value) AS compositions FROM EHR e[ehr_id/value='{corpus:ehr_id:0}'] CONTAINS COMPOSITION c"),
             {"source": "evaluator", "ref": "count_compositions", "value": {"ehr_id": "{corpus:ehr_id:0}"}, "status": 200}),
        rest("aql-7", "AQL", "Compositions of one patient via ehr_id query parameter", f"{REST} · query/aql ehr_id",
             aql_request("SELECT count(c/uid/value) AS compositions FROM EHR e CONTAINS COMPOSITION c", ehr_id="{corpus:ehr_id:1}"),
             {"source": "evaluator", "ref": "count_compositions", "value": {"ehr_id": "{corpus:ehr_id:1}"}, "status": 200}, required=False),
        rest("aql-8", "AQL", "DISTINCT patients with laboratory results", f"{AQL} · SELECT DISTINCT",
             aql_request(f"SELECT DISTINCT e/ehr_id/value AS ehrId FROM EHR e CONTAINS COMPOSITION c WHERE c/archetype_details/template_id/value = '{LAB}'"),
             {"source": "evaluator", "ref": "distinct_ehr_ids", "value": {"template_id": LAB}, "status": 200}),
        rest("aql-9", "AQL", "COUNT DISTINCT patients", f"{AQL} · COUNT(DISTINCT …)",
             aql_request("SELECT COUNT(DISTINCT e/ehr_id/value) AS patients FROM EHR e CONTAINS COMPOSITION c"),
             {"source": "evaluator", "ref": "distinct_ehr_count", "status": 200}),
        rest("aql-10", "AQL", "DISTINCT coded setting across compositions", f"{AQL} · DISTINCT on a coded path",
             aql_request("SELECT DISTINCT c/context/setting/defining_code/code_string AS setting FROM EHR e CONTAINS COMPOSITION c"),
             {"source": "evaluator", "ref": "distinct_values", "value": {"path": "context/setting/defining_code/code_string"}, "status": 200}),
        rest("aql-11", "AQL", "Unknown archetype predicate yields no rows", f"{AQL} · archetype predicate",
             aql_request("SELECT c/uid/value AS uid FROM EHR e CONTAINS COMPOSITION c[openEHR-EHR-COMPOSITION.does_not_exist.v9]"),
             {"source": "rule", "ref": "row_count", "row_count": 0, "status": 200}),
        rest("aql-12", "AQL", "NOT CONTAINS is accepted", f"{AQL} · NOT CONTAINS",
             aql_request("SELECT count(c/uid/value) AS compositions FROM EHR e CONTAINS COMPOSITION c NOT CONTAINS OBSERVATION o[openEHR-EHR-OBSERVATION.laboratory_test_result.v1]"),
             {"source": "rule", "ref": "accepted", "status": 200}, required=False),
        rest("aql-13", "AQL", "Invalid AQL is rejected", f"{REST} · query/aql (400)",
             aql_request("SELEC c/uid/value FROM EHR e CONTAINS COMPOSITION c"),
             {"source": "rejection", "status": 400}),
    ]

    # --- AQL grammar acceptance (parameter-free contract cases) ---------------
    # The contract cases were written against other templates. Grammar is what
    # these scenarios test, so their archetypes and names are rebound to ones
    # present in the corpus; a server may legitimately reject an archetype its
    # dictionary has never seen.
    corpus_archetypes = {
        "COMPOSITION": LAB_ARCHETYPE,
        "SECTION": "openEHR-EHR-SECTION.diagnostic_reports.v0",
        "OBSERVATION": "openEHR-EHR-OBSERVATION.laboratory_test_result.v1",
        "EVALUATION": "openEHR-EHR-EVALUATION.problem_diagnosis.v1",
        "CLUSTER": "openEHR-EHR-CLUSTER.xds_metadata.v0",
        "ACTION": "openEHR-EHR-ACTION.medication.v1",
    }
    known = set(corpus_archetypes.values()) | {IMM_ARCHETYPE}

    def rebind(aql: str) -> str:
        def swap(match: re.Match) -> str:
            archetype = match.group(0)
            if archetype in known:
                return archetype
            return corpus_archetypes.get(match.group(1), archetype)
        aql = re.sub(r"openEHR-EHR-([A-Z_]+)\.[A-Za-z0-9_\-]+\.v\d+", swap, aql)
        return aql.replace("'Husten'", "'Laboratory test results'")

    contract = json.loads((ROOT / "tests/fixtures/kehrnel-aql-contract.json").read_text())
    for case in contract["cases"]:
        if re.search(r"(?<!')\$[A-Za-z_]+(?!')", case["aql"].replace("'$literal'", "")):
            continue
        scenarios.append(rest(
            f"aql-g-{case['id'].replace('_', '-')}", "AQL grammar", f"Grammar: {case['id'].replace('_', ' ')}", f"{AQL} · grammar",
            aql_request(rebind(case["aql"])), {"source": "rule", "ref": "accepted", "status": 200}, required=False, tags=["grammar"],
        ))

    # --- Stored queries (anonymised customer shapes, parameters bound to the corpus)
    stored = json.loads((ROOT / "tests/fixtures/openehr-stored-queries.json").read_text())
    for entry in stored:
        text = entry["q"]
        text = re.sub(r"\$ehrId\b|\$ehr_id\b", "'{corpus:ehr_id:0}'", text)
        text = re.sub(r"\$template_id\b", f"'{LAB}'", text)
        slug = entry["name"].split("::")[-1].replace("_", "-")
        scenarios.append(rest(
            f"sq-{slug}", "Stored queries", f"Stored query {entry['name'].split('::')[-1]} executes", f"{AQL} · customer query shape",
            aql_request(text), {"source": "rule", "ref": "accepted", "status": 200}, required=False, tags=["stored-query"],
        ))

    # --- COMPOSITION lifecycle (after AQL so the corpus counts stay exact) ----
    scenarios += [
        rest("comp-1", "COMPOSITION", "Create a canonical composition", f"{REST} · ehr/{{ehr_id}}/composition POST",
             {"method": "POST", "path": "/ehr/{ehr:main}/composition", "body_fixture": "fixtures/laboratory-composition.json", "headers": {"prefer": "return=representation"}, "capture": {"composition:lab": {"header": "etag"}}},
             {"source": "lifecycle", "status": 201, "value": {"archetype_details": {"template_id": {"value": LAB}}}}),
        rest("comp-2", "COMPOSITION", "Get a composition by version uid", f"{REST} · ehr/{{ehr_id}}/composition/{{version_uid}} GET",
             {"method": "GET", "path": "/ehr/{ehr:main}/composition/{composition:lab}"},
             {"source": "lifecycle", "status": 200, "value": {"uid": {"value": "{composition:lab}"}, "archetype_details": {"template_id": {"value": LAB}}}}),
        rest("comp-3", "COMPOSITION", "Update a composition creates the next version", f"{REST} · ehr/{{ehr_id}}/composition/{{preceding_version_uid}} PUT",
             {"method": "PUT", "path": "/ehr/{ehr:main}/composition/{composition:lab}", "body_fixture": "fixtures/laboratory-composition.json", "headers": {"if-match": "\"{composition:lab}\"", "prefer": "return=representation"}, "capture": {"composition:lab2": {"header": "etag"}}},
             {"source": "lifecycle", "status": 200, "value": {"archetype_details": {"template_id": {"value": LAB}}}}),
        rest("comp-4", "COMPOSITION", "Get a composition by base uid returns the latest version", f"{REST} · ehr/{{ehr_id}}/composition/{{uid}} GET",
             {"method": "GET", "path": "/ehr/{ehr:main}/composition/{composition:lab:base}"},
             {"source": "lifecycle", "status": 200, "value": {"uid": {"value": "{composition:lab2}"}}}),
        rest("comp-5", "COMPOSITION", "Update with a stale If-Match is refused", f"{REST} · composition PUT (412)",
             # The URL carries the versioned-object uid; If-Match names a version that is no longer the latest.
             {"method": "PUT", "path": "/ehr/{ehr:main}/composition/{composition:lab:base}", "body_fixture": "fixtures/laboratory-composition.json", "headers": {"if-match": "\"{composition:lab}\""}},
             {"source": "rejection", "status": 412}),
        rest("comp-6", "COMPOSITION", "Delete a composition", f"{REST} · composition DELETE",
             {"method": "DELETE", "path": "/ehr/{ehr:main}/composition/{composition:lab2}"},
             {"source": "lifecycle", "status": 204}),
        rest("comp-7", "COMPOSITION", "A deleted composition answers 204", f"{REST} · composition GET after DELETE",
             {"method": "GET", "path": "/ehr/{ehr:main}/composition/{composition:lab2}"},
             {"source": "lifecycle", "status": 204}),
        rest("comp-8", "COMPOSITION", "Composition on an unknown EHR is not found", f"{REST} · composition POST (404)",
             {"method": "POST", "path": "/ehr/{ehr:nobody}/composition", "body_fixture": "fixtures/laboratory-composition.json"},
             {"source": "rejection", "status": 404}),
        rest("comp-9", "COMPOSITION", "A malformed composition is rejected", f"{REST} · composition POST (400)",
             {"method": "POST", "path": "/ehr/{ehr:main}/composition", "json": {"not": "a composition"}},
             {"source": "rejection", "status": 400}),
    ]

    return {
        "id": "openehr.rest-aql",
        "version": "1.0.4",
        "name": "openEHR REST API · AQL",
        "kind": "conformance",
        "contract_ids": ["openehr.rest", "openehr.aql"],
        "contract_name": "openEHR REST API · AQL",
        "standard": "openEHR REST API 1.0.4 / AQL 1.1.0",
        "description": "Native openEHR conformance on a synthetic corpus: templates, EHR, AQL over the corpus, then the COMPOSITION lifecycle. Expected AQL answers come from a reference evaluator over the generated canonical compositions.",
        "corpus": {
            "op": "synthetic_generate_batch",
            "seed": 20261224,
            "description": "Two reference templates of the RPS Dual sample pack, generated by the strategy's own generator from their OPTs.",
            "payload": {
                "patient_count": 48,
                "generation_mode": "from_models",
                "templates": [
                    {"template_id": LAB, "min_per_patient": 2, "max_per_patient": 6, "opt": f"{RPS_DUAL}:samples/reference/templates/sample_laboratory_v0_4.opt"},
                    {"template_id": IMM, "min_per_patient": 1, "max_per_patient": 3, "opt": f"{RPS_DUAL}:samples/reference/templates/sample_immunization_list_v0_5.opt"},
                ],
            },
        },
        "scenarios": scenarios,
    }


def write_fixture() -> None:
    source = sorted((REFERENCE / "canonical/sample_laboratory_v0_4").glob("*.json"))[0]
    composition = json.loads(source.read_text())
    composition.pop("uid", None)           # the server assigns version uids
    composition.pop("feeder_audit", None)  # source provenance of the sample is not part of the scenario
    FIXTURES.mkdir(parents=True, exist_ok=True)
    (FIXTURES / "laboratory-composition.json").write_text(json.dumps(composition, indent=2, ensure_ascii=False) + "\n")


if __name__ == "__main__":
    write_fixture()
    suite = build()
    SUITE_DIR.mkdir(parents=True, exist_ok=True)
    (SUITE_DIR / "suite.json").write_text(json.dumps(suite, indent=2, ensure_ascii=False) + "\n")
    print(f"{len(suite['scenarios'])} scenarios → {SUITE_DIR / 'suite.json'}")
