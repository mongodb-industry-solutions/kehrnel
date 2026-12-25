#!/usr/bin/env python3
"""Build the built-in ``openehr.rest-aql`` acceptance suite from its sources.

Sources: the AQL grammar contract cases (tests/fixtures/kehrnel-aql-contract.json),
the anonymised stored queries (tests/fixtures/openehr-stored-queries.json), the
RPS Dual reference sample pack (two templates and one canonical composition) and
two public sample templates (samples/templates) that give the corpus a third and
fourth template. Run after changing any of them; the suite folder is checked in.

The suite drives the standard's own base path (``/openehr/v1``) and sends AQL
the way the standard does: a JSON body with ``q`` and ``query_parameters``.
"""
from __future__ import annotations

import json
import re
import shutil
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
SUITE_VERSION = "1.0.4-2"   # openEHR REST API 1.0.4, second revision of the suite
SUITE_DIR = ROOT / "src/kehrnel/acceptance/suites/openehr.rest-aql" / SUITE_VERSION
FIXTURES = SUITE_DIR / "fixtures"
RPS_DUAL = "kehrnel.engine.strategies.openehr.rps_dual"
REFERENCE = ROOT / "src/kehrnel/engine/strategies/openehr/rps_dual/samples/reference"
PUBLIC_TEMPLATES = ROOT / "samples/templates"

LAB = "sample_laboratory_v0.4"
IMM = "sample_immunization_list_v0.5"
BIO = "T-IGR-BIOLOGY"
WHO = "whoqol_v0"
LAB_ARCHETYPE = "openEHR-EHR-COMPOSITION.report-result.v1"
IMM_ARCHETYPE = "openEHR-EHR-COMPOSITION.vaccination_list.v0"
BIO_ARCHETYPE = "openEHR-EHR-COMPOSITION.report.v1"
WHO_ARCHETYPE = "openEHR-EHR-COMPOSITION.self_reported_data.v1"
REST = "openEHR REST API 1.0.4"
AQL = "AQL 1.1.0"
NO_SUCH_EHR = "00000000-0000-0000-0000-000000000000"
NO_SUCH_VERSION = "00000000-0000-0000-0000-000000000001::kehrnel-acceptance::1"
STORED_QUERY = "org.kehrnel.acceptance::compositions-of-ehr"
SUBJECT = {"id": "acceptance-subject-1", "namespace": "acceptance"}

AUDIT = {
    "_type": "AUDIT_DETAILS",
    "committer": {"_type": "PARTY_IDENTIFIED", "name": "acceptance suite"},
    "change_type": {"_type": "DV_CODED_TEXT", "value": "creation", "defining_code": {"terminology_id": {"value": "openehr"}, "code_string": "249"}},
}
EHR_STATUS_WITH_SUBJECT = {
    "_type": "EHR_STATUS",
    "archetype_node_id": "openEHR-EHR-EHR_STATUS.generic.v1",
    "name": {"value": "EHR Status"},
    "subject": {
        "_type": "PARTY_SELF",
        "external_ref": {"_type": "PARTY_REF", "namespace": SUBJECT["namespace"], "type": "PERSON", "id": {"_type": "GENERIC_ID", "value": SUBJECT["id"], "scheme": "acceptance"}},
    },
    "is_queryable": True,
    "is_modifiable": True,
}
EHR_STATUS_UPDATE = {
    "_type": "EHR_STATUS",
    "uid": {"_type": "OBJECT_VERSION_ID", "value": "{ehr_status:main}"},
    "archetype_node_id": "openEHR-EHR-EHR_STATUS.generic.v1",
    "name": {"value": "EHR Status (acceptance)"},
    "subject": {"_type": "PARTY_SELF"},
    "is_queryable": True,
    "is_modifiable": True,
}
FOLDER = {
    "_type": "FOLDER",
    "name": {"_type": "DV_TEXT", "value": "root"},
    "archetype_node_id": "openEHR-EHR-FOLDER.generic.v1",
    "folders": [{"_type": "FOLDER", "name": {"_type": "DV_TEXT", "value": "labs"}, "archetype_node_id": "openEHR-EHR-FOLDER.generic.v1"}],
}
FOLDER_V2 = {
    "_type": "FOLDER",
    "name": {"_type": "DV_TEXT", "value": "root"},
    "archetype_node_id": "openEHR-EHR-FOLDER.generic.v1",
    "folders": [
        {"_type": "FOLDER", "name": {"_type": "DV_TEXT", "value": "labs"}, "archetype_node_id": "openEHR-EHR-FOLDER.generic.v1"},
        {"_type": "FOLDER", "name": {"_type": "DV_TEXT", "value": "immunisations"}, "archetype_node_id": "openEHR-EHR-FOLDER.generic.v1"},
    ],
}


def rest(scenario_id, category, name, ref, request, expected, **extra):
    return {"id": scenario_id, "category": category, "name": name, "requirement_ref": ref, "driver": "openehr_rest", "request": request, "expected": expected, **extra}


def aql_request(text, *, params=None, fetch=None, offset=None, **query):
    body = {"q": text}
    if params:
        body["query_parameters"] = params
    if fetch is not None:
        body["fetch"] = fetch
    if offset is not None:
        body["offset"] = offset
    request = {"method": "POST", "path": "/query/aql", "json": body}
    if query:
        request["query"] = query
    return request


def build() -> dict:
    scenarios = []

    # --- Templates -----------------------------------------------------------
    scenarios += [
        rest("tpl-1", "Templates", "List ADL 1.4 templates includes the suite templates", f"{REST} · definition/template/adl1.4 GET",
             {"method": "GET", "path": "/definition/template/adl1.4"},
             {"source": "lifecycle", "status": 200, "value": [{"template_id": LAB}, {"template_id": IMM}, {"template_id": BIO}, {"template_id": WHO}]}),
        rest("tpl-2", "Templates", "Get a template by id returns its OPT", f"{REST} · definition/template/adl1.4/{{template_id}} GET",
             {"method": "GET", "path": f"/definition/template/adl1.4/{LAB}", "headers": {"accept": "application/xml"}},
             {"source": "rule", "ref": "accepted", "status": 200}),
        rest("tpl-3", "Templates", "Uploading an existing template is a conflict", f"{REST} · definition/template/adl1.4 POST (409)",
             {"method": "POST", "path": "/definition/template/adl1.4", "body_file": f"{RPS_DUAL}:samples/reference/templates/sample_laboratory_v0_4.opt", "content_type": "application/xml"},
             {"source": "rejection", "status": 409}),
        rest("tpl-4", "Templates", "Unknown template is not found", f"{REST} · definition/template/adl1.4/{{template_id}} GET (404)",
             {"method": "GET", "path": "/definition/template/adl1.4/no_such_template_v0"},
             {"source": "rejection", "status": 404}),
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
        rest("ehr-6", "EHR & EHR_STATUS", "Create EHR with an EHR_STATUS naming its subject", f"{REST} · ehr/{{ehr_id}} PUT with EHR_STATUS",
             {"method": "PUT", "path": "/ehr/{ehr:subject}", "json": EHR_STATUS_WITH_SUBJECT, "headers": {"prefer": "return=representation"}},
             {"source": "lifecycle", "status": 201, "value": {"ehr_id": {"value": "{ehr:subject}"}}}),
        rest("ehr-7", "EHR & EHR_STATUS", "Find EHR by subject id and namespace", f"{REST} · ehr?subject_id&subject_namespace GET",
             {"method": "GET", "path": "/ehr", "query": {"subject_id": SUBJECT["id"], "subject_namespace": SUBJECT["namespace"]}},
             {"source": "lifecycle", "status": 200, "value": {"ehr_id": {"value": "{ehr:subject}"}}}),
        rest("ehr-8", "EHR & EHR_STATUS", "Unknown subject is not found", f"{REST} · ehr?subject_id GET (404)",
             {"method": "GET", "path": "/ehr", "query": {"subject_id": "nobody", "subject_namespace": SUBJECT["namespace"]}},
             {"source": "rejection", "status": 404}),
        rest("es-1", "EHR & EHR_STATUS", "Get EHR_STATUS of an EHR", f"{REST} · ehr/{{ehr_id}}/ehr_status GET",
             {"method": "GET", "path": "/ehr/{ehr:main}/ehr_status", "capture": {"ehr_status:main": {"json": "uid.value"}}},
             {"source": "lifecycle", "status": 200, "value": {"archetype_node_id": "openEHR-EHR-EHR_STATUS.generic.v1"}}),
        rest("es-2", "EHR & EHR_STATUS", "Update EHR_STATUS creates the next version", f"{REST} · ehr/{{ehr_id}}/ehr_status PUT",
             {"method": "PUT", "path": "/ehr/{ehr:main}/ehr_status", "json": EHR_STATUS_UPDATE, "headers": {"if-match": "\"{ehr_status:main}\"", "prefer": "return=representation"}, "capture": {"ehr_status:v2": {"header": "etag"}}},
             {"source": "lifecycle", "status": 200, "value": {"name": {"value": "EHR Status (acceptance)"}}}),
        rest("es-3", "EHR & EHR_STATUS", "Get EHR_STATUS by version uid", f"{REST} · ehr/{{ehr_id}}/ehr_status/{{version_uid}} GET",
             {"method": "GET", "path": "/ehr/{ehr:main}/ehr_status/{ehr_status:main}"},
             {"source": "lifecycle", "status": 200, "value": {"uid": {"value": "{ehr_status:main}"}}}),
        rest("es-4", "EHR & EHR_STATUS", "Get VERSIONED_EHR_STATUS", f"{REST} · ehr/{{ehr_id}}/versioned_ehr_status GET",
             {"method": "GET", "path": "/ehr/{ehr:main}/versioned_ehr_status"},
             {"source": "lifecycle", "status": 200, "value": {"_type": "VERSIONED_EHR_STATUS"}}),
        rest("es-5", "EHR & EHR_STATUS", "EHR_STATUS revision history lists both versions", f"{REST} · versioned_ehr_status/revision_history GET",
             {"method": "GET", "path": "/ehr/{ehr:main}/versioned_ehr_status/revision_history"},
             {"source": "rule", "ref": "row_count", "row_count": 2, "status": 200}),
        rest("es-6", "EHR & EHR_STATUS", "Updating EHR_STATUS with a stale If-Match is refused", f"{REST} · ehr_status PUT (412)",
             {"method": "PUT", "path": "/ehr/{ehr:main}/ehr_status", "json": EHR_STATUS_UPDATE, "headers": {"if-match": "\"{ehr_status:main}\""}},
             {"source": "rejection", "status": 412}),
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
        rest("aql-14", "AQL", "Query parameters bind an EHR id", f"{REST} · query/aql query_parameters",
             aql_request("SELECT count(c/uid/value) AS compositions FROM EHR e[ehr_id/value = $ehr] CONTAINS COMPOSITION c", params={"ehr": "{corpus:ehr_id:2}"}),
             {"source": "evaluator", "ref": "count_compositions", "value": {"ehr_id": "{corpus:ehr_id:2}"}, "status": 200}),
        rest("aql-15", "AQL", "AQL over GET with the q parameter", f"{REST} · query/aql GET",
             {"method": "GET", "path": "/query/aql", "query": {"q": "SELECT count(c/uid/value) AS compositions FROM EHR e CONTAINS COMPOSITION c"}},
             {"source": "evaluator", "ref": "count_compositions", "status": 200}),
        rest("aql-16", "AQL", "offset and fetch page a uid-ordered query", f"{REST} · query/aql offset, fetch",
             aql_request("SELECT c/uid/value AS uid FROM EHR e CONTAINS COMPOSITION c ORDER BY c/uid/value ASC", offset=3, fetch=5),
             {"source": "evaluator", "ref": "composition_uids", "value": {"offset": 3, "limit": 5}, "status": 200}),
        rest("aql-17", "AQL", "Compositions of a patient exclude the deleted one", f"{AQL} · deleted versions are not matched",
             aql_request("SELECT c/uid/value AS uid FROM EHR e[ehr_id/value='{corpus:deleted:ehr:0}'] CONTAINS COMPOSITION c"),
             {"source": "evaluator", "ref": "composition_uids", "value": {"ehr_id": "{corpus:deleted:ehr:0}"}, "status": 200}),
        rest("aql-18", "AQL", "Compositions of a patient reflect the updated version", f"{AQL} · latest version is matched",
             aql_request("SELECT e/ehr_id/value AS ehrId, c/context/start_time/value AS startTime FROM EHR e[ehr_id/value='{corpus:updated:ehr:0}'] CONTAINS COMPOSITION c ORDER BY c/context/start_time/value DESC"),
             {"source": "evaluator", "ref": "compositions_ordered", "value": {"ehr_id": "{corpus:updated:ehr:0}", "descending": True}, "status": 200}),
    ]

    # --- Versions and deletions the shaping step produced --------------------
    scenarios += [
        rest("vd-1", "Versions & deletions", "Revision history of an updated composition has two versions", f"{REST} · versioned_composition/{{uid}}/revision_history GET",
             {"method": "GET", "path": "/ehr/{corpus:updated:ehr:0}/versioned_composition/{corpus:updated:uid:0}/revision_history"},
             {"source": "rule", "ref": "row_count", "row_count": 2, "status": 200}),
        rest("vd-2", "Versions & deletions", "Latest VERSION of an updated composition", f"{REST} · versioned_composition/{{uid}}/version GET",
             {"method": "GET", "path": "/ehr/{corpus:updated:ehr:0}/versioned_composition/{corpus:updated:uid:0}/version"},
             {"source": "lifecycle", "status": 200, "value": {"uid": {"value": "{corpus:updated:version:0}"}}}),
        rest("vd-3", "Versions & deletions", "A previous VERSION stays retrievable by its uid", f"{REST} · versioned_composition/{{uid}}/version/{{version_uid}} GET",
             {"method": "GET", "path": "/ehr/{corpus:updated:ehr:0}/versioned_composition/{corpus:updated:uid:0}/version/{corpus:updated:previous:0}"},
             {"source": "lifecycle", "status": 200, "value": {"uid": {"value": "{corpus:updated:previous:0}"}}}),
        rest("vd-4", "Versions & deletions", "Get by versioned object uid returns the latest version", f"{REST} · ehr/{{ehr_id}}/composition/{{uid}} GET",
             {"method": "GET", "path": "/ehr/{corpus:updated:ehr:0}/composition/{corpus:updated:uid:0}"},
             {"source": "lifecycle", "status": 200, "value": {"uid": {"value": "{corpus:updated:version:0}"}}}),
        rest("vd-5", "Versions & deletions", "A deleted corpus composition answers 204", f"{REST} · composition GET after DELETE",
             {"method": "GET", "path": "/ehr/{corpus:deleted:ehr:0}/composition/{corpus:deleted:version:0}"},
             {"source": "lifecycle", "status": 204}),
        rest("vd-6", "Versions & deletions", "Revision history of a deleted composition records the deletion", f"{REST} · revision_history after DELETE",
             {"method": "GET", "path": "/ehr/{corpus:deleted:ehr:0}/versioned_composition/{corpus:deleted:uid:0}/revision_history"},
             {"source": "rule", "ref": "row_count", "row_count": 2, "status": 200}, required=False),
    ]

    # --- AQL grammar acceptance (parameter-free contract cases) ---------------
    # The contract cases were written against other templates. Grammar is what
    # these scenarios test, so archetypes the corpus does not contain are rebound
    # to ones it does; a server may legitimately reject an archetype its
    # dictionary has never seen.
    corpus_archetypes = {
        "COMPOSITION": BIO_ARCHETYPE,
        "SECTION": "openEHR-EHR-SECTION.diagnostic_reports.v0",
        "OBSERVATION": "openEHR-EHR-OBSERVATION.laboratory_test_result.v1",
        "EVALUATION": "openEHR-EHR-EVALUATION.problem_diagnosis.v1",
        "CLUSTER": "openEHR-EHR-CLUSTER.xds_metadata.v0",
        "ACTION": "openEHR-EHR-ACTION.medication.v1",
    }
    known = set(corpus_archetypes.values()) | {LAB_ARCHETYPE, IMM_ARCHETYPE, WHO_ARCHETYPE}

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

    # --- Stored queries: the standard's definition and execution resources ----
    scenarios += [
        rest("sqd-1", "Stored queries", "Store a named query definition", f"{REST} · definition/query/{{name}}/{{version}} PUT",
             {"method": "PUT", "path": f"/definition/query/{STORED_QUERY}/1.0.0", "body_text": "SELECT count(c/uid/value) AS compositions FROM EHR e[ehr_id/value = $ehr] CONTAINS COMPOSITION c", "content_type": "text/plain"},
             {"source": "rule", "ref": "accepted", "status": 200}, required=False),
        rest("sqd-2", "Stored queries", "Read a stored query definition", f"{REST} · definition/query/{{name}} GET",
             {"method": "GET", "path": f"/definition/query/{STORED_QUERY}"},
             {"source": "rule", "ref": "accepted", "status": 200}, required=False),
        rest("sqd-3", "Stored queries", "Execute a stored query with a parameter", f"{REST} · query/{{name}} GET",
             {"method": "GET", "path": f"/query/{STORED_QUERY}", "query": {"ehr": "{corpus:ehr_id:0}"}},
             {"source": "evaluator", "ref": "count_compositions", "value": {"ehr_id": "{corpus:ehr_id:0}"}, "status": 200}, required=False),
    ]
    # … and anonymised customer query shapes, parameters bound to the corpus.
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
        rest("comp-3", "COMPOSITION", "Update a composition creates the next version", f"{REST} · ehr/{{ehr_id}}/composition/{{versioned_object_uid}} PUT",
             {"method": "PUT", "path": "/ehr/{ehr:main}/composition/{composition:lab:base}", "body_fixture": "fixtures/laboratory-composition.json", "headers": {"if-match": "\"{composition:lab}\"", "prefer": "return=representation"}, "capture": {"composition:lab2": {"header": "etag"}}},
             {"source": "lifecycle", "status": 200, "value": {"archetype_details": {"template_id": {"value": LAB}}}}),
        rest("comp-4", "COMPOSITION", "Get a composition by base uid returns the latest version", f"{REST} · ehr/{{ehr_id}}/composition/{{uid}} GET",
             {"method": "GET", "path": "/ehr/{ehr:main}/composition/{composition:lab:base}"},
             {"source": "lifecycle", "status": 200, "value": {"uid": {"value": "{composition:lab2}"}}}),
        rest("comp-5", "COMPOSITION", "Get VERSIONED_COMPOSITION", f"{REST} · ehr/{{ehr_id}}/versioned_composition/{{uid}} GET",
             {"method": "GET", "path": "/ehr/{ehr:main}/versioned_composition/{composition:lab:base}"},
             {"source": "lifecycle", "status": 200, "value": {"_type": "VERSIONED_COMPOSITION", "uid": {"value": "{composition:lab:base}"}}}),
        rest("comp-6", "COMPOSITION", "Revision history lists both versions", f"{REST} · versioned_composition/{{uid}}/revision_history GET",
             {"method": "GET", "path": "/ehr/{ehr:main}/versioned_composition/{composition:lab:base}/revision_history"},
             {"source": "rule", "ref": "row_count", "row_count": 2, "status": 200}),
        rest("comp-7", "COMPOSITION", "Get a VERSION by version uid", f"{REST} · versioned_composition/{{uid}}/version/{{version_uid}} GET",
             {"method": "GET", "path": "/ehr/{ehr:main}/versioned_composition/{composition:lab:base}/version/{composition:lab}"},
             {"source": "lifecycle", "status": 200, "value": {"uid": {"value": "{composition:lab}"}}}),
        rest("comp-8", "COMPOSITION", "Latest VERSION is the update", f"{REST} · versioned_composition/{{uid}}/version GET",
             {"method": "GET", "path": "/ehr/{ehr:main}/versioned_composition/{composition:lab:base}/version"},
             {"source": "lifecycle", "status": 200, "value": {"uid": {"value": "{composition:lab2}"}}}),
        rest("comp-9", "COMPOSITION", "Update with a stale If-Match is refused", f"{REST} · composition PUT (412)",
             {"method": "PUT", "path": "/ehr/{ehr:main}/composition/{composition:lab:base}", "body_fixture": "fixtures/laboratory-composition.json", "headers": {"if-match": "\"{composition:lab}\""}},
             {"source": "rejection", "status": 412}),
        rest("comp-10", "COMPOSITION", "Composition in FLAT format", f"{REST} · composition GET, application/openehr.wt.flat.schema+json",
             {"method": "GET", "path": "/ehr/{ehr:main}/composition/{composition:lab2}", "headers": {"accept": "application/openehr.wt.flat.schema+json"}},
             {"source": "lifecycle", "status": 200, "value": {}}, required=False, tags=["format"]),
        rest("comp-11", "COMPOSITION", "Composition in STRUCTURED format", f"{REST} · composition GET, application/openehr.wt.structured.schema+json",
             {"method": "GET", "path": "/ehr/{ehr:main}/composition/{composition:lab2}", "headers": {"accept": "application/openehr.wt.structured.schema+json"}},
             {"source": "lifecycle", "status": 200, "value": {}}, required=False, tags=["format"]),
        rest("comp-12", "COMPOSITION", "Delete a composition", f"{REST} · composition DELETE",
             {"method": "DELETE", "path": "/ehr/{ehr:main}/composition/{composition:lab2}"},
             {"source": "lifecycle", "status": 204}),
        rest("comp-13", "COMPOSITION", "A deleted composition answers 204", f"{REST} · composition GET after DELETE",
             {"method": "GET", "path": "/ehr/{ehr:main}/composition/{composition:lab2}"},
             {"source": "lifecycle", "status": 204}),
        rest("comp-14", "COMPOSITION", "Composition on an unknown EHR is not found", f"{REST} · composition POST (404)",
             {"method": "POST", "path": f"/ehr/{NO_SUCH_EHR}/composition", "body_fixture": "fixtures/laboratory-composition.json"},
             {"source": "rejection", "status": 404}),
        rest("comp-15", "COMPOSITION", "A malformed composition is rejected", f"{REST} · composition POST (400)",
             {"method": "POST", "path": "/ehr/{ehr:main}/composition", "json": {"not": "a composition"}},
             {"source": "rejection", "status": 400}),
        rest("comp-16", "COMPOSITION", "Unknown composition version is not found", f"{REST} · composition GET (404)",
             {"method": "GET", "path": f"/ehr/{{ehr:main}}/composition/{NO_SUCH_VERSION}"},
             {"source": "rejection", "status": 404}),
    ]

    # --- DIRECTORY ------------------------------------------------------------
    scenarios += [
        rest("dir-1", "DIRECTORY", "Create the EHR directory", f"{REST} · ehr/{{ehr_id}}/directory POST",
             {"method": "POST", "path": "/ehr/{ehr:main}/directory", "json": FOLDER, "headers": {"prefer": "return=representation"}, "capture": {"directory:v1": {"header": "etag"}}},
             {"source": "lifecycle", "status": 201, "value": {"name": {"value": "root"}}}),
        rest("dir-2", "DIRECTORY", "Get a sub-folder by path", f"{REST} · ehr/{{ehr_id}}/directory?path GET",
             {"method": "GET", "path": "/ehr/{ehr:main}/directory", "query": {"path": "labs"}},
             {"source": "lifecycle", "status": 200, "value": {"name": {"value": "labs"}}}),
        rest("dir-3", "DIRECTORY", "Update the directory creates the next version", f"{REST} · ehr/{{ehr_id}}/directory PUT",
             {"method": "PUT", "path": "/ehr/{ehr:main}/directory", "json": FOLDER_V2, "headers": {"if-match": "\"{directory:v1}\"", "prefer": "return=representation"}, "capture": {"directory:v2": {"header": "etag"}}},
             {"source": "lifecycle", "status": 200, "value": {"folders": [{"name": {"value": "immunisations"}}]}}),
        rest("dir-4", "DIRECTORY", "Get a directory version by uid", f"{REST} · ehr/{{ehr_id}}/directory/{{version_uid}} GET",
             {"method": "GET", "path": "/ehr/{ehr:main}/directory/{directory:v1}"},
             {"source": "lifecycle", "status": 200, "value": {"name": {"value": "root"}}}),
        rest("dir-5", "DIRECTORY", "Delete the directory", f"{REST} · ehr/{{ehr_id}}/directory DELETE",
             {"method": "DELETE", "path": "/ehr/{ehr:main}/directory", "headers": {"if-match": "\"{directory:v2}\""}},
             {"source": "lifecycle", "status": 204}),
        rest("dir-6", "DIRECTORY", "A deleted directory is not found", f"{REST} · ehr/{{ehr_id}}/directory GET (404)",
             {"method": "GET", "path": "/ehr/{ehr:main}/directory"},
             {"source": "rejection", "status": 404}),
    ]

    # --- CONTRIBUTION ---------------------------------------------------------
    scenarios += [
        rest("con-1", "CONTRIBUTION", "Commit a contribution with one composition", f"{REST} · ehr/{{ehr_id}}/contribution POST",
             {"method": "POST", "path": "/ehr/{ehr:auto}/contribution", "body_fixture": "fixtures/contribution-laboratory.json", "headers": {"prefer": "return=representation"}, "capture": {"contribution:1": {"json": "uid.value"}}},
             {"source": "lifecycle", "status": 201, "value": {"versions": [{}]}}),
        rest("con-2", "CONTRIBUTION", "Get a contribution by uid", f"{REST} · ehr/{{ehr_id}}/contribution/{{uid}} GET",
             {"method": "GET", "path": "/ehr/{ehr:auto}/contribution/{contribution:1}"},
             {"source": "lifecycle", "status": 200, "value": {"uid": {"value": "{contribution:1}"}}}),
        rest("con-3", "CONTRIBUTION", "A contribution without versions is rejected", f"{REST} · contribution POST (400)",
             {"method": "POST", "path": "/ehr/{ehr:auto}/contribution", "json": {"versions": [], "audit": AUDIT}},
             {"source": "rejection", "status": 400}),
    ]

    return {
        "id": "openehr.rest-aql",
        "version": SUITE_VERSION,
        "name": "openEHR REST API · AQL",
        "kind": "conformance",
        "contract_ids": ["openehr.rest", "openehr.aql"],
        "contract_name": "openEHR REST API · AQL",
        "standard": "openEHR REST API 1.0.4 / AQL 1.1.0",
        "description": "Native openEHR conformance on a synthetic corpus with history: templates, EHR and EHR_STATUS, AQL over the corpus, versions and deletions, stored queries, then the COMPOSITION, DIRECTORY and CONTRIBUTION lifecycles. Expected AQL answers come from a reference evaluator over the generated canonical compositions.",
        "base_path": "/openehr/v1",
        "corpus": {
            "op": "template-generator/native-rest",
            "seed": 20261224,
            "description": "Four templates (two from the RPS Dual reference pack, two public samples) generated by Kehrnel's template generator from their OPTs and loaded through the native REST API; then a few compositions updated and deleted through the same API so the corpus has versions and deletions.",
            "payload": {
                "patient_count": 48,
                "generation_mode": "from_models",
                "templates": [
                    {"template_id": LAB, "min_per_patient": 2, "max_per_patient": 6, "opt": f"{RPS_DUAL}:samples/reference/templates/sample_laboratory_v0_4.opt"},
                    {"template_id": IMM, "min_per_patient": 1, "max_per_patient": 3, "opt": f"{RPS_DUAL}:samples/reference/templates/sample_immunization_list_v0_5.opt"},
                    {"template_id": BIO, "min_per_patient": 0, "max_per_patient": 2, "opt": "fixtures/templates/T-IGR-BIOLOGY.opt"},
                    {"template_id": WHO, "min_per_patient": 0, "max_per_patient": 1, "opt": "fixtures/templates/whoqol_v0.opt"},
                ],
                "shaping": {"update": 6, "delete": 6},
            },
        },
        "scenarios": scenarios,
    }


def write_fixtures() -> None:
    FIXTURES.mkdir(parents=True, exist_ok=True)
    source = sorted((REFERENCE / "canonical/sample_laboratory_v0_4").glob("*.json"))[0]
    composition = json.loads(source.read_text())
    composition.pop("uid", None)           # the server assigns version uids
    composition.pop("feeder_audit", None)  # source provenance of the sample is not part of the scenario
    (FIXTURES / "laboratory-composition.json").write_text(json.dumps(composition, indent=2, ensure_ascii=False) + "\n")
    contribution = {
        "versions": [{
            "_type": "ORIGINAL_VERSION",
            "data": composition,
            "lifecycle_state": {"_type": "DV_CODED_TEXT", "value": "complete", "defining_code": {"terminology_id": {"value": "openehr"}, "code_string": "532"}},
            "commit_audit": AUDIT,
        }],
        "audit": AUDIT,
    }
    (FIXTURES / "contribution-laboratory.json").write_text(json.dumps(contribution, indent=2, ensure_ascii=False) + "\n")
    (FIXTURES / "templates").mkdir(exist_ok=True)
    for name in ("T-IGR-BIOLOGY.opt", "whoqol_v0.opt"):
        shutil.copyfile(PUBLIC_TEMPLATES / name, FIXTURES / "templates" / name)


if __name__ == "__main__":
    write_fixtures()
    suite = build()
    SUITE_DIR.mkdir(parents=True, exist_ok=True)
    (SUITE_DIR / "suite.json").write_text(json.dumps(suite, indent=2, ensure_ascii=False) + "\n")
    print(f"{len(suite['scenarios'])} scenarios → {SUITE_DIR / 'suite.json'}")
