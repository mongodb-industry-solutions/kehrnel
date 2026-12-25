#!/usr/bin/env python3
"""Build the built-in ``openehr.analytics.operation-pack`` acceptance suite.

The pack exercises the operations the analytics strategy promotes (interaction
contract ``openehr.analytics.operations``, mode ``compiled``) through the
``strategy_op`` driver: rules and setup, projection agreement with the
authoritative compositions (create, update, delete), plans and jobs, authoring,
and rejections.

Sources: the two RPS Dual reference OPTs (copied into ``fixtures/templates``)
and the rules the strategy's own authoring derives from them
(``fixtures/rules``), so an activation configured with those rules projects the
whole corpus. Run after changing either; the suite folder is checked in.
"""
from __future__ import annotations

import json
import shutil
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))

from kehrnel.engine.core.acceptance.models import ANALYTICS_INGEST_OP  # noqa: E402
from kehrnel.engine.domains.openehr.analytics.default_mapping import finalize_proposal, propose_from_opt  # noqa: E402

SUITE_VERSION = "0.1.0"   # analytics contract openehr-analytics/0.1, first revision of the pack
SUITE_DIR = ROOT / "src/kehrnel/acceptance/suites/openehr.analytics.operation-pack" / SUITE_VERSION
FIXTURES = SUITE_DIR / "fixtures"
REFERENCE = ROOT / "src/kehrnel/engine/strategies/openehr/rps_dual/samples/reference/templates"

LAB = "sample_laboratory_v0.4"
IMM = "sample_immunization_list_v0.5"
TEMPLATES = {LAB: "sample_laboratory_v0_4.opt", IMM: "sample_immunization_list_v0_5.opt"}
RULE_EFFECTIVE_AT = "2020-01-01T00:00:00Z"   # before any accepted_at the run uses
ACCEPTED_AT = "2026-12-25T00:00:00Z"
CONTRACT = "openehr.analytics.operations"
REF = "openehr.analytics 0.1"


def rule_path(template_id: str) -> str:
    return f"fixtures/rules/{TEMPLATES[template_id].rsplit('.', 1)[0]}.rule.json"


def op(scenario_id, category, name, operation, payload, expected, **extra):
    request = {"op": operation, "payload": payload}
    if "text_files" in extra:
        request["text_files"] = extra.pop("text_files")
    return {
        "id": scenario_id, "category": category, "name": name,
        "requirement_ref": f"{REF} · {operation}",
        "driver": "strategy_op", "advertised_by": [operation],
        "request": request, "expected": expected, **extra,
    }


WINDOW = {"start": "2000-01-01T00:00:00Z", "end": "2100-01-01T00:00:00Z"}   # whole UTC days around every corpus event


def counts(**value):
    """Expected ``[group, value]`` rows from the corpus; the operation answers objects keyed that way."""
    return {"source": "evaluator", "ref": "analytics_group_count", "value": value, "columns": ["group", "value"]}


def query(**value):
    """A bounded analytical query: the workspace refuses selections without an indexed leading predicate."""
    return {"query": {"engine": "native", **value}}


def build() -> dict:
    scenarios = []

    # --- Rules & setup: the activation is configured, the rules are the suite's ---
    scenarios += [
        op("rules-1", "Rules & setup", "The activation validates its analytics setup", "analytics_validate_setup", {},
           {"source": "lifecycle", "value": {"ok": True, "database_writes": False}}),
        op("rules-2", "Rules & setup", "The effective rules are the suite's rules", "analytics_rules", {},
           {"source": "lifecycle", "value": {"ok": True, "rules": [{"revision": f"{{rule:{LAB}}}"}, {"revision": f"{{rule:{IMM}}}"}]}}),
        op("rules-3", "Rules & setup", "Serving catalog names the analytics contract", "analytics_serving_catalog", {},
           {"source": "lifecycle", "value": {"contract": "openehr-business-analytics/v1"}}),
        op("rules-4", "Rules & setup", "Business catalog page is served", "analytics_business_catalog", {"as_of": ACCEPTED_AT},
           {"source": "rule", "ref": "accepted"}),
        op("rules-5", "Rules & setup", "Index status is reported", "analytics_index_status", {},
           {"source": "rule", "ref": "accepted"}, required=False),
    ]

    # --- Projection agreement: the analytics answers equal the authoritative corpus ---
    scenarios += [
        op("proj-1", "Projection agreement", "A corpus composition previews as projected", "analytics_preview",
           {"document": "{corpus:document:0}", "accepted_at": ACCEPTED_AT},
           {"source": "lifecycle", "value": {"ok": True, "state": {"status": "projected"}}}),
        op("proj-2", "Projection agreement", "No composition awaits rules", "analytics_coverage", {},
           {"source": "rule", "ref": "row_count", "row_count": 0}),
        # Whole-corpus counts go through the daily rollups (bounded by a whole-day window);
        # native reads on the activity and facts collections need a template predicate.
        op("proj-3", "Projection agreement", "Composition count equals the live corpus", "analytics_query",
           {"query": {"view": "activity", "measure": "compositions", "group_by": "all", **WINDOW}},
           counts(measure="compositions", group_by="all")),
        op("proj-4", "Projection agreement", "Compositions per template equal the live corpus", "analytics_query",
           {"query": {"view": "activity", "measure": "compositions", "group_by": "template_name", **WINDOW}},
           counts(measure="compositions", group_by="template_name")),
        op("proj-5", "Projection agreement", "Distinct patients of a template equal the corpus owners", "analytics_query",
           query(view="activity", measure="patients", group_by="all", template=LAB),
           counts(measure="patients", group_by="all", template_id=LAB)),
        op("proj-6", "Projection agreement", "A template filter counts that template only", "analytics_query",
           {"query": {"view": "activity", "measure": "compositions", "group_by": "all", "template": LAB, **WINDOW}},
           counts(measure="compositions", group_by="all", template_id=LAB)),
        op("proj-7", "Projection agreement", "Daily rollups agree with the live corpus", "analytics_query",
           {"query": {"engine": "rollup", "view": "activity", "measure": "compositions", "group_by": "template_name", **WINDOW}},
           counts(measure="compositions", group_by="template_name")),
        op("proj-8", "Projection agreement", "Clinical facts exist for the laboratory template", "analytics_query",
           query(view="clinical", measure="facts", group_by="template_name", template=LAB),
           {"source": "rule", "ref": "rows_present"}),
        op("proj-9", "Projection agreement", "A patient's timeline lists their compositions", "analytics_timeline",
           {"patient_id": "{corpus:ehr_id:0}", "start": "2000-01-01T00:00:00Z", "end": "2100-01-01T00:00:00Z", "limit": 100},
           {"source": "rule", "ref": "rows_present"}),
        op("proj-10", "Projection agreement", "An updated composition previews as projected at its new version", "analytics_preview",
           {"document": "{corpus:updated:document:0}", "accepted_at": ACCEPTED_AT},
           {"source": "lifecycle", "value": {"ok": True, "state": {"status": "projected", "source_version": 2}}}),
        op("proj-11", "Projection agreement", "A deleted composition previews as deleted", "analytics_preview",
           {"document": "{corpus:deleted:document:0}", "accepted_at": ACCEPTED_AT, "deleted": True},
           {"source": "lifecycle", "value": {"ok": True, "state": {"status": "deleted"}}}),
    ]

    # --- Plans & jobs: nothing runs, everything is explicit ---
    scenarios += [
        op("plan-1", "Plans & jobs", "A reprocessing plan is immutable and does not start", "analytics_reprocessing_plan",
           {"job_id": "acceptance-job-1", "template": LAB, "rule_revision": f"{{rule:{LAB}}}", "accepted_at": ACCEPTED_AT,
            "committed_from": "2018-01-01T00:00:00Z", "committed_until": "2026-12-31T00:00:00Z"},
           {"source": "lifecycle", "value": {"ok": True, "submitted": False, "source_writes": False, "execution": "external_worker"}}),
        op("plan-2", "Plans & jobs", "Job status page is served", "analytics_jobs", {},
           {"source": "lifecycle", "value": {"ok": True}}),
        op("plan-3", "Plans & jobs", "A source inspection plan is produced without connecting", "analytics_source_inspection_plan",
           {"template": LAB, "limit": 10},
           {"source": "rule", "ref": "accepted"}, required=False),
    ]

    # --- Authoring: proposals and drafts from the suite's own OPT ---
    scenarios += [
        op("auth-1", "Authoring", "A default mapping is proposed from the laboratory OPT", "analytics_default_mapping",
           {"effective_at": RULE_EFFECTIVE_AT},
           {"source": "lifecycle", "value": {"ok": True, "proposal": {}}},
           text_files={"payload.opt_xml": f"fixtures/templates/{TEMPLATES[LAB]}"}),
        op("auth-2", "Authoring", "A draft rule compiles from the immunization OPT", "analytics_validate_draft",
           {"effective_at": RULE_EFFECTIVE_AT},
           {"source": "lifecycle", "value": {"rule": {}}},
           text_files={"payload.opt_xml": f"fixtures/templates/{TEMPLATES[IMM]}"}),
    ]

    # --- Rejections: invalid requests are refused, never half-applied ---
    scenarios += [
        op("rej-1", "Rejections", "An unknown analytical view is rejected", "analytics_query",
           {"query": {"view": "bogus"}}, {"source": "rejection", "status": 400}),
        op("rej-2", "Rejections", "A timeline with an empty window is rejected", "analytics_timeline",
           {"patient_id": "acceptance-patient-none", "start": "2026-01-02T00:00:00Z", "end": "2026-01-01T00:00:00Z", "limit": 10},
           {"source": "rejection", "status": 400}),
        op("rej-3", "Rejections", "An ingest without accepted_at is rejected", "analytics_ingest",
           {"document": {"_id": "acceptance-rejected"}}, {"source": "rejection", "status": 400}),
        op("rej-4", "Rejections", "A patient snapshot without an explicit time is rejected", "analytics_patient_snapshot",
           {"document": {"_id": "acceptance-patient-none", "snapshot": {}}}, {"source": "rejection", "status": 400}),
    ]

    return {
        "id": "openehr.analytics.operation-pack",
        "version": SUITE_VERSION,
        "name": "openEHR analytics · operation pack",
        "kind": "operation-pack",
        "contract_ids": [CONTRACT],
        "contract_name": "openEHR analytics operations",
        "standard": "Kehrnel openehr-analytics/0.1",
        "description": (
            "The operations the analytics strategy promotes, with expected results derived from the "
            "corpus it published: rules and setup, projection agreement (create, update, delete), plans, "
            "authoring and rejections."
        ),
        "corpus": {
            "op": ANALYTICS_INGEST_OP,
            "seed": 20261225,
            "payload": {
                "patient_count": 24,
                "templates": [
                    {"template_id": LAB, "min_per_patient": 1, "max_per_patient": 4, "opt": f"fixtures/templates/{TEMPLATES[LAB]}", "rule": rule_path(LAB)},
                    {"template_id": IMM, "min_per_patient": 1, "max_per_patient": 2, "opt": f"fixtures/templates/{TEMPLATES[IMM]}", "rule": rule_path(IMM)},
                ],
                "shaping": {"update": 4, "delete": 4},
            },
            "description": "Two reference templates, each covered by a rule the strategy's own authoring derived; published one by one through analytics_ingest.",
        },
        "scenarios": scenarios,
    }


def write_fixtures() -> None:
    (FIXTURES / "templates").mkdir(parents=True, exist_ok=True)
    (FIXTURES / "rules").mkdir(parents=True, exist_ok=True)
    for template_id, name in TEMPLATES.items():
        shutil.copyfile(REFERENCE / name, FIXTURES / "templates" / name)
        proposal = propose_from_opt((REFERENCE / name).read_bytes(), epoch=1, effective_at=RULE_EFFECTIVE_AT)
        rule = finalize_proposal(proposal)
        rule.pop("_id", None)  # the activation config schema knows epoch, effective_at, revision, catalog, retention, schema_version
        (SUITE_DIR / rule_path(template_id)).write_text(json.dumps(rule, indent=2, sort_keys=True, ensure_ascii=False, default=str) + "\n")


if __name__ == "__main__":
    write_fixtures()
    suite = build()
    SUITE_DIR.mkdir(parents=True, exist_ok=True)
    (SUITE_DIR / "suite.json").write_text(json.dumps(suite, indent=2, ensure_ascii=False) + "\n")
    print(f"{len(suite['scenarios'])} scenarios → {SUITE_DIR / 'suite.json'}")
