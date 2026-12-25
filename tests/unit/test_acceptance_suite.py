"""The built-in openEHR suite: it loads, applies to the right strategies and carries no customer data."""
from __future__ import annotations

import json
import re
from pathlib import Path

import pytest

from kehrnel.engine.core.acceptance.models import ComparisonKey, Outcome, ScenarioOutcome, summarise
from kehrnel.engine.core.acceptance.planner import build_plan, classify, corpus_spec, generator_payload, read_suite_file
from kehrnel.engine.core.acceptance.registry import SuiteRegistry
from kehrnel.engine.core.errors import KehrnelError
from kehrnel.engine.core.manifest import StrategyManifest

ROOT = Path(__file__).resolve().parents[2]
SUITE_DIR = ROOT / "src/kehrnel/acceptance/suites/openehr.rest-aql/1.0.4-2"


def _manifest(relative: str) -> StrategyManifest:
    return StrategyManifest.model_validate(json.loads((ROOT / relative).read_text(encoding="utf-8")))


@pytest.fixture(scope="module")
def registry():
    return SuiteRegistry()


@pytest.fixture(scope="module")
def suite(registry):
    return registry.get(_manifest("src/kehrnel/engine/strategies/openehr/rps_dual/manifest.json"), "openehr.rest-aql")


def test_the_openehr_suite_loads_and_is_well_formed(suite):
    assert suite.version == "1.0.4-2"
    assert suite.kind == "conformance"
    assert suite.base_path == "/openehr/v1"
    assert set(suite.contract_ids) == {"openehr.rest", "openehr.aql"}
    assert len(suite.scenarios) >= 80
    assert all(s.driver == "openehr_rest" for s in suite.scenarios)
    categories = [s.category for s in suite.scenarios]
    # AQL runs before the lifecycle writes anything, so corpus counts stay exact.
    assert max(i for i, c in enumerate(categories) if c == "AQL") < min(i for i, c in enumerate(categories) if c in ("COMPOSITION", "DIRECTORY", "CONTRIBUTION"))
    assert {"Templates", "EHR & EHR_STATUS", "AQL", "Versions & deletions", "AQL grammar", "Stored queries", "COMPOSITION", "DIRECTORY", "CONTRIBUTION"} <= set(categories)
    # AQL goes the standard's way: a JSON body with q, never text/plain.
    aql = [s for s in suite.scenarios if s.request.get("path") == "/query/aql" and s.request.get("method") == "POST"]
    assert aql and all("q" in (s.request.get("json") or {}) for s in aql)
    assert suite.corpus.payload["shaping"] == {"update": 6, "delete": 6}


def test_the_suite_applies_to_native_openehr_strategies_only(registry):
    for pack in ("rps_dual", "rps_dual_ibm"):
        suites = registry.for_manifest(_manifest(f"src/kehrnel/engine/strategies/openehr/{pack}/manifest.json"))
        assert [s.id for s in suites] == ["openehr.rest-aql"], pack
    analytics = _manifest("src/kehrnel/engine/strategies/openehr/analytics/manifest.json")
    # The analytics strategy has its own operation pack, never the REST conformance suite.
    assert [s.id for s in registry.for_manifest(analytics)] == ["openehr.analytics.operation-pack"]
    with pytest.raises(KehrnelError) as excinfo:
        registry.get(analytics, "openehr.rest-aql")
    assert excinfo.value.code == "ACCEPTANCE_SUITE_NOT_FOUND"


def test_suite_files_carry_no_customer_or_environment_identifiers():
    text = "\n".join(p.read_text(encoding="utf-8") for p in SUITE_DIR.rglob("*") if p.is_file())
    assert not re.search(r"tieto|catsalut|hc3|mongodb\+srv|mongodb://", text, re.IGNORECASE)
    fixture = json.loads((SUITE_DIR / "fixtures/laboratory-composition.json").read_text(encoding="utf-8"))
    assert "uid" not in fixture and "feeder_audit" not in fixture
    assert fixture["archetype_details"]["template_id"]["value"] == "sample_laboratory_v0.4"


def test_the_corpus_recipe_is_deterministic_and_resolves_its_opts(suite):
    spec = corpus_spec(suite)
    assert spec.seed == 20261224
    assert set(spec.definition_digests) == {"sample_laboratory_v0.4", "sample_immunization_list_v0.5", "T-IGR-BIOLOGY", "whoqol_v0"}
    assert spec.digest() == corpus_spec(suite).digest()
    assert spec.digest() != corpus_spec(suite, seed=1).digest()
    payload = generator_payload(spec)
    assert payload["generation_mode"] == "from_models" and payload["seed"] == 20261224
    assert all(set(t) <= {"template_id", "min_per_patient", "max_per_patient", "weight"} for t in payload["templates"])
    assert "shaping" not in payload  # suite-only: the generator never sees it
    opt = read_suite_file(suite, suite.corpus.payload["templates"][0]["opt"])
    assert b"<template" in opt[:2000] or b"template" in opt[:2000]


def test_suite_files_cannot_escape_the_suite_folder(suite):
    with pytest.raises(KehrnelError):
        read_suite_file(suite, "../../../../pyproject.toml")


def test_plan_classifies_unmet_requirements_and_unadvertised_operations(suite):
    manifest = _manifest("src/kehrnel/engine/strategies/openehr/rps_dual/manifest.json")
    scenarios = [s.model_copy(update={"requires": ["atlas_search"]}) for s in suite.scenarios[:2]]
    scenarios += [suite.scenarios[2].model_copy(update={"advertised_by": ["no_such_op"]})]
    decided = classify(scenarios, features=set(), manifest=manifest)
    assert decided[scenarios[0].id]["outcome"] == "blocked"
    assert decided[scenarios[2].id]["outcome"] == "unsupported"
    store = {"id": "store-2", "database": "acceptance_db", "purpose": "test", "release": "sha256:abc", "release_kind": "activation-config"}
    plan = build_plan(env_id="env-1", slot="openehr", suite=suite, store=store, release={"digest": "sha256:abc", "kind": "live-configuration"}, manifest=manifest, features=set())
    assert plan.scenarios["total"] == len(suite.scenarios)
    assert plan.scenarios["required"] + plan.scenarios["optional"] == plan.scenarios["total"]
    assert plan.key.data_store_id == "store-2" and plan.key.environment_id == "env-1"
    assert plan.key.strategy_id == "openehr.rps_dual"
    assert plan.corpus["description"].startswith("synthetic, seed 20261224 · 48 patients")
    assert plan.will_not_run == []


def test_summary_counts_and_comparison_key():
    outcomes = [
        ScenarioOutcome(id="a", category="AQL", name="a", outcome=Outcome.passed),
        ScenarioOutcome(id="b", category="AQL", name="b", outcome=Outcome.failed),
        ScenarioOutcome(id="c", category="EHR", name="c", outcome=Outcome.passed, required=False),
    ]
    summary = summarise(outcomes)
    assert summary["outcomes"]["passed"] == 2 and summary["outcomes"]["failed"] == 1
    assert summary["required"] == {"total": 2, "passed": 1}
    assert summary["by_category"]["AQL"]["failed"] == 1
    key = ComparisonKey(suite_id="s", suite_version="1", corpus_digest="d", strategy_id="x", configuration_release_digest="r", data_store_id="store-1", environment_id="e")
    other = key.model_copy(update={"strategy_id": "y", "configuration_release_digest": "r2", "data_store_id": "store-2"})
    assert key.comparable_with(other) == []
    assert key.comparable_with(key.model_copy(update={"corpus_digest": "zz"})) == ["corpus_digest"]
