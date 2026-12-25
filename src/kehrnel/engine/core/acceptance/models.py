"""Models of strategy acceptance (docs/strategy-acceptance.md, release 1).

Field names are a contract with Healthcare Data Lab's client; change them
there first (tests/e2e/strategy-acceptance.spec.mjs in the HDL repository).
"""
from __future__ import annotations

import hashlib
import json
import re
from datetime import datetime, timezone
from enum import Enum
from typing import Any, Dict, List, Literal, Optional

from pydantic import BaseModel, Field, field_validator

RUN_ID_PATTERN = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._:-]{0,127}$")
SUITE_ID_PATTERN = re.compile(r"^[a-z0-9][a-z0-9._-]{0,79}$")

RUNS_COLLECTION = "_kehrnel_acceptance_runs"
ARTIFACTS_COLLECTION = "_kehrnel_acceptance_run_artifacts"
PLANS_COLLECTION = "_kehrnel_acceptance_plans"

ARTIFACT_MAX_BYTES = 256 * 1024


def now_iso() -> str:
    return datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")


def digest_of(value: Any) -> str:
    """Stable sha256 of JSON-serialisable content, ``sha256:<hex>``."""
    payload = json.dumps(value, sort_keys=True, separators=(",", ":"), default=str)
    return "sha256:" + hashlib.sha256(payload.encode("utf-8")).hexdigest()


class Outcome(str, Enum):
    """Exactly one per scenario. Order is report order."""

    passed = "passed"
    partial = "partial"
    failed = "failed"
    unsupported = "unsupported"
    blocked = "blocked"
    not_run = "not_run"
    not_applicable = "not_applicable"


OUTCOME_ORDER: List[str] = [item.value for item in Outcome]

SuiteKind = Literal["conformance", "operation-pack"]
CheckMode = Literal["exhaustive", "sampled"]
Phase = Literal["generate", "load", "execute", "verify", "report"]
PHASES: List[str] = ["generate", "load", "execute", "verify", "report"]
RunStatus = Literal["queued", "running", "completed", "failed", "cancelled"]


class Expectation(BaseModel):
    """Where the expected behaviour comes from. Never the strategy under test."""

    source: Literal["fixture", "rule", "evaluator", "lifecycle", "rejection"]
    ref: Optional[str] = None            # fixture file / rule id / evaluator id
    status: Optional[int] = None         # expected HTTP status for native scenarios
    rows: Optional[List[List[Any]]] = None
    columns: Optional[List[str]] = None
    ordered: bool = False
    row_count: Optional[int] = None
    value: Optional[Any] = None          # expected body fragment (object or list), or evaluator arguments
    error_code: Optional[str] = None     # expected rejection code

    model_config = {"extra": "forbid"}


class Scenario(BaseModel):
    id: str
    category: str
    name: str
    requirement_ref: Optional[str] = None   # section of the standard or pack operation id
    required: bool = True
    check_mode: CheckMode = "exhaustive"
    driver: str                              # openehr_rest | strategy_op
    request: Dict[str, Any] = Field(default_factory=dict)  # abstract request, never a raw URL
    expected: Expectation
    requires: List[str] = Field(default_factory=list)   # runtime features: atlas_search, …
    advertised_by: List[str] = Field(default_factory=list)  # manifest ops/capabilities the strategy must claim
    tags: List[str] = Field(default_factory=list)

    model_config = {"extra": "forbid"}


NATIVE_REST_OP = "template-generator/native-rest"
ANALYTICS_INGEST_OP = "template-generator/analytics-ingest"


class CorpusSpec(BaseModel):
    """How the deterministic corpus is produced.

    ``op`` names the recipe and is part of the corpus digest:
    ``template-generator/native-rest`` generates compositions with Kehrnel's
    template generator and loads them through the native REST API;
    ``template-generator/analytics-ingest`` generates them the same way and
    publishes each one through the strategy's ``analytics_ingest`` operation,
    as a source envelope the strategy's converter understands.
    """

    op: str = NATIVE_REST_OP
    seed: int = 20261224
    payload: Dict[str, Any] = Field(default_factory=dict)   # patient_count, templates, shaping
    definition_digests: Dict[str, str] = Field(default_factory=dict)  # OPT id → digest
    description: Optional[str] = None

    def digest(self) -> str:
        return digest_of({"op": self.op, "seed": self.seed, "payload": self.payload, "definitions": self.definition_digests})


class Suite(BaseModel):
    id: str
    version: str
    name: Optional[str] = None
    kind: SuiteKind
    contract_ids: List[str]
    contract_name: Optional[str] = None
    standard: Optional[str] = None
    description: Optional[str] = None
    corpus: CorpusSpec = Field(default_factory=CorpusSpec)
    # Where the standard's resources are served, e.g. "/openehr/v1". The driver
    # prefixes every scenario path with it; None keeps the driver's default.
    base_path: Optional[str] = None
    scenarios: List[Scenario]
    # Recorded wall time of a full run on the reference corpus, for estimates.
    reference_duration_seconds: Optional[int] = None
    source: Optional[str] = Field(default=None, exclude=True)  # file path, server-local

    model_config = {"extra": "forbid"}

    @field_validator("id")
    @classmethod
    def _id(cls, value: str) -> str:
        if not SUITE_ID_PATTERN.match(value):
            raise ValueError("suite id must be lowercase letters, digits, dots, dashes or underscores")
        return value

    @field_validator("scenarios")
    @classmethod
    def _unique(cls, value: List[Scenario]) -> List[Scenario]:
        seen = set()
        for scenario in value:
            if scenario.id in seen:
                raise ValueError(f"duplicate scenario id {scenario.id!r}")
            seen.add(scenario.id)
        return value

    def summary(self) -> Dict[str, Any]:
        return {
            "id": self.id, "version": self.version, "name": self.name or self.id, "kind": self.kind,
            "contract_ids": list(self.contract_ids), "contract_name": self.contract_name,
            "standard": self.standard, "description": self.description,
            "scenarios": {"total": len(self.scenarios), "required": sum(1 for s in self.scenarios if s.required)},
        }


class ComparisonKey(BaseModel):
    suite_id: str
    suite_version: str
    corpus_digest: str
    strategy_id: str
    strategy_name: Optional[str] = None
    strategy_version: Optional[str] = None
    configuration_release_digest: str
    configuration_release_version: Optional[int] = None
    data_store_id: str
    environment_id: str

    def comparable_with(self, other: "ComparisonKey") -> List[str]:
        """Fields that differ among those that must match for two runs to compare."""
        return [name for name in ("suite_id", "suite_version", "corpus_digest") if getattr(self, name) != getattr(other, name)]


class Diagnostic(BaseModel):
    """A fact about one scenario in one run. Never ranked, scored or compared across runs."""

    elapsed_ms: float
    rows: Optional[int] = None
    bytes: Optional[int] = None


class ScenarioOutcome(BaseModel):
    id: str
    category: str
    name: str
    requirement_ref: Optional[str] = None
    required: bool = True
    outcome: Outcome
    check_mode: CheckMode = "exhaustive"
    message: Optional[str] = None
    artifact_ref: Optional[str] = None
    diagnostic: Optional[Diagnostic] = None

    model_config = {"use_enum_values": True}


class PhaseState(BaseModel):
    name: str
    status: Literal["pending", "running", "done", "failed", "skipped"] = "pending"
    started_at: Optional[str] = None
    finished_at: Optional[str] = None
    progress: Optional[Dict[str, int]] = None   # {"done": n, "total": m}
    message: Optional[str] = None


class Plan(BaseModel):
    plan_id: str
    created_at: str
    expires_at: str
    environment_id: str
    slot: str
    suite_id: str
    suite_version: str
    data_store: Dict[str, Any]                      # {id, database, purpose}
    configuration_release: Dict[str, Any]          # {digest, version?}
    corpus: Dict[str, Any]                          # {seed, digest, description}
    scenarios: Dict[str, int]                       # {total, required, optional, will_run}
    will_not_run: List[Dict[str, Any]] = Field(default_factory=list)  # [{count, reason, outcome, scenario_ids}]
    estimated_duration: Optional[str] = None
    key: ComparisonKey


class Run(BaseModel):
    run_id: str
    status: RunStatus = "queued"
    key: ComparisonKey
    plan_id: Optional[str] = None
    started_at: Optional[str] = None
    finished_at: Optional[str] = None
    phases: List[PhaseState] = Field(default_factory=lambda: [PhaseState(name=p) for p in PHASES])
    outcomes: List[ScenarioOutcome] = Field(default_factory=list)
    summary: Dict[str, Any] = Field(default_factory=dict)
    manifest: Dict[str, Any] = Field(default_factory=dict)
    error: Optional[Dict[str, Any]] = None
    corpus_tag: Optional[str] = None

    def phase(self, name: str) -> PhaseState:
        for state in self.phases:
            if state.name == name:
                return state
        state = PhaseState(name=name)
        self.phases.append(state)
        return state


def outcome_value(value: Any) -> str:
    """The outcome as its string, whether it was validated or assigned as an enum."""
    return value.value if isinstance(value, Outcome) else str(value)


def summarise(outcomes: List[ScenarioOutcome]) -> Dict[str, Any]:
    """Counts per outcome, required progress and per-category counts. Counts, not measurements."""
    counts = {key: 0 for key in OUTCOME_ORDER}
    by_category: Dict[str, Dict[str, int]] = {}
    required_total = required_passed = 0
    for item in outcomes:
        value = outcome_value(item.outcome)
        counts[value] = counts.get(value, 0) + 1
        row = by_category.setdefault(item.category, {key: 0 for key in OUTCOME_ORDER})
        row[value] = row.get(value, 0) + 1
        if item.required:
            required_total += 1
            if value == Outcome.passed.value:
                required_passed += 1
    return {
        "outcomes": counts,
        "required": {"total": required_total, "passed": required_passed},
        "by_category": by_category,
        "scenarios": len(outcomes),
    }


def validate_run_id(value: Any) -> str:
    run_id = str(value or "").strip()
    if not RUN_ID_PATTERN.match(run_id):
        raise ValueError("invalid run id")
    return run_id
