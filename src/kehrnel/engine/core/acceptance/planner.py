"""Planning a run: which store, which release, which scenarios will not run, and the key.

The planner refuses stores that are not test stores, are not set up, hold
data already, or have a run in progress. It records the configuration
release the store is pinned to, or the digest of the live configuration.
"""
from __future__ import annotations

import hashlib
import uuid
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Dict, Iterable, List, Optional, Set

from .. import config_releases as _releases
from .. import data_stores as _data_stores
from .. import store_setup as _store_setup
from ..errors import KehrnelError
from .models import ANALYTICS_INGEST_OP, ComparisonKey, CorpusSpec, Plan, Scenario, Suite, now_iso
from .store import PLAN_TTL_SECONDS

CORPUS_PAYLOAD_KEYS = {"patient_count", "templates", "generation_mode", "links", "source_min_per_patient", "source_max_per_patient"}
TEMPLATE_KEYS = {"template_id", "min_per_patient", "max_per_patient", "weight"}


def read_suite_file(suite: Suite, ref: str) -> bytes:
    """A file named by a suite: relative to the suite folder, or ``package:relative/path``."""
    if ":" in ref and not ref.startswith("/") and not ref.startswith("."):
        package, _, relative = ref.partition(":")
        if "." in package and "/" not in package:
            from importlib import resources

            root = resources.files(package)
            target = root.joinpath(*relative.split("/"))
            with resources.as_file(target) as path:
                return Path(path).read_bytes()
    base = Path(suite.source).parent if suite.source else Path(".")
    path = (base / ref).resolve()
    if base.resolve() not in path.parents and path != base.resolve():
        raise KehrnelError(code="ACCEPTANCE_SUITE_INVALID", status=500, message=f"Suite file {ref!r} escapes the suite folder.")
    return path.read_bytes()


def definition_digests(suite: Suite) -> Dict[str, str]:
    digests: Dict[str, str] = {}
    for entry in suite.corpus.payload.get("templates") or []:
        if not isinstance(entry, dict) or not entry.get("opt"):
            continue
        content = read_suite_file(suite, str(entry["opt"]))
        digests[str(entry.get("template_id"))] = "sha256:" + hashlib.sha256(content).hexdigest()
    return digests


def corpus_spec(suite: Suite, seed: Optional[int] = None) -> CorpusSpec:
    spec = suite.corpus.model_copy(deep=True)
    if seed is not None:
        spec.seed = int(seed)
    if not spec.definition_digests:
        spec.definition_digests = definition_digests(suite)
    return spec


def generator_payload(spec: CorpusSpec) -> Dict[str, Any]:
    """The payload handed to the strategy's generator op (suite-only keys removed)."""
    payload = {key: value for key, value in spec.payload.items() if key in CORPUS_PAYLOAD_KEYS}
    templates = []
    for entry in spec.payload.get("templates") or []:
        if isinstance(entry, dict):
            templates.append({key: value for key, value in entry.items() if key in TEMPLATE_KEYS})
    if templates:
        payload["templates"] = templates
    payload.setdefault("generation_mode", "from_models")
    payload["seed"] = spec.seed
    return payload


def templates_without_rules(spec: CorpusSpec, config: Optional[Dict[str, Any]]) -> List[str]:
    """Corpus templates the activation's analytics rules do not cover (operation-pack corpora only).

    The pack publishes compositions through ``analytics_ingest``; a template
    without an effective rule would be held as ``needs_rules`` and every
    projection scenario would fail for a configuration reason, so the plan
    refuses instead and names the templates.
    """
    if spec.op != ANALYTICS_INGEST_OP:
        return []
    wanted = [str(t.get("template_id")) for t in spec.payload.get("templates") or [] if isinstance(t, dict) and t.get("template_id")]
    rules = (config or {}).get("rules") if isinstance(config, dict) else None
    if not rules:
        return wanted
    try:
        from kehrnel.engine.domains.openehr.analytics.rules import RuleSet

        compiled = RuleSet.compile(rules)
        now = datetime.now(timezone.utc)
        return [tid for tid in wanted if compiled.select(tid, now) is None]
    except Exception:  # an invalid rule set covers nothing
        return wanted


def estimated_compositions(spec: CorpusSpec) -> int:
    patients = int(spec.payload.get("patient_count") or 0)
    total = 0
    for entry in spec.payload.get("templates") or []:
        if isinstance(entry, dict):
            low = int(entry.get("min_per_patient", 1))
            high = int(entry.get("max_per_patient", low))
            total += patients * ((low + high) // 2 or 1)
    return total or patients


def describe_corpus(spec: CorpusSpec) -> str:
    patients = int(spec.payload.get("patient_count") or 0)
    text = f"synthetic, seed {spec.seed} · {patients} patients · about {estimated_compositions(spec)} compositions"
    shaping = spec.payload.get("shaping")
    if isinstance(shaping, dict) and (shaping.get("update") or shaping.get("delete")):
        text += f" · {int(shaping.get('update') or 0)} updated and {int(shaping.get('delete') or 0)} deleted through the API"
    return text


def estimate_duration(suite: Suite) -> Optional[str]:
    seconds = suite.reference_duration_seconds
    if not seconds:
        return None
    if seconds < 60:
        return "under a minute"
    minutes = round(seconds / 60)
    return "about a minute" if minutes <= 1 else f"about {minutes} minutes"


def advertised(manifest) -> Set[str]:
    names: Set[str] = set()
    for op in getattr(manifest, "ops", None) or []:
        name = getattr(op, "name", None) if not isinstance(op, dict) else op.get("name")
        if name:
            names.add(str(name))
    for capability in getattr(manifest, "capabilities", None) or []:
        names.add(str(capability))
    for contract in getattr(manifest, "interaction_contracts", None) or []:
        names.add(str(contract.id))
        for op in getattr(contract, "operations", None) or []:
            names.add(str(op))
    return names


def classify(scenarios: Iterable[Scenario], *, features: Set[str], manifest) -> Dict[str, Dict[str, Any]]:
    """Scenario id → predetermined outcome (``blocked`` or ``unsupported``) and reason."""
    claims = advertised(manifest)
    decided: Dict[str, Dict[str, Any]] = {}
    for scenario in scenarios:
        missing = [f for f in scenario.requires if f not in features]
        if missing:
            decided[scenario.id] = {"outcome": "blocked", "reason": f"{', '.join(missing)} unavailable in this environment (blocked)"}
            continue
        unclaimed = [name for name in scenario.advertised_by if name not in claims]
        if unclaimed:
            decided[scenario.id] = {"outcome": "unsupported", "reason": f"the strategy does not advertise {', '.join(unclaimed)} (unsupported)"}
    return decided


def will_not_run(decided: Dict[str, Dict[str, Any]]) -> List[Dict[str, Any]]:
    groups: Dict[str, Dict[str, Any]] = {}
    for scenario_id, item in decided.items():
        group = groups.setdefault(item["reason"], {"count": 0, "reason": item["reason"], "outcome": item["outcome"], "scenario_ids": []})
        group["count"] += 1
        group["scenario_ids"].append(scenario_id)
    return list(groups.values())


async def release_of_store(store: Dict[str, Any], factory_db) -> Dict[str, Any]:
    digest = str(store.get("release") or "")
    if store.get("release_kind", _data_stores.RELEASE_KIND_ACTIVATION_CONFIG) == _data_stores.RELEASE_KIND_ACTIVATION_CONFIG:
        return {"digest": digest, "kind": "live-configuration"}
    document = await factory_db[_releases.RELEASES_COLLECTION].find_one({"_id": digest}, {"version": 1}) if factory_db is not None else None
    release = {"digest": digest, "kind": "release"}
    if document and document.get("version") is not None:
        release["version"] = int(document["version"])
    return release


def require_test_store(stores: List[Dict[str, Any]], store_id: str, activation, manifest) -> Dict[str, Any]:
    store = _data_stores.find(stores, str(store_id or "").strip().lower())
    if not store:
        raise KehrnelError(code="DATA_STORE_NOT_FOUND", status=404, message=f"No data store {store_id!r} in this activation.")
    if store.get("purpose") != "test":
        raise KehrnelError(
            code="ACCEPTANCE_STORE_REFUSED",
            status=409,
            message="Acceptance runs need a test sandbox. This store is marked production.",
            details={"data_store": store.get("id"), "purpose": store.get("purpose")},
        )
    if not _store_setup.is_ready(store, activation, manifest):
        raise KehrnelError(
            code="ACCEPTANCE_STORE_REFUSED",
            status=409,
            message="This sandbox is not set up for the current configuration. Run its setup first.",
            details={"data_store": store.get("id")},
        )
    return store


def build_plan(
    *,
    env_id: str,
    slot: str,
    suite: Suite,
    store: Dict[str, Any],
    release: Dict[str, Any],
    manifest,
    features: Set[str],
    seed: Optional[int] = None,
) -> Plan:
    spec = corpus_spec(suite, seed)
    decided = classify(suite.scenarios, features=features, manifest=manifest)
    total = len(suite.scenarios)
    required = sum(1 for s in suite.scenarios if s.required)
    created = datetime.now(timezone.utc)
    key = ComparisonKey(
        suite_id=suite.id,
        suite_version=suite.version,
        corpus_digest=spec.digest(),
        strategy_id=str(getattr(manifest, "id", "")),
        strategy_name=getattr(manifest, "name", None),
        strategy_version=getattr(manifest, "version", None),
        configuration_release_digest=str(release.get("digest") or ""),
        configuration_release_version=release.get("version"),
        data_store_id=str(store.get("id")),
        environment_id=env_id,
    )
    return Plan(
        plan_id=f"plan-{uuid.uuid4().hex[:12]}",
        created_at=now_iso(),
        expires_at=(created + timedelta(seconds=PLAN_TTL_SECONDS)).isoformat().replace("+00:00", "Z"),
        environment_id=env_id,
        slot=slot,
        suite_id=suite.id,
        suite_version=suite.version,
        data_store={"id": store.get("id"), "database": store.get("database"), "purpose": store.get("purpose")},
        configuration_release={k: v for k, v in release.items() if k in ("digest", "version", "kind")},
        corpus={"seed": spec.seed, "digest": spec.digest(), "description": describe_corpus(spec), "payload": spec.payload, "definition_digests": spec.definition_digests, "op": spec.op},
        scenarios={"total": total, "required": required, "optional": total - required, "will_run": total - len(decided)},
        will_not_run=will_not_run(decided),
        estimated_duration=estimate_duration(suite),
        key=key,
    )
