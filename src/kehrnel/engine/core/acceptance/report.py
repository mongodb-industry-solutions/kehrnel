"""Reports and comparisons. Counts and outcomes only; diagnostics are listed, never scored."""
from __future__ import annotations

import json
from typing import Any, Dict, List, Optional

from ..errors import KehrnelError
from ..redaction import redact_sensitive
from .models import OUTCOME_ORDER, Run, ScenarioOutcome, outcome_value, summarise

PUBLIC_KEY_FIELDS = ("suite_id", "suite_version", "corpus_digest", "strategy_id", "strategy_name", "strategy_version", "configuration_release_digest", "configuration_release_version", "data_store_id")


def public_run(run: Run) -> Dict[str, Any]:
    """The run without environment id, database names and host."""
    payload = run.model_dump(mode="json")
    payload["key"] = {name: payload["key"].get(name) for name in PUBLIC_KEY_FIELDS}
    manifest = dict(payload.get("manifest") or {})
    manifest.pop("host", None)
    manifest.pop("database", None)
    corpus = manifest.get("corpus")
    if isinstance(corpus, dict):
        corpus.pop("collection", None)
    payload["manifest"] = manifest
    return payload


def _label(run: Run) -> str:
    key = run.key
    release = f"cfg v{key.configuration_release_version}" if key.configuration_release_version is not None else f"cfg {key.configuration_release_digest[:18]}"
    return f"{key.strategy_name or key.strategy_id} {key.strategy_version or ''} · {release} · {key.data_store_id}".replace("  ", " ")


def render_markdown(run: Run, suite_name: Optional[str] = None) -> str:
    summary = run.summary or summarise(run.outcomes)
    counts = summary.get("outcomes", {})
    required = summary.get("required", {})
    lines: List[str] = []
    lines.append(f"# Acceptance report · {suite_name or run.key.suite_id} {run.key.suite_version}")
    lines.append("")
    lines.append(f"Run `{run.run_id}` · {run.status} · started {run.started_at or 'n/a'} · finished {run.finished_at or 'n/a'}")
    lines.append("")
    lines.append(f"Strategy: {_label(run)}")
    lines.append(f"Corpus digest: `{run.key.corpus_digest}`")
    lines.append("")
    lines.append("## Outcomes")
    lines.append("")
    lines.append("| Outcome | Scenarios |")
    lines.append("| --- | ---: |")
    for name in OUTCOME_ORDER:
        if counts.get(name):
            lines.append(f"| {name.replace('_', ' ')} | {counts[name]} |")
    lines.append("")
    if required:
        lines.append(f"Required scenarios: {required.get('passed', 0)} of {required.get('total', 0)} passed.")
        lines.append("")
    by_category = summary.get("by_category") or {}
    if by_category:
        lines.append("## By category")
        lines.append("")
        lines.append("| Category | " + " | ".join(n.replace("_", " ") for n in OUTCOME_ORDER) + " |")
        lines.append("| --- | " + " | ".join("---:" for _ in OUTCOME_ORDER) + " |")
        for category, row in by_category.items():
            lines.append(f"| {category} | " + " | ".join(str(row.get(n, 0)) for n in OUTCOME_ORDER) + " |")
        lines.append("")
    attention = [o for o in run.outcomes if outcome_value(o.outcome) != "passed"]
    if attention:
        lines.append("## Scenarios needing attention")
        lines.append("")
        for item in attention:
            flag = "required" if item.required else "optional"
            message = f" — {redact_sensitive(item.message)}" if item.message else ""
            lines.append(f"- `{item.id}` {item.name} ({item.category}, {flag}): **{outcome_value(item.outcome).replace('_', ' ')}**{message}")
        lines.append("")
    timed = [o for o in run.outcomes if o.diagnostic is not None]
    if timed:
        lines.append("## Diagnostic timing (this run only, not a benchmark)")
        lines.append("")
        lines.append("| Scenario | Elapsed | Rows | Bytes |")
        lines.append("| --- | ---: | ---: | ---: |")
        for item in sorted(timed, key=lambda o: o.diagnostic.elapsed_ms, reverse=True)[:10]:
            d = item.diagnostic
            lines.append(f"| {item.name} | {d.elapsed_ms:.0f} ms | {d.rows if d.rows is not None else '—'} | {d.bytes if d.bytes is not None else '—'} |")
        lines.append("")
    if run.error:
        lines.append("## Run error")
        lines.append("")
        lines.append(f"`{run.error.get('code')}` {redact_sensitive(str(run.error.get('message') or ''))}")
        lines.append("")
    manifest = public_run(run).get("manifest") or {}
    if manifest:
        lines.append("## Run manifest")
        lines.append("")
        lines.append("```json")
        lines.append(json.dumps(manifest, indent=2, default=str))
        lines.append("```")
        lines.append("")
    return redact_sensitive("\n".join(lines)) or ""


def render(run: Run, fmt: str, suite_name: Optional[str] = None) -> Dict[str, Any]:
    fmt = (fmt or "json").lower()
    if fmt == "markdown":
        return {"format": "markdown", "content": render_markdown(run, suite_name), "filename": f"acceptance-{run.run_id}.md"}
    if fmt == "json":
        return {"format": "json", "content": json.dumps(public_run(run), indent=2, default=str), "filename": f"acceptance-{run.run_id}.json"}
    raise KehrnelError(code="INVALID_INPUT", status=400, message="format must be json or markdown")


def gate(run: Run) -> Dict[str, Any]:
    """The CI verdict on a run: it passes when the run completed and no required scenario failed.

    Required scenarios that were ``blocked`` or ``not_run`` are listed as
    unverified: they are not failures of the strategy, but the gate's reader
    must know the evidence is incomplete. ``partial`` and ``unsupported`` never
    fail the gate; they are findings the report shows.
    """
    failed = sorted(o.id for o in run.outcomes if o.required and outcome_value(o.outcome) == "failed")
    unverified = sorted(o.id for o in run.outcomes if o.required and outcome_value(o.outcome) in ("blocked", "not_run"))
    return {
        "ok": run.status == "completed" and not failed,
        "run_id": run.run_id,
        "status": run.status,
        "required_failed": failed,
        "required_unverified": unverified,
        "summary": run.summary or summarise(run.outcomes),
    }


def compare(first: Run, second: Run) -> Dict[str, Any]:
    """Changed outcomes between two comparable runs. Diagnostics are ignored on purpose."""
    if first.run_id == second.run_id:
        raise KehrnelError(code="RUNS_NOT_COMPARABLE", status=409, message="Choose two different runs.", details={"differs": []})
    differs = first.key.comparable_with(second.key)
    if differs:
        raise KehrnelError(
            code="RUNS_NOT_COMPARABLE",
            status=409,
            message=f"Runs differ in {', '.join(differs)}.",
            details={"differs": differs},
        )
    before = {o.id: o for o in first.outcomes}
    after = {o.id: o for o in second.outcomes}
    changed = []
    unchanged = 0
    for scenario_id in sorted(set(before) | set(after)):
        a: Optional[ScenarioOutcome] = before.get(scenario_id)
        b: Optional[ScenarioOutcome] = after.get(scenario_id)
        src = outcome_value(a.outcome) if a else "not_run"
        dst = outcome_value(b.outcome) if b else "not_run"
        if src == dst:
            unchanged += 1
            continue
        reference = b or a
        changed.append({"id": scenario_id, "category": reference.category, "name": reference.name, "from": src, "to": dst})
    return {"runs": [first.run_id, second.run_id], "changed": changed, "unchanged": unchanged}
