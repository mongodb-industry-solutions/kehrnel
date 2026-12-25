"""Read-only strategy acceptance for agents: suites, runs and reports.

Release 1 of docs/strategy-acceptance.md: an agent may list the suites that
apply to an activation, read its latest runs and read a report. It never
plans or starts a run; those stay with the admin API and the CLI.
"""
from __future__ import annotations

import json

from .execution import SLOT, _tool

RUN_FIELDS = ("run_id", "status", "plan_id", "started_at", "finished_at", "summary", "error", "corpus_tag")
KEY_FIELDS = ("suite_id", "suite_version", "corpus_digest", "strategy_id", "strategy_name", "strategy_version", "configuration_release_digest", "configuration_release_version", "data_store_id")
RUN_ID = {"type": "string", "pattern": "^[A-Za-z0-9][A-Za-z0-9._:-]{0,127}$"}
SUITE_ID = {"type": "string", "pattern": "^[a-z0-9][a-z0-9._-]{0,79}$"}
NAMES = ("acceptance_suites", "acceptance_runs", "acceptance_report")


def acceptance_tools():
    return [
        _tool("acceptance_suites", "List the acceptance suites (conformance suites and operation packs) that apply to one activation slot's interaction contracts, with scenario counts. Read-only; no run is started.",
              {"slot": SLOT}, ("slot",)),
        _tool("acceptance_runs", "List the latest acceptance runs of one activation slot, newest first: status, suite, comparison key digests and outcome counts. Read-only; no run is started.",
              {"slot": SLOT, "suiteId": SUITE_ID, "limit": {"type": "integer", "minimum": 1, "maximum": 20, "default": 10}}, ("slot",)),
        _tool("acceptance_report", "Read the shareable report of one acceptance run as markdown or as the public run JSON. Contains outcomes and per-scenario diagnostics, never credentials or database names.",
              {"slot": SLOT, "runId": RUN_ID, "format": {"enum": ["markdown", "json"], "default": "markdown"}}, ("slot", "runId")),
    ]


def _plain(value):
    return json.loads(json.dumps(value, default=str))


def _run_summary(run):
    row = {field: run.get(field) for field in RUN_FIELDS if field in run}
    key = run.get("key") or {}
    row["key"] = {field: key.get(field) for field in KEY_FIELDS}
    return row


async def execute_acceptance(request, env_id, name, args, scope):
    service = getattr(request.app.state, "acceptance", None)
    if service is None:
        return {"error": "ACCEPTANCE_UNAVAILABLE", "message": "Strategy acceptance is not initialised on this runtime."}
    slot = str(args["slot"])
    if getattr(scope, "slot", None) and scope.slot != slot:
        raise ValueError("The strategy slot must match the selected MCP slot")
    if name == "acceptance_suites":
        return _plain(service.list_suites(env_id, slot))
    if name == "acceptance_runs":
        data = await service.list_runs(env_id, slot, limit=int(args.get("limit", 10)), suite_id=args.get("suiteId"))
        runs = [_run_summary(_plain(run)) for run in (data.get("runs") or [])]
        return {"runs": runs, "startRuns": "Runs are started with the admin API or `kehrnel acceptance run`, never from this connection."}
    if name == "acceptance_report":
        return _plain(await service.report(env_id, slot, str(args["runId"]), str(args.get("format") or "markdown")))
    raise ValueError("Unknown acceptance tool")
