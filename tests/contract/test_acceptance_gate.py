"""The CI gate: run an acceptance suite against a live Kehrnel and fail on any failed required scenario.

This test needs a running Kehrnel with an activation and an empty test
sandbox, so it is skipped unless the environment names one:

    KEHRNEL_ACCEPTANCE_GATE_URL=http://127.0.0.1:8080
    KEHRNEL_ACCEPTANCE_GATE_ENV=acceptance-local
    KEHRNEL_ACCEPTANCE_GATE_SLOT=openehr
    KEHRNEL_ACCEPTANCE_GATE_DATA_STORE=store-1
    KEHRNEL_ACCEPTANCE_GATE_SUITE=openehr.rest-aql        (optional, default shown)
    KEHRNEL_ACCEPTANCE_GATE_API_KEY=...                     (optional)
    KEHRNEL_ACCEPTANCE_GATE_TIMEOUT=1200                    (optional, seconds)

The verdict is the one ``kehrnel.engine.core.acceptance.report.gate`` gives:
``partial`` and ``unsupported`` are findings, never gate failures; ``blocked``
required scenarios are reported as unverified evidence.
"""
from __future__ import annotations

import os
import time

import httpx
import pytest

from kehrnel.engine.core.acceptance import report as _report
from kehrnel.engine.core.acceptance.models import Run

URL = os.getenv("KEHRNEL_ACCEPTANCE_GATE_URL")
pytestmark = pytest.mark.skipif(not URL, reason="KEHRNEL_ACCEPTANCE_GATE_URL names no running Kehrnel")


def _settings():
    env = os.getenv("KEHRNEL_ACCEPTANCE_GATE_ENV")
    slot = os.getenv("KEHRNEL_ACCEPTANCE_GATE_SLOT")
    store = os.getenv("KEHRNEL_ACCEPTANCE_GATE_DATA_STORE")
    if not (env and slot and store):
        pytest.skip("KEHRNEL_ACCEPTANCE_GATE_ENV, _SLOT and _DATA_STORE are required")
    return env, slot, store, os.getenv("KEHRNEL_ACCEPTANCE_GATE_SUITE", "openehr.rest-aql"), float(os.getenv("KEHRNEL_ACCEPTANCE_GATE_TIMEOUT", "1200"))


def test_required_scenarios_of_the_suite_pass_on_the_live_runtime():
    env, slot, store, suite_id, timeout = _settings()
    headers = {"x-kehrnel-env": env}
    api_key = os.getenv("KEHRNEL_ACCEPTANCE_GATE_API_KEY")
    if api_key:
        headers["x-api-key"] = api_key
    prefix = f"{URL.rstrip('/')}/environments/{env}/activations/{slot}/acceptance"
    with httpx.Client(timeout=120.0, headers=headers) as client:
        planned = client.post(f"{prefix}/plan", json={"suite_id": suite_id, "data_store": store})
        assert planned.status_code == 200, planned.text
        started = client.post(f"{prefix}/runs", json={"plan_id": planned.json()["plan"]["plan_id"]})
        assert started.status_code == 202, started.text
        run_id = started.json()["run"]["run_id"]
        deadline = time.monotonic() + timeout
        run = started.json()["run"]
        while run.get("status") in ("queued", "running"):
            assert time.monotonic() < deadline, f"run {run_id} did not finish within {timeout:.0f}s"
            time.sleep(5)
            run = client.get(f"{prefix}/runs/{run_id}").json()["run"]
        report = client.get(f"{prefix}/runs/{run_id}/report", params={"format": "markdown"})
        assert report.status_code == 200
    verdict = _report.gate(Run.model_validate(run))
    detail = "\n".join(f"- {o['id']}: {o.get('message')}" for o in run["outcomes"] if o["id"] in verdict["required_failed"])
    assert verdict["ok"], f"run {run_id} ({run.get('status')}): required scenarios failed:\n{detail}\n\n{report.json()['content']}"
    assert not verdict["required_unverified"], f"required scenarios never ran: {verdict['required_unverified']}"
