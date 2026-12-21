"""code:below / code:above on SNOMED CT codes via terminology routing."""

from __future__ import annotations

import asyncio

import pytest

from kehrnel.api.domains.fhir.hierarchy_search import MAX_HIERARCHY_CODES, expand_hierarchy_modifiers
from kehrnel.engine.core.errors import KehrnelError
from kehrnel.engine.strategies.snomedct.mongodb.strategy import _simple_ancestor_focus_pipeline

SCT = "http://snomed.info/sct"


class FakeRuntime:
    def __init__(self, concepts):
        self.concepts = concepts
        self.calls = []

    async def dispatch(self, env_id, kind, payload):
        self.calls.append(payload["payload"]["expression"])
        offset = payload["payload"].get("offset", 0)
        limit = payload["payload"]["limit"]
        page = self.concepts[offset: offset + limit]
        more = offset + limit < len(self.concepts)
        return {"concepts": [{"conceptId": c} for c in page], "page": {"hasMore": more, "nextOffset": offset + limit if more else None}}


def run(coro):
    return asyncio.get_event_loop().run_until_complete(coro) if False else asyncio.run(coro)


def test_below_rewrites_to_token_or_over_descendants():
    rt = FakeRuntime(["73211009", "44054006", "46635009"])
    url, expansions = run(expand_hierarchy_modifiers(rt, "e", f"Condition?code:below={SCT}|73211009&_count=5"))
    assert rt.calls == ["<< 73211009"]
    assert url == f"Condition?code={SCT}|73211009,{SCT}|44054006,{SCT}|46635009&_count=5"
    assert expansions[0]["modifier"] == "below" and expansions[0]["concepts"] == 3


def test_above_uses_ancestor_ecl_and_other_params_untouched():
    rt = FakeRuntime(["44054006", "73211009"])
    url, _ = run(expand_hierarchy_modifiers(rt, "e", f"Condition?subject=Patient/1&code:above={SCT}|44054006"))
    assert rt.calls == [">> 44054006"]
    assert url.startswith("Condition?subject=Patient/1&code=")


def test_no_modifier_is_a_no_op():
    rt = FakeRuntime([])
    assert run(expand_hierarchy_modifiers(rt, "e", "Condition?code=x|1")) == ("Condition?code=x|1", [])
    assert rt.calls == []


def test_non_snomed_value_is_refused():
    rt = FakeRuntime(["1"])
    with pytest.raises(KehrnelError) as exc:
        run(expand_hierarchy_modifiers(rt, "e", f"Condition?code:below={SCT}|73211009,http://loinc.org|1"))
    assert exc.value.code == "FHIR_MODIFIER_UNSUPPORTED"


def test_too_broad_expansion_is_refused_not_truncated():
    rt = FakeRuntime([str(i) for i in range(MAX_HIERARCHY_CODES + 5)])
    with pytest.raises(KehrnelError) as exc:
        run(expand_hierarchy_modifiers(rt, "e", f"Condition?code:below={SCT}|138875005"))
    assert exc.value.code == "FHIR_HIERARCHY_TOO_BROAD"


def test_snomed_ancestor_pipeline_keeps_release_for_lookup():
    pipeline = _simple_ancestor_focus_pipeline("snomed_concepts", "r1", {"type": "focus", "operator": ">>", "conceptId": "44054006"}, 10)
    project = next(stage["$project"] for stage in pipeline if "$project" in stage)
    assert project.get("releaseId") == 1, "the $lookup joins on releaseId; dropping it returns no ancestors"
