from __future__ import annotations

import json
from copy import deepcopy

import pytest

from kehrnel.engine.core.types import StrategyContext
from kehrnel.engine.strategies.openehr.rps_dual.query.transformers.search_pipeline_builder import (
    SearchPipelineBuilder,
)
from kehrnel.engine.strategies.openehr.rps_dual.strategy import MANIFEST, RPSDualStrategy


def _walk(value):
    """Inspect semantic expressions without fixing unrelated stage positions."""
    if isinstance(value, dict):
        yield value
        for child in value.values():
            yield from _walk(child)
    elif isinstance(value, list):
        for child in value:
            yield from _walk(child)

def _has(value, expected):
    return any(all(node.get(k) == v for k, v in expected.items()) for node in _walk(value))


def _first_node_filter(expr: dict) -> dict:
    return expr["$let"]["vars"]["node"]["$first"]["$filter"]


def _first_stage(pipeline: list[dict], stage_name: str) -> dict:
    return next(stage[stage_name] for stage in pipeline if stage_name in stage)


class _FakeCollection:
    def __init__(self, docs=None):
        self.docs = docs or {}

    async def find_one(self, flt=None, projection=None):
        if flt and "_id" in flt:
            return self.docs.get(flt["_id"])
        return next(iter(self.docs.values())) if self.docs else None

    def find(self, flt=None):
        class _Cursor:
            def __init__(self, docs):
                self._docs = docs

            def limit(self, _n):
                return self

            async def to_list(self, length=None):
                return self._docs[:length] if length is not None else self._docs

        docs = list(self.docs.values())
        return _Cursor(docs)


class _FakeDb(dict):
    def __getitem__(self, name):
        return super().__getitem__(name)


class _FakeStorage:
    def __init__(self, db):
        self.db = db

    async def find_one(self, collection, flt):
        return await self.db[collection].find_one(flt)


def test_search_pipeline_builder_uses_literal_regex_end_anchor_in_dynamic_fanout_regex():
    builder = object.__new__(SearchPipelineBuilder)
    builder.search_config = {"separator": ":"}

    regex_expr = builder._build_fanout_regex_expr("$__fanout_paths.a", ["1", "2"])

    assert regex_expr["$concat"] == ["^", "2:1", ":", "$__fanout_paths.a", {"$literal": "$"}]


def test_search_pipeline_builder_wraps_sn_child_predicates_for_atlas_embedded_documents():
    builder = object.__new__(SearchPipelineBuilder)
    builder.search_config = {"composition_array": "sn"}

    wrapped = builder._wrap_search_node_predicates_in_embedded_documents(
        {
            "compound": {
                "must": [
                    {"equals": {"path": "template", "value": "air_adverse_reaction_record_v1"}},
                    {
                        "compound": {
                            "mustNot": [
                                {
                                    "equals": {
                                        "path": "sn.data.v.df.cs",
                                        "value": "ar2/data[at0001]/items[at0002]/value/defining_code/code_string",
                                    }
                                }
                            ]
                        }
                    },
                ]
            }
        }
    )

    must = wrapped["compound"]["must"]
    assert must[0] == {"equals": {"path": "template", "value": "air_adverse_reaction_record_v1"}}
    assert must[1]["compound"]["mustNot"][0] == {
        "embeddedDocument": {
            "path": "sn",
            "operator": {
                "equals": {
                    "path": "sn.data.v.df.cs",
                    "value": "ar2/data[at0001]/items[at0002]/value/defining_code/code_string",
                }
            },
        }
    }


@pytest.mark.asyncio
async def test_compile_query_rejects_unbound_sibling_path_comparison():
    db = _FakeDb(
        {
            "_codes": _FakeCollection(
                {
                    "ar_code": {
                        "_id": "ar_code",
                        "at": {
                            "at0001": "-1",
                            "at0002": "-2",
                        },
                        "openEHR-EHR-COMPOSITION": {
                            "encounter": {
                                "v1": "24",
                            }
                        },
                        "openEHR-EHR-EVALUATION": {
                            "adverse_reaction_risk": {
                                "v2": "33",
                            }
                        },
                    }
                }
            ),
            "_shortcuts": _FakeCollection(
                {
                    "shortcuts": {
                        "_id": "shortcuts",
                        "items": {
                            "data": "data",
                            "items": "i",
                            "value": "v",
                            "defining_code": "df",
                            "code_string": "cs",
                            "archetype_details": "ad",
                            "template_id": "ti",
                        },
                    }
                }
            ),
            "compositions_rps": _FakeCollection({}),
            "compositions_search": _FakeCollection({}),
        }
    )

    ctx = StrategyContext(
        environment_id="env-path-to-path",
        config=MANIFEST.default_config,
        adapters={"storage": _FakeStorage(db)},
        manifest=MANIFEST.model_copy(deep=True),
        meta={},
    )
    strategy = RPSDualStrategy()
    raw_aql = """
    SELECT
        c/uid/value AS compositionId
    FROM
        EHR e
            CONTAINS COMPOSITION c[openEHR-EHR-COMPOSITION.encounter.v1]
                CONTAINS (
                    EVALUATION ar[openEHR-EHR-EVALUATION.adverse_reaction_risk.v2]
                    AND EVALUATION ar2[openEHR-EHR-EVALUATION.adverse_reaction_risk.v2]
                )
    WHERE
        ar/data[at0001]/items[at0002]/value/defining_code/code_string
        != ar2/data[at0001]/items[at0002]/value/defining_code/code_string
    """

    with pytest.raises(NotImplementedError, match="Branched CONTAINS"):
        await strategy.compile_query(ctx, "openEHR", {"raw_aql": raw_aql})


@pytest.mark.asyncio
async def test_compile_query_rejects_branched_adverse_reaction_query():
    db = _FakeDb(
        {
            "_codes": _FakeCollection(
                {
                    "ar_code": {
                        "_id": "ar_code",
                        "at": {
                            "at0001": "-1",
                            "at0002": "-2",
                        },
                        "openEHR-EHR-COMPOSITION": {
                            "encounter": {
                                "v1": "24",
                            }
                        },
                        "openEHR-EHR-EVALUATION": {
                            "adverse_reaction_risk": {
                                "v2": "33",
                            }
                        },
                        "openEHR-EHR-CLUSTER": {
                            "adverse_reaction_event": {
                                "v1": "31",
                            }
                        },
                    }
                }
            ),
            "_shortcuts": _FakeCollection(
                {
                    "shortcuts": {
                        "_id": "shortcuts",
                        "items": {
                            "uid": "uid",
                            "context": "cx",
                            "start_time": "st",
                            "value": "v",
                            "data": "data",
                            "items": "i",
                            "defining_code": "df",
                            "code_string": "cs",
                            "archetype_details": "ad",
                            "template_id": "ti",
                        },
                    }
                }
            ),
            "compositions_rps": _FakeCollection({}),
            "compositions_search": _FakeCollection({}),
        }
    )

    ctx = StrategyContext(
        environment_id="env-distinct-path-to-path",
        config=MANIFEST.default_config,
        adapters={"storage": _FakeStorage(db)},
        manifest=MANIFEST.model_copy(deep=True),
        meta={},
    )
    strategy = RPSDualStrategy()
    raw_aql = """
    SELECT DISTINCT
        c/uid/value AS composition_uid,
        e/ehr_id/value AS ehr_id,
        c/context/start_time/value AS creation_date,
        ar/data[at0001]/items[at0002]/value/value AS substance_name,
        ar/data[at0001]/items[at0002]/value/defining_code/code_string AS substance_code,
        ar/data[at0001]/items[openEHR-EHR-CLUSTER.adverse_reaction_event.v1]/items[at0001]/value/value AS specific_substance_name,
        ar/data[at0001]/items[openEHR-EHR-CLUSTER.adverse_reaction_event.v1]/items[at0001]/value/defining_code/code_string AS specific_substance_code
    FROM EHR e
        CONTAINS VERSION v
        CONTAINS COMPOSITION c[openEHR-EHR-COMPOSITION.encounter.v1]
        CONTAINS (
            EVALUATION ar[openEHR-EHR-EVALUATION.adverse_reaction_risk.v2]
            AND
            EVALUATION ar2[openEHR-EHR-EVALUATION.adverse_reaction_risk.v2]
        )
    WHERE
        c/archetype_details/template_id/value = 'air_adverse_reaction_record_v1'
        AND ar/data[at0001]/items[at0002]/value/defining_code/code_string
            != ar2/data[at0001]/items[at0002]/value/defining_code/code_string
    """

    with pytest.raises(NotImplementedError, match="Branched CONTAINS"):
        await strategy.compile_query(ctx, "openEHR", {"raw_aql": raw_aql})


@pytest.mark.asyncio
async def test_compile_query_raw_aql_prefers_match_pipeline_for_linear_nested_contains():
    db = _FakeDb(
        {
            "_codes": _FakeCollection(
                {
                    "ar_code": {
                        "_id": "ar_code",
                        "openEHR-EHR-COMPOSITION": {
                            "encounter": {
                                "v1": "24",
                            }
                        },
                        "openEHR-EHR-SECTION": {
                            "adverse_reaction_list": {
                                "v0": "30",
                            }
                        },
                        "openEHR-EHR-EVALUATION": {
                            "adverse_reaction_risk": {
                                "v2": "33",
                            }
                        },
                        "openEHR-EHR-CLUSTER": {
                            "adverse_reaction_event": {
                                "v1": "31",
                            }
                        },
                    }
                }
            ),
            "_shortcuts": _FakeCollection(
                {
                    "shortcuts": {
                        "_id": "shortcuts",
                        "items": {
                            "uid": "uid",
                            "value": "v",
                            "archetype_details": "ad",
                            "template_id": "ti",
                            "commit_audit": "ca",
                            "time_committed": "tc",
                        },
                    }
                }
            ),
            "compositions_rps": _FakeCollection({}),
            "compositions_search": _FakeCollection({}),
        }
    )

    ctx = StrategyContext(
        environment_id="env-1",
        config=MANIFEST.default_config,
        adapters={"storage": _FakeStorage(db)},
        manifest=MANIFEST.model_copy(deep=True),
        meta={},
    )
    strategy = RPSDualStrategy()
    raw_aql = """
    SELECT
        c/uid/value AS compositionId
    FROM
        EHR e
            CONTAINS VERSION v
                CONTAINS COMPOSITION c[openEHR-EHR-COMPOSITION.encounter.v1]
                    CONTAINS SECTION s[openEHR-EHR-SECTION.adverse_reaction_list.v0]
                        CONTAINS EVALUATION ar[openEHR-EHR-EVALUATION.adverse_reaction_risk.v2]
                            CONTAINS CLUSTER ev[openEHR-EHR-CLUSTER.adverse_reaction_event.v1]
    WHERE
        c/archetype_details/template_id/value = 'air_adverse_reaction_record_v1'
        AND v/commit_audit/time_committed/value >= '2020-04-23T10:17:17.297Z'
        AND v/commit_audit/time_committed/value < '2026-04-23T10:17:17.299Z'
    ORDER BY
        v/commit_audit/time_committed/value,
        c/uid/value
    """

    plan = await strategy.compile_query(
        ctx,
        "openEHR",
        {
            "raw_aql": raw_aql,
            "debug": True,
        },
    )

    assert plan.engine == "mongo_pipeline"
    assert plan.plan["collection"] == "compositions_rps"
    assert plan.explain["builder"]["chosen"] == "pipeline_builder"
    assert plan.explain["builder"]["reason"] == "scope_cross_patient_match_friendly"

    match_stage = plan.plan["pipeline"][0]["$match"]
    assert _has(match_stage, {"tid": "air_adverse_reaction_record_v1"})
    assert _has(match_stage, {"data.ani": "31"})
    assert _has(match_stage, {"$regex": "^31(?::[^:]+)*:33(?::[^:]+)*:30(?::[^:]+)*:24$"})


@pytest.mark.asyncio
async def test_compile_query_raw_aql_adds_row_fanout_for_deepest_selected_alias():
    db = _FakeDb(
        {
            "_codes": _FakeCollection(
                {
                    "ar_code": {
                        "_id": "ar_code",
                        "at": {
                            "at0001": "-1",
                            "at0002": "-2",
                            "at0006": "-6",
                        },
                        "openEHR-EHR-COMPOSITION": {
                            "encounter": {
                                "v1": "24",
                            }
                        },
                        "openEHR-EHR-SECTION": {
                            "adverse_reaction_list": {
                                "v0": "30",
                            }
                        },
                        "openEHR-EHR-EVALUATION": {
                            "adverse_reaction_risk": {
                                "v2": "33",
                            }
                        },
                        "openEHR-EHR-CLUSTER": {
                            "adverse_reaction_event": {
                                "v1": "31",
                            }
                        },
                    }
                }
            ),
            "_shortcuts": _FakeCollection(
                {
                    "shortcuts": {
                        "_id": "shortcuts",
                        "items": {
                            "uid": "uid",
                            "value": "v",
                            "data": "data",
                            "items": "i",
                            "archetype_details": "ad",
                            "template_id": "ti",
                        },
                    }
                }
            ),
            "compositions_rps": _FakeCollection({}),
            "compositions_search": _FakeCollection({}),
        }
    )

    ctx = StrategyContext(
        environment_id="env-1",
        config=MANIFEST.default_config,
        adapters={"storage": _FakeStorage(db)},
        manifest=MANIFEST.model_copy(deep=True),
        meta={},
    )
    strategy = RPSDualStrategy()
    raw_aql = """
    SELECT
        c/uid/value AS compositionId,
        ar/data[at0001]/items[at0002]/value/value AS Substance,
        ev/items[at0006]/value/value AS Manifestacio
    FROM
        EHR e
            CONTAINS VERSION v
                CONTAINS COMPOSITION c[openEHR-EHR-COMPOSITION.encounter.v1]
                    CONTAINS SECTION s[openEHR-EHR-SECTION.adverse_reaction_list.v0]
                        CONTAINS EVALUATION ar[openEHR-EHR-EVALUATION.adverse_reaction_risk.v2]
                            CONTAINS CLUSTER ev[openEHR-EHR-CLUSTER.adverse_reaction_event.v1]
    WHERE
        c/archetype_details/template_id/value = 'air_adverse_reaction_record_v1'
    """

    plan = await strategy.compile_query(
        ctx,
        "openEHR",
        {
            "raw_aql": raw_aql,
            "debug": True,
        },
    )

    pipeline = plan.plan["pipeline"]
    assert _has(pipeline, {"$unwind": "$__fanout_nodes"})
    assert _has(pipeline, {"regex": "^31(?::[^:]+)*:33(?::[^:]+)*:30(?::[^:]+)*:24$"})
    limit_index = next(i for i, stage in enumerate(pipeline) if "$limit" in stage)
    unwind_index = next(i for i, stage in enumerate(pipeline) if "$unwind" in stage)
    assert unwind_index < limit_index
    assert pipeline[limit_index] == {"$limit": 100}
    project = _first_stage(pipeline, "$project")
    assert project["compositionId"] == "$comp_id"
    for field, alias in [("Substance", "ar"), ("Manifestacio", "ev")]:
        expression = json.dumps(project[field])
        assert f"$__fanout_paths.{alias}" in expression
        assert f"$__fanout_instances.{alias}" in expression
        assert "$replaceAll" in expression  # runtime ancestry is regex-escaped


@pytest.mark.asyncio
async def test_compile_query_raw_aql_projection_cache_reuses_repeated_sources():
    db = _FakeDb(
        {
            "_codes": _FakeCollection(
                {
                    "ar_code": {
                        "_id": "ar_code",
                        "at": {
                            "at0001": "-1",
                            "at0002": "-2",
                        },
                        "openEHR-EHR-COMPOSITION": {
                            "encounter": {
                                "v1": "24",
                            }
                        },
                        "openEHR-EHR-SECTION": {
                            "adverse_reaction_list": {
                                "v0": "30",
                            }
                        },
                        "openEHR-EHR-EVALUATION": {
                            "adverse_reaction_risk": {
                                "v2": "33",
                            }
                        },
                    }
                }
            ),
            "_shortcuts": _FakeCollection(
                {
                    "shortcuts": {
                        "_id": "shortcuts",
                        "items": {
                            "uid": "uid",
                            "value": "v",
                            "defining_code": "df",
                            "code_string": "cs",
                            "terminology_id": "ti",
                            "data": "data",
                            "items": "i",
                            "archetype_details": "ad",
                            "template_id": "ti",
                        },
                    }
                }
            ),
            "compositions_rps": _FakeCollection({}),
            "compositions_search": _FakeCollection({}),
        }
    )

    ctx = StrategyContext(
        environment_id="env-cache",
        config=MANIFEST.default_config,
        adapters={"storage": _FakeStorage(db)},
        manifest=MANIFEST.model_copy(deep=True),
        meta={},
    )
    strategy = RPSDualStrategy()

    low_reuse_aql = """
    SELECT
        ar/data[at0001]/items[at0002]/value/defining_code/code_string AS SubstanceCode,
        ar/data[at0001]/items[at0002]/value/value AS SubstanceValue
    FROM
        EHR e
            CONTAINS VERSION v
                CONTAINS COMPOSITION c[openEHR-EHR-COMPOSITION.encounter.v1]
                    CONTAINS SECTION s[openEHR-EHR-SECTION.adverse_reaction_list.v0]
                        CONTAINS EVALUATION ar[openEHR-EHR-EVALUATION.adverse_reaction_risk.v2]
    WHERE
        c/archetype_details/template_id/value = 'air_adverse_reaction_record_v1'
    """

    low_reuse_plan = await strategy.compile_query(
        ctx,
        "openEHR",
        {
            "raw_aql": low_reuse_aql,
            "debug": True,
        },
    )

    low_cache_stage = next(
        stage["$addFields"]
        for stage in low_reuse_plan.plan["pipeline"]
        if "__projection_cache" in stage.get("$addFields", {})
    )
    assert "__nodes_by_path" not in json.dumps(low_cache_stage)
    assert "$__fanout_instances.ar" in json.dumps(low_cache_stage)

    low_project_stage = next(stage["$project"] for stage in low_reuse_plan.plan["pipeline"] if "$project" in stage)
    assert low_project_stage["SubstanceCode"].startswith("$__projection_cache.c0.")
    assert low_project_stage["SubstanceValue"].startswith("$__projection_cache.c0.")

    high_reuse_aql = """
    SELECT
        ar/data[at0001]/items[at0002]/value/defining_code/code_string AS SubstanceCode,
        ar/data[at0001]/items[at0002]/value/value AS SubstanceValue,
        ar/data[at0001]/items[at0002]/value/defining_code/terminology_id/value AS SubstanceTerminology
    FROM
        EHR e
            CONTAINS VERSION v
                CONTAINS COMPOSITION c[openEHR-EHR-COMPOSITION.encounter.v1]
                    CONTAINS SECTION s[openEHR-EHR-SECTION.adverse_reaction_list.v0]
                        CONTAINS EVALUATION ar[openEHR-EHR-EVALUATION.adverse_reaction_risk.v2]
    WHERE
        c/archetype_details/template_id/value = 'air_adverse_reaction_record_v1'
    """

    high_reuse_plan = await strategy.compile_query(
        ctx,
        "openEHR",
        {
            "raw_aql": high_reuse_aql,
            "debug": True,
        },
    )

    cache_stage = next(
        stage["$addFields"]
        for stage in high_reuse_plan.plan["pipeline"]
        if "__projection_cache" in stage.get("$addFields", {})
    )
    assert "$__fanout_instances.ar" in json.dumps(cache_stage)

    project_stage = next(stage["$project"] for stage in high_reuse_plan.plan["pipeline"] if "$project" in stage)
    assert project_stage["SubstanceCode"].startswith("$__projection_cache.c0.")
    assert project_stage["SubstanceValue"].startswith("$__projection_cache.c0.")
    assert project_stage["SubstanceTerminology"].startswith("$__projection_cache.c0.")


@pytest.mark.asyncio
async def test_compile_query_exact_cohort_keeps_row_fanout_for_selected_leaf_alias():
    db = _FakeDb(
        {
            "_codes": _FakeCollection(
                {
                    "ar_code": {
                        "_id": "ar_code",
                        "at": {
                            "at0001": "-1",
                            "at0002": "-2",
                            "at0006": "-6",
                        },
                        "openEHR-EHR-COMPOSITION": {
                            "encounter": {
                                "v1": "24",
                            }
                        },
                        "openEHR-EHR-SECTION": {
                            "adverse_reaction_list": {
                                "v0": "30",
                            }
                        },
                        "openEHR-EHR-EVALUATION": {
                            "adverse_reaction_risk": {
                                "v2": "33",
                            }
                        },
                        "openEHR-EHR-CLUSTER": {
                            "adverse_reaction_event": {
                                "v1": "31",
                            }
                        },
                    }
                }
            ),
            "_shortcuts": _FakeCollection(
                {
                    "shortcuts": {
                        "_id": "shortcuts",
                        "items": {
                            "uid": "uid",
                            "value": "v",
                            "data": "data",
                            "items": "i",
                            "archetype_details": "ad",
                            "template_id": "ti",
                        },
                    }
                }
            ),
            "compositions_rps": _FakeCollection({}),
            "compositions_search": _FakeCollection({}),
        }
    )

    ctx = StrategyContext(
        environment_id="env-1",
        config=MANIFEST.default_config,
        adapters={"storage": _FakeStorage(db)},
        manifest=MANIFEST.model_copy(deep=True),
        meta={},
    )
    strategy = RPSDualStrategy()
    raw_aql = """
    SELECT
        c/uid/value AS compositionId,
        ar/data[at0001]/items[at0002]/value/value AS Substance,
        ev/items[at0006]/value/value AS Manifestacio
    FROM
        EHR e
            CONTAINS VERSION v
                CONTAINS COMPOSITION c[openEHR-EHR-COMPOSITION.encounter.v1]
                    CONTAINS SECTION s[openEHR-EHR-SECTION.adverse_reaction_list.v0]
                        CONTAINS EVALUATION ar[openEHR-EHR-EVALUATION.adverse_reaction_risk.v2]
                            CONTAINS CLUSTER ev[openEHR-EHR-CLUSTER.adverse_reaction_event.v1]
    WHERE
        c/archetype_details/template_id/value = 'air_adverse_reaction_record_v1'
        AND ev/items[at0006]/value/value = 'Rash'
    """

    plan = await strategy.compile_query(
        ctx,
        "openEHR",
        {
            "raw_aql": raw_aql,
            "debug": True,
        },
    )

    pipeline = plan.plan["pipeline"]
    assert plan.engine == "mongo_pipeline"
    assert _has(pipeline, {"$unwind": "$__fanout_nodes"})
    assert _has(pipeline, {"regex": "^31(?::[^:]+)*:33(?::[^:]+)*:30(?::[^:]+)*:24$"})
    limit_index = next(i for i, stage in enumerate(pipeline) if "$limit" in stage)
    unwind_index = next(i for i, stage in enumerate(pipeline) if "$unwind" in stage)
    assert unwind_index < limit_index
    assert pipeline[limit_index] == {"$limit": 100}


@pytest.mark.asyncio
async def test_compile_query_raw_aql_adds_exact_row_match_for_descendant_where_on_match_pipeline():
    db = _FakeDb(
        {
            "_codes": _FakeCollection(
                {
                    "ar_code": {
                        "_id": "ar_code",
                        "at": {
                            "at0001": "-1",
                            "at0002": "-2",
                            "at0006": "-6",
                        },
                        "openEHR-EHR-COMPOSITION": {
                            "encounter": {
                                "v1": "24",
                            }
                        },
                        "openEHR-EHR-SECTION": {
                            "adverse_reaction_list": {
                                "v0": "30",
                            }
                        },
                        "openEHR-EHR-EVALUATION": {
                            "adverse_reaction_risk": {
                                "v2": "33",
                            }
                        },
                        "openEHR-EHR-CLUSTER": {
                            "adverse_reaction_event": {
                                "v1": "31",
                            }
                        },
                    }
                }
            ),
            "_shortcuts": _FakeCollection(
                {
                    "shortcuts": {
                        "_id": "shortcuts",
                        "items": {
                            "uid": "uid",
                            "value": "v",
                            "data": "data",
                            "items": "i",
                            "ehr_id": "ehr_id",
                            "archetype_details": "ad",
                            "template_id": "ti",
                        },
                    }
                }
            ),
            "compositions_rps": _FakeCollection({}),
            "compositions_search": _FakeCollection({}),
        }
    )

    ctx = StrategyContext(
        environment_id="env-1",
        config=MANIFEST.default_config,
        adapters={"storage": _FakeStorage(db)},
        manifest=MANIFEST.model_copy(deep=True),
        meta={},
    )
    strategy = RPSDualStrategy()
    raw_aql = """
    SELECT
        c/uid/value AS compositionId,
        ar/data[at0001]/items[at0002]/value/value AS Substance
    FROM
        EHR e
            CONTAINS VERSION v
                CONTAINS COMPOSITION c[openEHR-EHR-COMPOSITION.encounter.v1]
                    CONTAINS SECTION s[openEHR-EHR-SECTION.adverse_reaction_list.v0]
                        CONTAINS EVALUATION ar[openEHR-EHR-EVALUATION.adverse_reaction_risk.v2]
                            CONTAINS CLUSTER ev[openEHR-EHR-CLUSTER.adverse_reaction_event.v1]
    WHERE
        e/ehr_id/value = 'ehr-1'
        AND c/archetype_details/template_id/value = 'air_adverse_reaction_record_v1'
        AND ev/items[at0006]/value/value = 'Rash'
    """

    plan = await strategy.compile_query(
        ctx,
        "openEHR",
        {
            "raw_aql": raw_aql,
            "debug": True,
        },
    )

    pipeline = plan.plan["pipeline"]
    assert "__fanout_instances" in pipeline[3]["$addFields"]
    assert "$let" in pipeline[3]["$addFields"]["__fanout_instances"]["ar"]

    row_match_stage = pipeline[4]["$match"]["$expr"]["$and"][1]["$and"][1]
    correlation_expr = row_match_stage["$gt"][0]["$size"]["$filter"]["cond"]["$and"][1]["$and"]
    assert correlation_expr[0]["$eq"][1] == "$__fanout_paths.ev"
    assert correlation_expr[1]["$eq"][1] == "$__fanout_instances.ev"


@pytest.mark.asyncio
async def test_compile_query_exact_cohort_checks_predicates_after_binding():
    db = _FakeDb(
        {
            "_codes": _FakeCollection(
                {
                    "ar_code": {
                        "_id": "ar_code",
                        "at": {
                            "at0001": "-1",
                            "at0002": "-2",
                            "at0006": "-6",
                        },
                        "openEHR-EHR-COMPOSITION": {
                            "encounter": {
                                "v1": "24",
                            }
                        },
                        "openEHR-EHR-SECTION": {
                            "adverse_reaction_list": {
                                "v0": "30",
                            }
                        },
                        "openEHR-EHR-EVALUATION": {
                            "adverse_reaction_risk": {
                                "v2": "33",
                            }
                        },
                        "openEHR-EHR-CLUSTER": {
                            "adverse_reaction_event": {
                                "v1": "31",
                            }
                        },
                    }
                }
            ),
            "_shortcuts": _FakeCollection(
                {
                    "shortcuts": {
                        "_id": "shortcuts",
                        "items": {
                            "uid": "uid",
                            "value": "v",
                            "data": "data",
                            "items": "i",
                            "archetype_details": "ad",
                            "template_id": "ti",
                        },
                    }
                }
            ),
            "compositions_rps": _FakeCollection({}),
            "compositions_search": _FakeCollection({}),
        }
    )

    ctx = StrategyContext(
        environment_id="env-1",
        config=MANIFEST.default_config,
        adapters={"storage": _FakeStorage(db)},
        manifest=MANIFEST.model_copy(deep=True),
        meta={},
    )
    strategy = RPSDualStrategy()
    raw_aql = """
    SELECT
        c/uid/value AS compositionId,
        ar/data[at0001]/items[at0002]/value/value AS Substance
    FROM
        EHR e
            CONTAINS VERSION v
                CONTAINS COMPOSITION c[openEHR-EHR-COMPOSITION.encounter.v1]
                    CONTAINS SECTION s[openEHR-EHR-SECTION.adverse_reaction_list.v0]
                        CONTAINS EVALUATION ar[openEHR-EHR-EVALUATION.adverse_reaction_risk.v2]
                            CONTAINS CLUSTER ev[openEHR-EHR-CLUSTER.adverse_reaction_event.v1]
    WHERE
        c/archetype_details/template_id/value = 'air_adverse_reaction_record_v1'
        AND ev/items[at0006]/value/value = 'Rash'
    """

    plan = await strategy.compile_query(
        ctx,
        "openEHR",
        {
            "raw_aql": raw_aql,
            "debug": True,
        },
    )

    pipeline = plan.plan["pipeline"]
    unwind = next(i for i, stage in enumerate(pipeline) if "$unwind" in stage)
    exact = next(i for i, stage in enumerate(pipeline) if "$expr" in stage.get("$match", {}))
    assert unwind < exact
    assert "$__fanout_instances.ev" in json.dumps(pipeline[exact])
    assert "$__fanout_paths.ev" in json.dumps(pipeline[exact])


@pytest.mark.asyncio
async def test_compile_query_raw_aql_supports_not_contains_for_linear_archetype_chain():
    db = _FakeDb(
        {
            "_codes": _FakeCollection(
                {
                    "ar_code": {
                        "_id": "ar_code",
                        "openEHR-EHR-COMPOSITION": {
                            "report-result": {
                                "v1": "24",
                            }
                        },
                        "openEHR-EHR-ACTION": {
                            "procedure": {
                                "v1": "50",
                            }
                        },
                    }
                }
            ),
            "_shortcuts": _FakeCollection(
                {
                    "shortcuts": {
                        "_id": "shortcuts",
                        "items": {
                            "uid": "uid",
                            "value": "v",
                            "archetype_details": "ad",
                            "template_id": "ti",
                        },
                    }
                }
            ),
            "compositions_rps": _FakeCollection({}),
            "compositions_search": _FakeCollection({}),
        }
    )

    ctx = StrategyContext(
        environment_id="env-1",
        config=MANIFEST.default_config,
        adapters={"storage": _FakeStorage(db)},
        manifest=MANIFEST.model_copy(deep=True),
        meta={},
    )
    strategy = RPSDualStrategy()
    raw_aql = """
    SELECT
        c/uid/value AS compositionId
    FROM
        EHR e
            CONTAINS COMPOSITION c[openEHR-EHR-COMPOSITION.report-result.v1]
                NOT CONTAINS ACTION a[openEHR-EHR-ACTION.procedure.v1]
    WHERE
        c/archetype_details/template_id/value = 'sample_laboratory_v0.4'
    ORDER BY
        c/uid/value
    """

    plan = await strategy.compile_query(
        ctx,
        "openEHR",
        {
            "raw_aql": raw_aql,
            "debug": True,
        },
    )

    assert plan.engine == "mongo_pipeline"
    assert plan.plan["collection"] == "compositions_rps"
    assert plan.explain["builder"]["chosen"] == "pipeline_builder"
    assert plan.explain["builder"]["reason"] == "scope_cross_patient_match_friendly"

    match_stage = plan.plan["pipeline"][0]["$match"]
    assert match_stage == {
        "$and": [
            {"tid": "sample_laboratory_v0.4"},
            {
                "cn": {
                    "$not": {
                        "$elemMatch": {
                            "p": {"$regex": "^50(?::[^:]+)*:24$"},
                            "data.ani": "50",
                        }
                    }
                }
            },
        ]
    }


@pytest.mark.asyncio
async def test_compile_query_raw_aql_supports_not_contains_with_unconstrained_composition_parent():
    db = _FakeDb(
        {
            "_codes": _FakeCollection(
                {
                    "ar_code": {
                        "_id": "ar_code",
                        "openEHR-EHR-OBSERVATION": {
                            "laboratory_test_result": {
                                "v1": "33",
                            }
                        },
                    }
                }
            ),
            "_shortcuts": _FakeCollection(
                {
                    "shortcuts": {
                        "_id": "shortcuts",
                        "items": {
                            "uid": "uid",
                            "value": "v",
                            "archetype_details": "ad",
                            "template_id": "ti",
                        },
                    }
                }
            ),
            "compositions_rps": _FakeCollection({}),
            "compositions_search": _FakeCollection({}),
        }
    )

    ctx = StrategyContext(
        environment_id="env-1",
        config=MANIFEST.default_config,
        adapters={"storage": _FakeStorage(db)},
        manifest=MANIFEST.model_copy(deep=True),
        meta={},
    )
    strategy = RPSDualStrategy()
    raw_aql = """
    SELECT
        c/uid/value AS compositionId
    FROM
        EHR e
            CONTAINS COMPOSITION c
                NOT CONTAINS OBSERVATION o[openEHR-EHR-OBSERVATION.laboratory_test_result.v1]
    WHERE
        c/archetype_details/template_id/value = 'sample_laboratory_v0.4'
    ORDER BY
        c/uid/value
    """

    plan = await strategy.compile_query(
        ctx,
        "openEHR",
        {
            "raw_aql": raw_aql,
            "debug": True,
        },
    )

    assert plan.plan["pipeline"][0]["$match"] == {
        "$and": [
            {"tid": "sample_laboratory_v0.4"},
            {
                "cn": {
                    "$not": {
                        "$elemMatch": {
                            "p": {"$regex": "^33(?::[^:]+)*$"},
                            "data.ani": "33",
                        }
                    }
                }
            },
        ]
    }
