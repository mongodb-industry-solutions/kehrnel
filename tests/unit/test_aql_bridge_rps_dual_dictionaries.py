from types import SimpleNamespace

import pytest


def _conjuncts(node):
    result = {}
    for child in node.get("$and", []):
        for key, value in _conjuncts(child).items():
            if key in result and isinstance(value, dict) and isinstance(result[key], dict):
                result[key].update(value)
            else:
                result[key] = value
    result.update({key: value for key, value in node.items() if key != "$and"})
    return result

import kehrnel.api.domains.openehr.aql.service as aql_service
from kehrnel.engine.domains.openehr.aql.parser import AQLParser
from kehrnel.engine.strategies.openehr.rps_dual.query.transformers.ast_validator import ASTValidator


class _FakeCollection:
    def __init__(self, docs):
        self.docs = docs

    async def count_documents(self, _filter):
        return len(self.docs)

    async def find_one(self, flt=None, projection=None):
        if flt and "_id" in flt:
            return self.docs.get(flt["_id"])
        return next(iter(self.docs.values())) if self.docs else None


class _FakeDB(dict):
    def __getitem__(self, name):
        return super().__getitem__(name)


@pytest.mark.asyncio
async def test_request_aql_uses_pinned_store_path_separator(monkeypatch):
    async def _pinned_context(*_args, **_kwargs):
        return {
            "activation": SimpleNamespace(config={"paths": {"separator": "."}}),
            "config": {"paths": {"separator": ":"}},
            "synced": {
                "flat_collection": "compositions_rps",
                "search_collection": "compositions_search",
                "codes_collection": "_codes",
                "shortcuts_collection": "_shortcuts",
                "search_index_name": "search_nodes_index",
                "search_enabled": True,
            },
        }

    monkeypatch.setattr(aql_service, "resolve_active_openehr_context", _pinned_context)
    db = _FakeDB({
        "compositions_rps": _FakeCollection({"sample": {"cn": [{"p": "1:2", "data": {"ani": 1}}]}}),
        "_shortcuts": _FakeCollection({"shortcuts": {"_id": "shortcuts", "items": {}}}),
    })

    _, schema, search_schema, _, _ = await aql_service._resolve_transformer_inputs(db, request=object())

    assert schema["separator"] == ":"
    assert search_schema["separator"] == ":"


@pytest.mark.asyncio
@pytest.mark.parametrize("apply_shortcuts", [False, True])
async def test_query_metadata_respects_shortcut_storage_policy(monkeypatch, apply_shortcuts):
    from unittest.mock import AsyncMock

    config = {"transform": {"apply_shortcuts": apply_shortcuts}}
    context = {
        "activation": SimpleNamespace(config=config),
        "synced": {
            "flat_collection": "compositions_rps",
            "search_collection": "compositions_search",
            "codes_collection": "_codes",
            "shortcuts_collection": "_shortcuts",
            "search_enabled": False,
        },
    }
    monkeypatch.setattr(aql_service, "_detect_collection_format_for", AsyncMock(return_value="shortened"))
    load = AsyncMock(return_value={"context": "cx", "start_time": "st", "value": "v"})
    monkeypatch.setattr(aql_service, "_load_shortcut_map", load)
    inputs = await aql_service._resolve_transformer_inputs_uncached(
        object(), request=object(), context=context
    )
    assert inputs[3] == (load.return_value if apply_shortcuts else {})
    assert load.await_count == int(apply_shortcuts)


def test_aql_parser_preserves_quoted_literal_and_nested_version_alias():
    query = (
        "SELECT c/uid/value AS uid "
        "FROM EHR e CONTAINS VERSION v CONTAINS COMPOSITION "
        "c[openEHR-EHR-COMPOSITION.probs_base_composition.v0] "
        "WHERE c/archetype_details/template_id/value="
        "'PO_Pregnancy_onset_and mother_follow_up_v.0.16_FORMULARIS'"
    )

    ast = AQLParser(query).parse()

    assert ast["where"]["path"] == "c/archetype_details/template_id/value"
    assert ast["where"]["value"] == "PO_Pregnancy_onset_and mother_follow_up_v.0.16_FORMULARIS"
    assert ASTValidator.detect_key_aliases(ast) == ("e", "c")
    assert ASTValidator.detect_version_alias(ast) == "v"


def test_aql_parser_preserves_contains_name_predicate():
    query = (
        "SELECT c/uid/value AS uid "
        "FROM EHR e CONTAINS VERSION v CONTAINS COMPOSITION "
        "c[openEHR-EHR-COMPOSITION.probs_base_composition.v0] "
        "CONTAINS OBSERVATION o[openEHR-EHR-OBSERVATION.probs_base_observation.v0 "
        "and name/value='Nadó/Fetus 1-n'] "
        "CONTAINS CLUSTER cl[openEHR-EHR-CLUSTER.health_thread.v0] "
        "WHERE c/archetype_details/template_id/value="
        "'PO_Care_of_newborn_and_fetus_1-n_v0.13_FORMULARIS'"
    )

    ast = AQLParser(query).parse()

    assert "children" not in ast["contains"]
    assert ASTValidator.detect_key_aliases(ast) == ("e", "c")
    assert ASTValidator.detect_version_alias(ast) == "v"
    observation = ast["contains"]["contains"]["contains"]
    assert observation["rmType"] == "OBSERVATION"
    assert observation["predicate"] == {
        "operator": "AND", "conditions": {
            "0": {"path": "archetype_node_id", "operator": "=", "value": "openEHR-EHR-OBSERVATION.probs_base_observation.v0"},
            "1": {"path": "name/value", "operator": "=", "value": "Nadó/Fetus 1-n"},
        },
    }


@pytest.mark.asyncio
async def test_build_aql_pipeline_uses_request_scoped_codes_and_shortcuts(monkeypatch):
    ast = {
        "select": {
            "distinct": False,
            "columns": {
                "0": {
                    "value": {"type": "dataMatchPath", "path": "c/context/start_time/value"},
                    "alias": "StartTime",
                },
                "1": {
                    "value": {"type": "dataMatchPath", "path": "c/uid/value"},
                    "alias": "compositionId",
                },
                "2": {
                    "value": {
                        "type": "dataMatchPath",
                        "path": "v/commit_audit/time_committed/value",
                    },
                    "alias": "DataRegistre",
                },
            },
        },
        "from": {"rmType": "EHR", "alias": "e", "predicate": None},
        "contains": {
            "rmType": "VERSION",
            "alias": "v",
            "predicate": None,
            "contains": {
                "rmType": "COMPOSITION",
                "alias": "c",
                "predicate": {
                    "path": "archetype_node_id",
                    "operator": "=",
                    "value": "openEHR-EHR-COMPOSITION.probs_base_composition.v0",
                },
            },
        },
        "where": {
            "operator": "AND",
            "conditions": {
                "0": {
                    "path": "c/archetype_details/template_id/value",
                    "operator": "=",
                    "value": "PO_Pregnancy_onset_and mother_follow_up_v.0.16_FORMULARIS",
                },
                "1": {
                    "path": "v/commit_audit/time_committed/value",
                    "operator": ">=",
                    "value": "1970-01-01T00:00:00+00:00",
                },
                "2": {
                    "path": "v/commit_audit/time_committed/value",
                    "operator": "<",
                    "value": "2026-04-14T14:46:03.217000+00:00",
                },
            },
        },
        "orderBy": {},
        "limit": None,
        "offset": None,
    }

    db = _FakeDB(
        {
            "compositions_rps": _FakeCollection({"sample": {"cn": [{"p": "1", "data": {"ani": 1}}]}}),
            "custom_codes": _FakeCollection(
                {
                    "codes_v2": {
                        "_id": "codes_v2",
                        "items": {
                            "openEHR-EHR-COMPOSITION.probs_base_composition.v0": 1,
                            "at0001": -1,
                        },
                    }
                }
            ),
            "custom_shortcuts": _FakeCollection(
                {
                    "short_v2": {
                        "_id": "short_v2",
                        "items": {
                            "context": "cx",
                            "start_time": "st",
                            "archetype_details": "ad",
                            "template_id": "ti",
                            "value": "v",
                        },
                    }
                }
            ),
        }
    )

    async def _fake_context(request, ensure_ingestion=False):
        return {
            "activation": SimpleNamespace(
                config={
                    "collections": {
                        "compositions": {"name": "compositions_rps"},
                        "search": {
                            "name": "compositions_search",
                            "enabled": True,
                            "atlasIndex": {"name": "search_nodes_index"},
                        },
                        "codes": {"name": "custom_codes", "doc_id": "codes_v2"},
                        "shortcuts": {"name": "custom_shortcuts", "doc_id": "short_v2"},
                    }
                }
            ),
            "database_name": "tenant_db",
            "synced": {
                "flat_collection": "compositions_rps",
                "search_collection": "compositions_search",
                "codes_collection": "custom_codes",
                "shortcuts_collection": "custom_shortcuts",
                "search_index_name": "search_nodes_index",
                "search_enabled": True,
            },
        }

    monkeypatch.setattr(aql_service, "resolve_active_openehr_context", _fake_context)

    pipeline = await aql_service.build_aql_pipeline(ast, db, ehr_id="ehr-1", request=object())

    match_stage = _conjuncts(pipeline[0]["$match"])
    assert match_stage["ehr_id"] == "ehr-1"
    assert match_stage["tid"] == "PO_Pregnancy_onset_and mother_follow_up_v.0.16_FORMULARIS"
    exact = next(stage["$match"]["$expr"] for stage in pipeline if "$expr" in stage.get("$match", {}))
    assert "$time_c" in str(exact) and "$convert" in str(exact)
    assert "1970-01-01T00:00:00" in str(exact)
    assert "2026-04-14T14:46:03.217" in str(exact)
    assert match_stage["cn"]["$elemMatch"] == {"p": "1", "data.ani": 1}

    project_stage = next(stage["$project"] for stage in pipeline if "$project" in stage)
    assert project_stage["compositionId"] == "$comp_id"
    assert project_stage["DataRegistre"] == "$time_c"
    start_time = project_stage["StartTime"]
    assert start_time["$let"]["in"] == "$$node.data.cx.st.v"
    assert project_stage["__aql_original_temporal_0"]["$let"]["in"] == (
        "$$node.data.cx.st._rps_original_value"
    )
    assert pipeline[-2:] == [
        {"$set": {"StartTime": {"$ifNull": ["$__aql_original_temporal_0", "$StartTime"]}}},
        {"$unset": ["__aql_original_temporal_0"]},
    ]
    start_time_filter = start_time["$let"]["vars"]["node"]["$first"]["$filter"]
    assert start_time_filter["input"] == "$cn"
    assert start_time_filter["cond"]["$regexMatch"]["regex"] == "^1$"
