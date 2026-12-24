from __future__ import annotations

from copy import deepcopy
from pathlib import Path

import jsonschema
import pytest

from kehrnel.engine.core.pack_loader import load_strategy
from kehrnel.engine.core.registry import FileActivationRegistry
from kehrnel.engine.core.runtime import StrategyRuntime
from kehrnel.engine.core.errors import KehrnelError
from kehrnel.engine.core.types import StrategyContext
from kehrnel.engine.strategies.openehr.rps_dual.config import (
    build_flattener_config,
    build_schema_config,
    normalize_config,
)
from kehrnel.engine.strategies.openehr.rps_dual.ingest.encoding import PathCodec
from kehrnel.engine.strategies.openehr.rps_dual.strategy import (
    DEFAULTS_PATH,
    MANIFEST,
    MANIFEST_PATH,
    SCHEMA_PATH,
    RPSDualStrategy,
    load_json,
)
from kehrnel.engine.strategies.openehr.rps_dual_ibm.strategy import (
    RPSDualIBMStrategy,
)
from kehrnel.engine.strategies.openehr.rps_dual.query.compiler import build_runtime_strategy
from kehrnel.engine.strategies.openehr.rps_dual.query.transformers.search_pipeline_builder import (
    SearchPipelineBuilder,
)
from kehrnel.strategy_sdk import StrategyBindings


def test_defaults_json_matches_schema_and_python_config_builders():
    defaults = load_json(DEFAULTS_PATH)
    schema = load_json(SCHEMA_PATH)

    jsonschema.validate(defaults, schema)

    cfg = normalize_config(defaults)
    flattener_cfg = build_flattener_config(cfg)
    schema_cfg = build_schema_config(cfg)

    assert flattener_cfg["collections"]["compositions"]["name"] == defaults["collections"]["compositions"]["name"]
    assert flattener_cfg["collections"]["search"]["name"] == defaults["collections"]["search"]["name"]
    assert flattener_cfg["paths"]["separator"] == defaults["paths"]["separator"]
    assert flattener_cfg["apply_shortcuts"] == defaults["transform"]["apply_shortcuts"]
    assert flattener_cfg["target"]["codes_collection"] == defaults["collections"]["codes"]["name"]
    assert flattener_cfg["target"]["shortcuts_collection"] == defaults["collections"]["shortcuts"]["name"]
    assert flattener_cfg["envelope_fields"] == defaults["transform"]["envelope"]
    assert defaults["ids"]["composition_id"] == "string"
    assert schema["properties"]["ids"]["default"] == defaults["ids"]

    assert schema_cfg["composition"]["collection"] == defaults["collections"]["compositions"]["name"]
    assert schema_cfg["search"]["collection"] == defaults["collections"]["search"]["name"]
    assert schema_cfg["search"]["index_name"] == defaults["collections"]["search"]["atlasIndex"]["name"]
    assert schema_cfg["composition"]["ehr_id"] == defaults["fields"]["document"]["ehr_id"]
    assert schema_cfg["composition"]["composition_id_encoding"] == defaults["ids"]["composition_id"]
    assert schema_cfg["search"]["ehr_id_encoding"] == defaults["ids"]["ehr_id"]
    assert schema_cfg["search"]["sort_time"] == defaults["fields"]["document"]["sort_time"]
    assert flattener_cfg["search_fields"]["comp_id"] == defaults["fields"]["document"]["comp_id"]

    fallback_index = RPSDualStrategy()._default_search_index_definition(cfg)
    fallback_fields = fallback_index["mappings"]["fields"]
    assert fallback_fields["comp_id"] == {"type": "token"}


def test_ibm_defaults_use_legacy_li_instance_field():
    ibm_dir = (
        Path(__file__).resolve().parents[2]
        / "src"
        / "kehrnel"
        / "engine"
        / "strategies"
        / "openehr"
        / "rps_dual_ibm"
    )
    defaults = load_json(ibm_dir / "defaults.json")
    schema = load_json(ibm_dir / "schema.json")

    jsonschema.validate(defaults, schema)

    cfg = normalize_config(defaults)
    flattener_cfg = build_flattener_config(cfg)
    schema_cfg = build_schema_config(cfg)

    assert defaults["fields"]["node"]["pi"] == "li"
    assert defaults["fields"]["document"]["comp_id"] == "_id"
    assert flattener_cfg["composition_fields"]["path_instance"] == "li"
    assert flattener_cfg["search_fields"]["path_instance"] == "li"
    assert schema_cfg["composition"]["path_instance_field"] == "li"
    assert schema_cfg["search"]["path_instance_field"] == "li"
    assert schema_cfg["search"]["path_instance_mode"] == "scalar"
    assert schema_cfg["composition"]["comp_id"] == "_id"
    assert schema_cfg["search"]["comp_id"] == "_id"

    strategy = RPSDualIBMStrategy()
    assert strategy.defaults["fields"]["node"]["pi"] == "li"
    assert strategy.defaults["fields"]["document"]["comp_id"] == "_id"
    assert strategy.manifest.default_config["fields"]["node"]["pi"] == "li"
    assert strategy.manifest.default_config["fields"]["document"]["comp_id"] == "_id"

    fallback_index = strategy._default_search_index_definition(cfg)
    fallback_fields = fallback_index["mappings"]["fields"]
    assert defaults["ids"]["composition_id"] == "uuidbin"
    assert fallback_fields["_id"] == {"type": "uuid"}

    legacy_activation_cfg = deepcopy(strategy.defaults)
    legacy_activation_cfg["fields"]["node"]["pi"] = "pi"
    legacy_activation_cfg["fields"]["document"]["v"] = "version"
    legacy_activation_cfg["fields"]["document"]["comp_id"] = "version"
    coerced_cfg = strategy._coerce_ibm_config(legacy_activation_cfg)
    assert coerced_cfg["fields"]["node"]["pi"] == "li"
    assert coerced_cfg["fields"]["document"]["comp_id"] == "_id"


def test_ibm_legacy_version_comp_id_lookup_uses_uuid_id_field():
    strategy = RPSDualIBMStrategy()
    legacy_cfg = deepcopy(strategy.defaults)
    legacy_cfg["collections"]["compositions"]["name"] = "ibm-semiflattened-compositions"
    legacy_cfg["collections"]["search"]["name"] = "compositions_search_ibm"
    legacy_cfg["ids"]["ehr_id"] = "uuidbin"
    legacy_cfg["ids"]["composition_id"] = "uuidbin"
    legacy_cfg["fields"]["document"].update(
        {
            "comp_id": "version",
            "tid": "template",
            "v": "version",
            "time_committed": "creation_date",
            "sort_time": "creation_date",
        }
    )

    cfg_model = normalize_config(strategy._coerce_ibm_config(legacy_cfg))
    schema_cfg = build_schema_config(cfg_model)
    builder = SearchPipelineBuilder(
        "e",
        "c",
        schema_cfg["composition"],
        None,
        {},
        strategy=build_runtime_strategy(cfg_model),
        search_index_name=schema_cfg["search"]["index_name"],
    )

    lookup_stage = builder.build_lookup_stage(
        {
            "select": {
                "columns": {
                    "0": {
                        "value": {
                            "type": "dataMatchPath",
                            "path": "c/name/value",
                        },
                        "alias": "composition_name",
                    }
                }
            }
        }
    )

    assert lookup_stage == {
        "$lookup": {
            "from": "ibm-semiflattened-compositions",
            "localField": "_id",
            "foreignField": "_id",
            "as": "full_composition",
        }
    }


def test_manifest_schema_and_spec_advertise_current_supported_surface():
    manifest = load_json(MANIFEST_PATH)
    schema = load_json(SCHEMA_PATH)
    spec_path = (
        Path(__file__).resolve().parents[2]
        / "src"
        / "kehrnel"
        / "engine"
        / "strategies"
        / "openehr"
        / "rps_dual"
        / "spec.json"
    )
    spec = load_json(spec_path)

    assert "composition.fullpath" not in manifest["variants"]
    assert schema["definitions"]["pathSeparator"]["enum"] == [".", "/", ":", "|", "~"]
    assert schema["definitions"]["encodingProfile"]["enum"] == [
        "profile.codedpath",
        "profile.search_shortcuts",
    ]

    search_type = next(
        item
        for item in spec["logicalModel"]["destinations"]["types"]
        if item["id"] == "openehr.rps_dual.search_nodes.v1"
    )
    assert "comp_id" in search_type["fields"]

    search_materialize = next(
        step
        for step in spec["transformModel"]["pipeline"]
        if step["id"] == "step.materialize.sn"
    )
    search_extra_fields = [item["field"] for item in search_materialize["extraFields"]]
    assert "comp_id" in search_extra_fields

    search_catalog = next(
        item
        for item in spec["visualization"]["collectionModel"]["entities"]
        if item["id"] == "coll.search"
    )
    assert "comp_id" in search_catalog["fields"]


def test_path_codec_rejects_unsupported_profiles_instead_of_tolerating_them():
    codec = PathCodec()

    with pytest.raises(ValueError, match="Unsupported path encoding profile"):
        codec.encode_path_from_chain(["openEHR-EHR-OBSERVATION.example.v1", "at0001"], "profile.fullpath")

    with pytest.raises(ValueError, match="Unsupported path encoding profile"):
        codec.decode_path("-4.-1", "profile.fullpath")


@pytest.mark.asyncio
async def test_default_plan_materializes_expected_default_artifacts(tmp_path):
    rt = StrategyRuntime(FileActivationRegistry(tmp_path / "reg.json"))
    pack_dir = (
        Path(__file__).resolve().parents[2]
        / "src"
        / "kehrnel"
        / "engine"
        / "strategies"
        / "openehr"
        / "rps_dual"
    )
    manifest = load_strategy("openehr.rps_dual", pack_dir)
    rt.register_manifest(manifest)
    activation = await rt.activate(
        "env-defaults",
        manifest.id,
        manifest.version,
        manifest.default_config or {},
        StrategyBindings(extras={"db": {"provider": "none"}}),
        allow_plaintext_bindings=True,
    )
    from kehrnel.engine.core.store_setup import manifest_digest

    activation.data_stores[0]["setup"] = {
        "status": "ready",
        "config_hash": activation.config_hash,
        "manifest_digest": manifest_digest(manifest),
        "release": activation.data_stores[0].get("release"),
    }

    plan = await rt.dispatch("env-defaults", "plan", {})
    artifacts = (plan or {}).get("artifacts", {})

    assert set(artifacts["collections"]) == {
        "compositions_rps",
        "compositions_search",
        "_codes",
        "_shortcuts",
    }

    index_keys = {(idx["collection"], tuple(idx["keys"])) for idx in artifacts["indexes"]}
    assert ("compositions_rps", (("ehr_id", 1), ("cn.p", 1), ("time_c", 1))) in index_keys
    assert ("compositions_rps", (("tid", 1), ("time_c", 1), ("v", 1))) in index_keys
    assert ("compositions_rps", (("tid", 1), ("cn.data.ani", 1), ("cn.p", 1), ("time_c", 1))) in index_keys
    assert ("compositions_search", (("ehr_id", 1), ("sort_time", 1))) in index_keys
    assert ("compositions_rps", (("tid", 1), ("time_c", 1))) not in index_keys

    assert len(artifacts["search_indexes"]) == 1
    search_index = artifacts["search_indexes"][0]
    assert search_index["collection"] == "compositions_search"
    assert search_index["name"] == "search_nodes_index"
    assert isinstance(search_index["definition"], dict)
    assert search_index["definition"].get("mappings")


@pytest.mark.asyncio
async def test_active_mappings_prefer_generated_search_index_definition_over_seed_definition():
    strategy = RPSDualStrategy(MANIFEST.model_copy(deep=True))
    cfg = deepcopy(strategy.defaults)
    cfg["transform"]["mappings"] = {
        "analyticsTemplate": {
            "templateId": "SampleTemplate",
            "fields": [
                {
                    "path": "/content[openEHR-EHR-OBSERVATION.test.v1]/name/value",
                    "rmType": "DV_TEXT",
                }
            ],
        }
    }
    cfg["collections"]["search"]["atlasIndex"]["definition"] = {
        "mappings": {
            "dynamic": False,
            "fields": {
                "dummy": {"type": "token"},
            },
        }
    }

    ctx = StrategyContext(
        environment_id="env-mappings",
        config=cfg,
        adapters={},
        manifest=strategy.manifest.model_copy(deep=True),
        meta={},
    )

    definition = await strategy._resolve_search_index_definition(ctx, normalize_config(cfg))
    fields = definition["mappings"]["fields"]
    sn_field = cfg["fields"]["document"]["sn"]
    data_field = cfg["fields"]["node"]["data"]

    assert "dummy" not in fields
    assert fields[sn_field]["fields"][data_field]["fields"]


@pytest.mark.asyncio
async def test_validate_config_accepts_supported_separator_override():
    strategy = RPSDualStrategy(MANIFEST.model_copy(deep=True))
    cfg = deepcopy(strategy.defaults)
    cfg["paths"]["separator"] = "/"

    ctx = StrategyContext(
        environment_id="env-valid-separator",
        config=cfg,
        adapters={},
        manifest=strategy.manifest.model_copy(deep=True),
        meta={},
    )

    await strategy.validate_config(ctx)
    assert strategy.normalized_config is not None
    assert strategy.normalized_config.paths.separator == "/"


@pytest.mark.asyncio
async def test_validate_config_rejects_query_unsafe_encoding_profile():
    strategy = RPSDualStrategy(MANIFEST.model_copy(deep=True))
    cfg = deepcopy(strategy.defaults)
    cfg["collections"]["compositions"]["encodingProfile"] = "profile.fullpath"

    ctx = StrategyContext(
        environment_id="env-invalid-profile",
        config=cfg,
        adapters={},
        manifest=strategy.manifest.model_copy(deep=True),
        meta={},
    )

    with pytest.raises(KehrnelError) as exc_info:
        await strategy.validate_config(ctx)

    assert "encodingProfile" in exc_info.value.details["errors"][0]


@pytest.mark.asyncio
async def test_validate_config_rejects_search_profile_even_when_search_sidecar_disabled():
    strategy = RPSDualStrategy(MANIFEST.model_copy(deep=True))
    cfg = deepcopy(strategy.defaults)
    cfg["collections"]["search"]["enabled"] = False
    cfg["collections"]["search"]["encodingProfile"] = "profile.fullpath"

    ctx = StrategyContext(
        environment_id="env-search-disabled",
        config=cfg,
        adapters={},
        manifest=strategy.manifest.model_copy(deep=True),
        meta={},
    )

    with pytest.raises(KehrnelError) as exc_info:
        await strategy.validate_config(ctx)

    assert "collections.search.encodingProfile" in exc_info.value.details["errors"][0]
