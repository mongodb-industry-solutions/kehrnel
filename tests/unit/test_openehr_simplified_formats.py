from copy import deepcopy
from datetime import datetime, timezone
from types import SimpleNamespace
from xml.sax.saxutils import escape

import pytest

from kehrnel.engine.domains.openehr.simplified import (
    FLAT,
    STRUCTURED,
    SimplifiedCompositionCodec,
    SimplifiedFormatError,
    flat_to_structured,
)


def _attribute(name, children, *, multiple=False, required=False):
    kind = "C_MULTIPLE_ATTRIBUTE" if multiple else "C_SINGLE_ATTRIBUTE"
    cardinality = (
        "<cardinality><interval><lower>0</lower><upper_unbounded>true</upper_unbounded></interval></cardinality>"
        if multiple
        else ""
    )
    return f'<attributes xsi:type="{kind}"><rm_attribute_name>{name}</rm_attribute_name><existence><lower>{int(required)}</lower><upper>1</upper></existence>{cardinality}{children}</attributes>'


def _node(
    rm, node_id="", name="", children="", *, archetype="", required=False, repeat=False
):
    identity = f"<node_id>{node_id}</node_id>" if node_id else ""
    kind = "C_ARCHETYPE_ROOT" if archetype else "C_COMPLEX_OBJECT"
    if archetype:
        identity += f"<archetype_id><value>{archetype}</value></archetype_id>"
        identity += f'<term_definitions code="at0000"><items id="text">{escape(name)}</items></term_definitions>'
        identity += '<term_definitions code="at0010"><items id="text">Present</items></term_definitions>'
        identity += '<term_definitions code="at0011"><items id="text">Absent</items></term_definitions>'
    if name:
        primitive = f'<children xsi:type="C_PRIMITIVE_OBJECT"><rm_type_name>STRING</rm_type_name><item xsi:type="C_STRING"><list>{escape(name)}</list></item></children>'
        children = (
            _attribute(
                "name", _node("DV_TEXT", children=_attribute("value", primitive))
            )
            + children
        )
    upper = "<upper_unbounded>true</upper_unbounded>" if repeat else "<upper>1</upper>"
    return f'<children xsi:type="{kind}"><rm_type_name>{rm}</rm_type_name>{identity}<occurrences><lower>{int(required)}</lower>{upper}</occurrences>{children}</children>'


def _coding(codes, terminology="local"):
    phrase = _node(
        "CODE_PHRASE",
        children=f"<terminology_id><value>{terminology}</value></terminology_id>"
        + "".join(f"<code_list>{c}</code_list>" for c in codes),
    )
    return _node(
        "DV_CODED_TEXT", children=_attribute("defining_code", phrase, required=True)
    )


def fixture_opt(category="433", *, require_measurement=True):
    quantity = _node(
        "DV_QUANTITY",
        children="<list><units>mm[Hg]</units><magnitude><lower>0</lower><upper>400</upper><lower_included>true</lower_included><upper_included>true</upper_included></magnitude></list>",
    )
    systolic = _node(
        "ELEMENT",
        "at0001",
        "Systolic",
        _attribute("value", quantity, required=True),
        required=require_measurement,
    )
    diastolic = _node(
        "ELEMENT", "at0002", "Diastolic", _attribute("value", quantity, required=True)
    )
    data = _node(
        "ITEM_TREE",
        "at0003",
        "Tree",
        _attribute("items", systolic + diastolic, multiple=True, required=require_measurement),
    )
    event = _node(
        "POINT_EVENT",
        "at0004",
        "Any event",
        _attribute("data", data, required=True),
        required=True,
        repeat=True,
    )
    history = _node(
        "HISTORY",
        "at0005",
        "History",
        _attribute("events", event, multiple=True, required=True),
    )
    observation = _node(
        "OBSERVATION",
        "at0000",
        "Blood pressure",
        _attribute("data", history, required=True),
        archetype="openEHR-EHR-OBSERVATION.blood_pressure.v1",
    )
    status = _node(
        "ELEMENT",
        "at0001",
        "Status",
        _attribute("value", _coding(["at0010", "at0011"]), required=True),
    )
    consent = _node(
        "ELEMENT",
        "at0002",
        "Consent",
        _attribute("value", _node("DV_BOOLEAN"), required=True),
    )
    evaluation = _node(
        "EVALUATION",
        "at0000",
        "Assessment",
        _attribute(
            "data",
            _node(
                "ITEM_TREE",
                "at0003",
                "Tree",
                _attribute("items", status + consent, multiple=True),
            ),
        ),
        archetype="openEHR-EHR-EVALUATION.test.v1",
    )
    first = _node(
        "SECTION",
        "at0000",
        "Physiological measurements",
        _attribute("items", observation, multiple=True),
        archetype="openEHR-EHR-SECTION.adhoc.v1",
    )
    second = _node(
        "SECTION",
        "at0000",
        "Examinations",
        _attribute("items", evaluation, multiple=True),
        archetype="openEHR-EHR-SECTION.adhoc.v1",
    )
    root = _node(
        "COMPOSITION",
        "at0000",
        "Vitals test",
        _attribute("category", _coding([category], "openehr"), required=True)
        + _attribute("context", _node("EVENT_CONTEXT"))
        + _attribute("content", first + second, multiple=True),
        archetype="openEHR-EHR-COMPOSITION.encounter.v1",
    )
    root = root.replace("<children ", "<definition ", 1)
    root = root.rsplit("</children>", 1)[0] + "</definition>"
    return f'<template xmlns="http://schemas.openehr.org/v1" xmlns:xsi="http://www.w3.org/2001/XMLSchema-instance"><template_id><value>Vitals.test</value></template_id><language><code_string>en</code_string></language><concept>Vitals test</concept>{root}</template>'


@pytest.fixture
def codec():
    return SimplifiedCompositionCodec.from_opt(fixture_opt())


@pytest.fixture
def structured():
    return {
        "ctx/language": "en",
        "ctx/territory": "GB",
        "ctx/composer_name": "Test clinician",
        "ctx/time": "2026-09-09T12:00:00Z",
        "vitals_test": {
            "physiological_measurements": [
                {
                    "blood_pressure": [
                        {
                            "any_event": [
                                {
                                    "systolic": [
                                        {"|magnitude": 120, "|unit": "mm[Hg]"}
                                    ],
                                    "diastolic": [
                                        {"|magnitude": 80, "|unit": "mm[Hg]"}
                                    ],
                                },
                                {"systolic": [{"|magnitude": 0, "|unit": "mm[Hg]"}]},
                            ]
                        }
                    ]
                }
            ],
            "examinations": [
                {"assessment": [{"status": [{"|code": "at0010"}], "consent": [False]}]}
            ],
        },
    }


def _events(composition):
    return composition["content"][0]["items"][0]["data"]["events"]


def _first_event(payload):
    return payload["vitals_test"]["physiological_measurements"][0]["blood_pressure"][0][
        "any_event"
    ][0]


def test_decodes_repetitions_terms_and_false_without_mutating_input(codec, structured):
    original = deepcopy(structured)
    result = codec.decode(structured)
    assert structured == original
    assert [section["name"]["value"] for section in result["content"]] == [
        "Physiological measurements",
        "Examinations",
    ]
    assert _events(result)[0]["data"]["items"][0]["value"] == {
        "_type": "DV_QUANTITY",
        "magnitude": 120,
        "units": "mm[Hg]",
    }
    assert _events(result)[1]["data"]["items"][0]["value"]["magnitude"] == 0
    items = result["content"][1]["items"][0]["data"]["items"]
    assert items[0]["value"]["value"] == "Present"
    assert items[1]["value"]["value"] is False


@pytest.mark.parametrize("format", ["STRUCTURED", "FLAT"])
def test_canonical_round_trip_is_lossless(codec, structured, format):
    canonical = codec.decode(structured)
    canonical["uid"] = {"_type": "OBJECT_VERSION_ID", "value": "comp::server::1"}
    assert (
        codec.decode(codec.encode(canonical, format=format), format=format) == canonical
    )


def test_persistent_category_comes_from_opt(structured):
    codec = SimplifiedCompositionCodec.from_opt(fixture_opt("431"))
    assert codec.decode(structured)["category"]["defining_code"]["code_string"] == "431"


@pytest.mark.parametrize("value", [float("nan"), float("inf"), True, "120"])
def test_rejects_invalid_quantity_types(codec, structured, value):
    _first_event(structured)["systolic"][0]["|magnitude"] = value
    with pytest.raises(SimplifiedFormatError, match="finite number"):
        codec.decode(structured)


def test_rejects_unknown_path_with_location(codec, structured):
    _first_event(structured)["rhythm"] = ["regular"]
    with pytest.raises(SimplifiedFormatError) as error:
        codec.decode(structured)
    assert error.value.code == "OPENEHR_SIMPLIFIED_UNKNOWN_PATH"
    assert error.value.path.endswith("any_event:0/rhythm")


def test_checks_units_and_range(codec, structured):
    _first_event(structured)["systolic"][0]["|unit"] = "kg"
    with pytest.raises(SimplifiedFormatError, match="Unit"):
        codec.decode(structured)
    _first_event(structured)["systolic"][0].update(
        {"|unit": "mm[Hg]", "|magnitude": 401}
    )
    with pytest.raises(SimplifiedFormatError, match="outside"):
        codec.decode(structured)


def test_optional_form_placeholders_are_omitted_but_required_values_fail(
    codec, structured
):
    _first_event(structured)["diastolic"] = [{"|magnitude": None, "|unit": "mm[Hg]"}]
    assert len(_events(codec.decode(structured))[0]["data"]["items"]) == 1
    _first_event(structured)["systolic"] = [{"|unit": "mm[Hg]"}]
    with pytest.raises(SimplifiedFormatError):
        codec.decode(structured)


def test_rejects_cardinality_and_context_conflicts(codec, structured):
    structured["ctx"] = {"language": "sv"}
    with pytest.raises(SimplifiedFormatError, match="both nested and flat"):
        codec.decode(structured)
    del structured["ctx"]
    structured["vitals_test"]["examinations"] *= 2
    with pytest.raises(SimplifiedFormatError, match="At most 1"):
        codec.decode(structured)


def test_raw_quantity_preserves_optional_rm_data_and_checks_core_types(
    codec, structured
):
    raw = {
        "_type": "DV_QUANTITY",
        "magnitude": 120,
        "units": "mm[Hg]",
        "accuracy": 2.0,
        "accuracy_is_percent": True,
    }
    _first_event(structured)["systolic"] = [{"|raw": raw}]
    canonical = codec.decode(structured)
    assert codec.decode(codec.encode(canonical)) == canonical
    raw["magnitude"] = "bad"
    with pytest.raises(SimplifiedFormatError, match="finite number"):
        codec.decode(structured)


def test_flat_rejects_hostile_indices_and_scalar_container_conflicts():
    with pytest.raises(SimplifiedFormatError, match="limit"):
        flat_to_structured({"x/y:999999999/z": 1})
    with pytest.raises(SimplifiedFormatError, match="scalar"):
        flat_to_structured({"x/y": 1, "x/y/z": 2})


@pytest.mark.parametrize(
    "coded,shortcuts,separator",
    [(False, False, ":"), (True, True, "."), (True, False, ":")],
)
def test_rps_dual_preserves_distinct_sections_and_repeated_events(
    codec, structured, coded, shortcuts, separator
):
    from kehrnel.engine.strategies.openehr.rps_dual.ingest.unflattener import (
        CompositionUnflattener,
    )
    from kehrnel.engine.strategies.openehr.rps_dual.ingest.exceptions_g import (
        FlattenerError,
    )
    from kehrnel.engine.strategies.openehr.rps_dual.ingest.flattener import (
        CompositionFlattener,
    )

    flattener = CompositionFlattener(
        db=None,
        config={
            "role": "primary",
            "apply_shortcuts": shortcuts,
            "paths": {"separator": separator},
        },
        mappings_path="",
        mappings_content={},
        coding_opts={
            "arcodes": {"strategy": "sequential" if coded else "literal"},
            "atcodes": {"strategy": "negative_int" if coded else "literal"},
        },
    )
    if shortcuts:
        flattener.shortcut_keys.update(
            {
                "_type": "t",
                "archetype_node_id": "ani",
                "archetype_details": "ad",
                "archetype_id": "aid",
                "name": "n",
                "value": "v",
            }
        )
    unflattener = CompositionUnflattener.from_flattener(flattener)
    canonical = codec.decode(structured)
    base, _ = flattener.transform_composition(
        {"_id": "comp", "ehr_id": "ehr", "canonicalJSON": canonical}
    )
    rebuilt = unflattener.unflatten(base)
    assert rebuilt == canonical
    with pytest.raises(FlattenerError, match="canonical COMPOSITION"):
        flattener.transform_composition({"canonicalJSON": structured})


def test_generator_scopes_terms_by_occurrence(tmp_path):
    from kehrnel.engine.domains.openehr.templates import (
        TemplateParser,
        kehrnelGenerator,
    )

    path = tmp_path / "template.opt"
    path.write_text(fixture_opt())
    generated = kehrnelGenerator(TemplateParser(path)).generate_minimal()
    assert [section["name"]["value"] for section in generated["content"]] == [
        "Physiological measurements",
        "Examinations",
    ]


@pytest.fixture
def api(monkeypatch):
    from fastapi import FastAPI
    from fastapi.testclient import TestClient
    from kehrnel.api.domains.openehr.composition import routes, serialization
    from kehrnel.api.domains.openehr.composition.models import Composition

    app = FastAPI()
    app.include_router(routes.router, prefix="/v1")
    calls = []
    db = object()
    app.dependency_overrides[routes.get_mongodb_ehr_db] = lambda: db
    app.dependency_overrides[routes.get_flattener] = lambda: object()
    app.dependency_overrides[routes.get_unflattener] = lambda: object()
    app.dependency_overrides[routes.get_composition_config] = lambda: SimpleNamespace(
        merge_search_docs=False
    )

    async def template(**kwargs):
        assert kwargs["db"] is db
        assert kwargs["template_id"] == "Vitals.test"
        return {"template": SimpleNamespace(content=fixture_opt())}

    async def create(**kwargs):
        calls.append(kwargs)
        model = kwargs.get("composition_create") or kwargs["new_composition_data"]
        content = deepcopy(model.content)
        uid = (
            "comp::server::2"
            if "preceding_version_uid" in kwargs
            else "comp::server::1"
        )
        content["uid"] = {"_type": "OBJECT_VERSION_ID", "value": uid}
        return Composition(
            uid=uid,
            time_created=datetime(2026, 9, 9, tzinfo=timezone.utc),
            data=content,
            source_metadata=model.source_metadata,
        )

    monkeypatch.setattr(serialization, "retrieve_template_by_id_and_format", template)
    monkeypatch.setattr(routes, "add_composition", create)
    monkeypatch.setattr(routes, "update_composition", create)
    return TestClient(app), calls, app


@pytest.mark.parametrize(
    "query,media",
    [
        ("?templateId=Vitals.test", STRUCTURED),
        ("?templateId=Vitals.test&format=STRUCTURED", "application/json"),
    ],
)
def test_api_accepts_standard_and_better_requests(api, structured, query, media):
    client, calls, _ = api
    response = client.post(
        "/v1/ehr/ehr/composition" + query,
        json=structured,
        headers={"Content-Type": media, "Accept": STRUCTURED},
    )
    assert response.status_code == 201, response.text
    assert response.headers["content-type"] == STRUCTURED
    assert response.headers["etag"] == '"comp::server::1"'
    assert response.json()["vitals_test"]["_uid"] == ["comp::server::1"]
    assert calls[0]["composition_create"].content["_type"] == "COMPOSITION"


def test_api_failures_do_not_write(api, structured):
    client, calls, _ = api
    response = client.post(
        "/v1/ehr/ehr/composition", json=structured, headers={"Content-Type": STRUCTURED}
    )
    assert response.status_code == 422
    assert response.json()["detail"]["code"] == "OPENEHR_TEMPLATE_ID_REQUIRED"
    response = client.post(
        "/v1/ehr/ehr/composition?templateId=Vitals.test",
        json=structured,
        headers={"Content-Type": STRUCTURED, "Accept": "application/xml"},
    )
    assert response.status_code == 406
    response = client.post(
        "/v1/ehr/ehr/composition?templateId=Vitals.test&format=FLAT",
        json=structured,
        headers={"Content-Type": STRUCTURED},
    )
    assert response.status_code == 400
    assert calls == []


def test_canonical_api_keeps_existing_response_and_update_lock(api, codec, structured):
    client, calls, _ = api
    canonical = codec.decode(structured)
    response = client.post("/v1/ehr/ehr/composition", json=canonical)
    assert response.status_code == 201
    assert response.json()["data"]["_type"] == "COMPOSITION"
    response = client.put(
        "/v1/ehr/ehr/composition/comp::server::1?format=STRUCTURED&templateId=Vitals.test",
        json=structured,
        headers={"If-Match": '"comp::server::1"'},
    )
    assert response.status_code == 200, response.text
    assert calls[-1]["if_match"] == '"comp::server::1"'
    assert calls[-1]["new_composition_data"].content["_type"] == "COMPOSITION"


def test_openapi_advertises_both_simplified_media_types(api):
    _, _, app = api
    for method, path in [
        ("post", "/v1/ehr/{ehr_id}/composition"),
        ("put", "/v1/ehr/{ehr_id}/composition/{preceding_version_uid}"),
    ]:
        content = app.openapi()["paths"][path][method]["requestBody"]["content"]
        assert {STRUCTURED, FLAT, "application/json"} <= set(content)


def test_accept_quality_and_explicit_exclusions():
    from kehrnel.api.domains.openehr.composition.serialization import output_format

    assert output_format("*/*") == "CANONICAL"
    assert (
        output_format(f"application/json;q=0, {STRUCTURED};q=0.5, */*;q=0.2")
        == "STRUCTURED"
    )
    assert output_format(f"application/json;q=0.2, {FLAT};q=0.9") == "FLAT"


def test_better_context_metadata_survives_without_becoming_clinical_data(
    codec, structured
):
    structured["ctx"] = {
        "composer": {"name": "Test clinician"},
        "template_id": "Vitals.test",
        "generic_fields": {},
        "tags": [{"tag": "formVersion", "value": "1.0"}],
    }
    del structured["ctx/composer_name"]
    metadata = {}
    canonical = codec.decode(structured, metadata=metadata)
    assert "tags" not in canonical
    assert metadata["context"]["tags"] == [{"tag": "formVersion", "value": "1.0"}]
    assert metadata["template_source_digest"] == codec.template.source_digest
    for format in ("STRUCTURED", "FLAT"):
        output = codec.encode(canonical, format=format, metadata=metadata)
        restored_metadata = {}
        assert (
            codec.decode(output, format=format, metadata=restored_metadata) == canonical
        )
        assert restored_metadata["context"] == metadata["context"]
    with pytest.raises(SimplifiedFormatError, match="collector"):
        codec.decode(structured)


def test_better_plain_rm_aliases_and_scalar_language(codec, structured):
    structured["vitals_test"]["language"] = ["en"]
    structured["vitals_test"]["context"] = [
        {
            "location": ["Clinic"],
            "health_care_facility": [{"name": "Test hospital"}],
        }
    ]
    result = codec.decode(structured)
    assert result["language"]["terminology_id"]["value"] == "ISO_639-1"
    assert result["context"]["location"] == "Clinic"
    assert result["context"]["health_care_facility"]["name"] == "Test hospital"


def test_flat_uses_indices_for_repeated_nodes_only(codec, structured):
    flat = codec.encode(codec.decode(structured), format="FLAT")
    key = "vitals_test/physiological_measurements/blood_pressure/any_event:1/systolic|magnitude"
    assert flat[key] == 0
    assert not any("physiological_measurements:0" in key for key in flat)


def test_local_conversion_preserves_metadata_in_canonical_envelope(
    tmp_path, structured
):
    import json
    from kehrnel.engine.domains.openehr.simplified.__main__ import main

    source, opt, output = (
        tmp_path / "input.json",
        tmp_path / "test.opt",
        tmp_path / "output.json",
    )
    source.write_text(json.dumps(structured))
    opt.write_text(fixture_opt())
    assert (
        main(
            [
                str(source),
                "--opt",
                str(opt),
                "--from",
                "STRUCTURED",
                "--to",
                "CANONICAL",
                "--output",
                str(output),
            ]
        )
        == 0
    )
    result = json.loads(output.read_text())
    assert result["canonicalJSON"]["_type"] == "COMPOSITION"
    assert result["source_metadata"]["format"] == "STRUCTURED"


def test_api_keeps_better_tags_on_the_version(api, structured):
    client, calls, _ = api
    structured["ctx"] = {
        "template_id": "Vitals.test",
        "tags": [{"tag": "formVersion", "value": "1"}],
    }
    response = client.post(
        "/v1/ehr/ehr/composition", json=structured, headers={"Content-Type": STRUCTURED}
    )
    assert response.status_code == 201, response.text
    assert (
        calls[0]["composition_create"].source_metadata["context"]["tags"][0]["value"]
        == "1"
    )


def test_read_rejects_an_opt_revision_mismatch(api, codec, structured):
    import asyncio
    from fastapi import HTTPException
    from kehrnel.api.domains.openehr.composition.serialization import (
        prepare_representation,
    )

    _, _, app = api
    from kehrnel.api.domains.openehr.composition import routes

    db = app.dependency_overrides[routes.get_mongodb_ehr_db]()
    with pytest.raises(HTTPException) as error:
        asyncio.run(
            prepare_representation(
                db,
                codec.decode(structured),
                "STRUCTURED",
                {"template_source_digest": "sha256:" + "0" * 64},
            )
        )
    assert error.value.status_code == 409


@pytest.mark.parametrize(
    "details", [None, [], {}, {"template_id": None}, {"template_id": {"value": []}}]
)
def test_malformed_canonical_template_id_returns_422(api, details):
    client, calls, _ = api
    response = client.post(
        "/v1/ehr/ehr/composition",
        json={"_type": "COMPOSITION", "archetype_details": details},
    )
    assert response.status_code == 422
    assert not calls


def test_conflicting_value_spellings_are_rejected(codec, structured):
    _first_event(structured)["systolic"][0]["magnitude"] = 999
    with pytest.raises(SimplifiedFormatError, match="two forms"):
        codec.decode(structured)


def test_flat_expansion_has_total_allocation_bound():
    payload = {f"x/y{i}:10000/z": 1 for i in range(11)}
    with pytest.raises(SimplifiedFormatError, match="conversion limits"):
        flat_to_structured(payload)


@pytest.mark.asyncio
async def test_runtime_batch_normalizes_with_environment_opt(monkeypatch, structured):
    from kehrnel.engine.strategies.openehr.rps_dual.strategy import RPSDualStrategy
    from kehrnel.api.domains.openehr.composition import serialization

    db = object()

    async def template(**kwargs):
        assert kwargs["db"] is db
        return {"template": SimpleNamespace(content=fixture_opt())}

    monkeypatch.setattr(serialization, "retrieve_template_by_id_and_format", template)
    payload = {
        "format": "STRUCTURED",
        "templateId": "Vitals.test",
        "documents": [
            {"_id": "one", "ehr_id": "ehr", "composition": structured},
            {"_id": "two", "ehr_id": "ehr", "composition": structured},
        ],
    }
    _, _, docs = RPSDualStrategy._expand_ingest_payload(payload)
    await RPSDualStrategy()._normalize_input_documents(
        SimpleNamespace(adapters={"storage": SimpleNamespace(db=db)}), docs
    )
    assert [d["_id"] for d in docs] == ["one", "two"]
    for doc in docs:
        assert doc["canonicalJSON"]["_type"] == "COMPOSITION"
        assert doc["source_metadata"]["template_source_digest"]
        assert "_input_format" not in doc


@pytest.mark.asyncio
@pytest.mark.parametrize("source_format", ["CANONICAL", "STRUCTURED"])
async def test_synthetic_source_normalizes_and_keeps_metadata(monkeypatch, codec, structured, source_format):
    from kehrnel.engine.strategies.openehr.rps_dual.strategy import RPSDualStrategy
    from kehrnel.api.domains.openehr.composition import serialization

    db = object()

    async def template(**kwargs):
        assert kwargs["db"] is db
        return {"template": SimpleNamespace(content=fixture_opt())}

    monkeypatch.setattr(serialization, "retrieve_template_by_id_and_format", template)
    structured["ctx"] = {"tags": [{"tag": "formName", "value": "Vitals"}]}
    metadata = {}
    canonical = codec.decode(structured, metadata=metadata)
    source = {
        "_id": "source-one", "ehr_id": "source-ehr",
        "source": "import:one", "template_id": "Vitals.test",
        "templateId": "Vitals.test", "format": source_format,
        **({"composition": structured} if source_format == "STRUCTURED" else {
            "canonicalJSON": canonical, "source_metadata": metadata,
        }),
    }

    class Storage:
        def __init__(self):
            self.db = db

        async def aggregate(self, collection, pipeline):
            assert collection == "synthetic_import_compositions"
            assert pipeline[0]["$match"]["$and"][0] == {"source": "import:one"}
            return [source]

    transformed = []

    class Flattener:
        def transform_composition(self, document):
            transformed.append(document)
            assert document["canonicalJSON"]["_type"] == "COMPOSITION"
            return {"_id": document["_id"]}, None

    async def flattener(_ctx):
        return Flattener()

    strategy = RPSDualStrategy()
    monkeypatch.setattr(strategy, "_build_flattener_for_context", flattener)
    ctx = SimpleNamespace(
        config={}, adapters={"storage": Storage()}, meta={},
        manifest=SimpleNamespace(domain="openEHR", id="openehr.rps_dual"),
    )
    result = await strategy.run_op(ctx, "synthetic_generate_batch", {
        "patient_count": 1,
        "generation_mode": "from_source",
        "source_collection": "synthetic_import_compositions",
        "source_templates": ["Vitals.test"],
        "source_filter": {"source": "import:one"},
        "store_canonical": True,
        "dry_run": True,
    })
    assert result["generated_docs"] == 1
    assert len(transformed) == 2  # estimate and generated sample
    assert transformed[1]["source_metadata"]["context"]["tags"][0]["value"] == "Vitals"


def test_model_generation_checks_the_exact_opt_before_projection(monkeypatch, codec, structured):
    from kehrnel.engine.core.errors import KehrnelError
    from kehrnel.engine.domains.openehr.templates.generator import kehrnelGenerator
    from kehrnel.engine.strategies.openehr.rps_dual.strategy import _build_canonical_generator_from_model

    valid = codec.decode(structured)
    monkeypatch.setattr(kehrnelGenerator, "generate_random", lambda self: deepcopy(valid))
    generate = _build_canonical_generator_from_model({"opt": fixture_opt()}, validate_opt=True)
    assert codec.encode(generate(), format="STRUCTURED")

    invalid = deepcopy(valid)
    invalid["content"][0]["items"][0]["data"]["events"][0]["data"]["items"][0]["value"]["units"] = "kg"
    monkeypatch.setattr(kehrnelGenerator, "generate_random", lambda self: deepcopy(invalid))
    with pytest.raises(KehrnelError) as error:
        generate()
    assert error.value.code == "GENERATED_COMPOSITION_OPT_CHECK_FAILED"


@pytest.mark.parametrize("route", ["composition", "composition-unflatten"])
def test_get_simplified_preserves_metadata_and_version_headers(
    api, codec, structured, monkeypatch, route
):
    from kehrnel.api.domains.openehr.composition import routes
    from kehrnel.api.domains.openehr.composition.models import Composition

    client, _, _ = api
    structured["ctx"] = {"tags": [{"tag": "formVersion", "value": "1.0"}]}
    metadata = {}
    canonical = codec.decode(structured, metadata=metadata)
    canonical["uid"] = {"_type": "OBJECT_VERSION_ID", "value": "comp::server::1"}

    async def retrieve(**kwargs):
        return Composition(
            uid="comp::server::1",
            time_created=datetime(2026, 9, 9, tzinfo=timezone.utc),
            data=canonical,
            source_metadata=metadata,
        )

    monkeypatch.setattr(routes, "retrieve_composition", retrieve)
    monkeypatch.setattr(routes, "retrieve_and_unflatten_composition", retrieve)
    response = client.get(
        f"/v1/ehr/ehr/{route}/comp::server::1", headers={"Accept": STRUCTURED}
    )
    assert response.status_code == 200, response.text
    assert response.headers["etag"] == '"comp::server::1"'
    assert response.headers["vary"] == "Accept"
    assert response.json()["ctx"]["tags"] == metadata["context"]["tags"]


@pytest.mark.asyncio
async def test_legacy_ingestion_normalizes_before_projection_and_preserves_metadata(
    monkeypatch, structured
):
    from kehrnel.api.strategies.openehr.rps_dual.ingest.service import IngestionService
    from kehrnel.api.strategies.openehr.rps_dual.ingest.models import (
        CanonicalCompositionPayload,
    )
    from kehrnel.api.domains.openehr.composition import serialization

    db = object()

    async def template(**kwargs):
        assert kwargs["db"] is db
        return {"template": SimpleNamespace(content=fixture_opt())}

    monkeypatch.setattr(serialization, "retrieve_template_by_id_and_format", template)
    structured["ctx"] = {"tags": [{"tag": "formName", "value": "Vitals"}]}
    envelope = {
        "_id": "one",
        "ehr_id": "ehr",
        "canonicalJSON": structured,
        "format": "STRUCTURED",
        "templateId": "Vitals.test",
    }
    CanonicalCompositionPayload.model_validate(envelope)
    captured = {}

    def flatten(raw):
        assert raw["canonicalJSON"]["_type"] == "COMPOSITION"
        captured["raw"] = raw
        return {"_id": "one"}, None

    async def store(*args, **kwargs):
        assert kwargs["raw_canonical_doc"] is captured["raw"]
        return "one"

    service = IngestionService(
        SimpleNamespace(transform_composition=flatten),
        SimpleNamespace(
            target_db=db, insert_flattened_composition_in_transaction=store
        ),
    )
    assert await service.ingest_from_payload(envelope) == "one"
    assert captured["raw"]["source_metadata"]["context"]["tags"][0]["value"] == "Vitals"
    assert envelope["canonicalJSON"] is structured
    assert "format" not in captured["raw"]


def test_raw_subtree_cannot_bypass_datatype_checks(codec, structured):
    canonical = codec.decode(structured)
    _events(canonical)[0]["data"]["items"][0]["value"]["magnitude"] = "invalid"
    with pytest.raises(SimplifiedFormatError, match="finite number"):
        codec.decode({"vitals_test": {"|raw": canonical}})


def test_malformed_raw_context_is_a_validation_error(codec, structured):
    canonical = codec.decode(structured)
    canonical["context"] = []
    with pytest.raises(SimplifiedFormatError, match="single value"):
        codec.decode({"vitals_test": {"|raw": canonical}})


@pytest.mark.asyncio
async def test_explicit_context_time_makes_repeated_normalization_deterministic(monkeypatch, structured):
    from kehrnel.api.domains.openehr.composition import serialization

    async def template(**kwargs):
        return {"template": SimpleNamespace(content=fixture_opt())}

    monkeypatch.setattr(serialization, "retrieve_template_by_id_and_format", template)
    structured["ctx/time"] = "2026-09-09T12:00:00Z"
    first = await serialization.canonicalize(deepcopy(structured), db=object(), format="STRUCTURED", template_id="Vitals.test")
    second = await serialization.canonicalize(deepcopy(structured), db=object(), format="STRUCTURED", template_id="Vitals.test")
    assert first.content == second.content
    assert first.source_metadata == second.source_metadata


def test_unrepresentable_numeric_magnitude_is_a_validation_error(codec, structured):
    _first_event(structured)["systolic"][0]["|magnitude"] = 10**1000
    with pytest.raises(SimplifiedFormatError, match="finite number"):
        codec.decode(structured)


def test_simplified_post_returns_version_metadata(api, structured):
    client, _, _ = api
    structured["ctx"] = {"tags": [{"tag": "formVersion", "value": "1.0"}]}
    response = client.post(
        "/v1/ehr/ehr/composition?templateId=Vitals.test",
        json=structured,
        headers={"Content-Type": STRUCTURED, "Accept": STRUCTURED},
    )
    assert response.status_code == 201, response.text
    assert response.json()["ctx"]["tags"] == structured["ctx"]["tags"]


@pytest.mark.parametrize("category", ["433", "431"])
def test_model_generator_honors_complete_template_constraints(category):
    from kehrnel.engine.strategies.openehr.rps_dual.strategy import _build_canonical_generator_from_model
    xml = fixture_opt(category=category)
    codec = SimplifiedCompositionCodec.from_opt(xml)
    composition = _build_canonical_generator_from_model({"opt": xml}, validate_opt=True)()
    assert composition["category"]["defining_code"]["code_string"] == category
    assert [s["name"]["value"] for s in composition["content"]] == ["Physiological measurements", "Examinations"]
    items = composition["content"][0]["items"][0]["data"]["events"][0]["data"]["items"]
    assert len(items) == 2
    assert all(i["value"]["units"] == "mm[Hg]" for i in items)
    assert all(0 <= i["value"]["magnitude"] <= 400 for i in items)
    assert codec.encode(composition, format="STRUCTURED")
    assert codec.encode(composition, format="FLAT")


def _ordinal_fixture_opt():
    from xml.etree import ElementTree as ET
    ns = {"o": "http://schemas.openehr.org/v1"}
    root = ET.fromstring(fixture_opt())
    quantities = [n for n in root.iter() if n.findtext("o:rm_type_name", "", ns) == "DV_QUANTITY"]
    for node in quantities:
        node.find("o:rm_type_name", ns).text = "DV_ORDINAL"
        for option in list(node.findall("o:list", ns)):
            node.remove(option)
        for code, rank in (("at0010", 0), ("at0011", 0), ("at0012", 2)):
            node.append(ET.fromstring(f"""<list xmlns="{ns['o']}"><value>{rank}</value><symbol><value>{code}</value><defining_code><terminology_id><value>local</value></terminology_id><code_string>{code}</code_string></defining_code></symbol></list>"""))
    return ET.tostring(root, encoding="unicode")


def test_model_generator_retains_ordinal_symbols_with_tied_ranks():
    import random
    from kehrnel.engine.strategies.openehr.rps_dual.strategy import _build_canonical_generator_from_model
    xml = _ordinal_fixture_opt()
    codec = SimplifiedCompositionCodec.from_opt(xml)
    generate = _build_canonical_generator_from_model({"opt": xml}, validate_opt=True)
    state = random.getstate()
    try:
        for seed in range(10):
            random.seed(seed)
            composition = generate()
            values = composition["content"][0]["items"][0]["data"]["events"][0]["data"]["items"]
            for element in values:
                ordinal = element["value"]
                code = ordinal["symbol"]["defining_code"]["code_string"]
                assert ordinal["value"] == {"at0010": 0, "at0011": 0, "at0012": 2}[code]
            assert codec.encode(composition, format="STRUCTURED")
    finally:
        random.setstate(state)


def test_ordinal_tied_rank_without_symbol_is_rejected():
    from kehrnel.engine.domains.openehr.simplified.datatypes import decode_leaf
    from kehrnel.engine.domains.openehr.simplified.template import Node, NS
    from xml.etree import ElementTree as ET
    root = ET.fromstring(_ordinal_fixture_opt())
    spec = next(n for n in root.iter() if n.findtext("o:rm_type_name", "", NS) == "DV_ORDINAL")
    node = Node(rm_type="ELEMENT", attribute="items", alias="score", values=[spec])
    with pytest.raises(SimplifiedFormatError, match="terminology code"):
        decode_leaf(node, {"ordinal": 0}, "/score")
    value = decode_leaf(node, {"ordinal": 0, "code": "at0011"}, "/score")
    assert value["symbol"]["defining_code"]["code_string"] == "at0011"


def test_ordinal_symbol_cannot_have_two_ranks():
    from kehrnel.engine.domains.openehr.templates.semantic_catalog import (
        OrdinalOption, OptSemanticCatalogError, _normalize_ordinal_options,
    )
    with pytest.raises(OptSemanticCatalogError, match="Conflicting DV_ORDINAL coded symbol"):
        _normalize_ordinal_options([
            OrdinalOption(ordinal=0, terminology_id="local", code="at0010"),
            OrdinalOption(ordinal=1, terminology_id="local", code="at0010"),
        ])
