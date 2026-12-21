from kehrnel.engine.strategies.openehr.rps_dual.ingest.flattener import CompositionFlattener


def test_analytics_label_uses_the_selected_repeated_section_instance():
    flattener = CompositionFlattener(None, {
        "paths": {"separator": ":"},
        "collections": {"search": {"encodingProfile": "profile.codedpath"}},
    }, "", mappings_content={})
    flattener.compiled_template_rules["reused-sections"] = [{
        "_path": (2, 7, 1), "_cont": (), "_extra": [],
        "_labels": [{"path": [7], "name": "Diagnosis"}],
        "copy": ["p", "data.value.value"], "_root_only": False,
    }]
    base = {
        "comp_id": "composition::server::1", "ehr_id": "patient", "tid": "reused-sections",
        "cn": [
            {"p": "1", "data": {"name": {"value": "Root"}}},
            {"p": "7:1", "pi": [0, -1], "data": {"name": {"value": "Diagnosis"}}},
            {"p": "7:1", "pi": [1, -1], "data": {"name": {"value": "Other"}}},
            {"p": "2:7:1", "pi": [0, 0, -1], "data": {"value": {"value": "diagnosis value"}}},
            {"p": "2:7:1", "pi": [0, 1, -1], "data": {"value": {"value": "other value"}}},
        ],
    }

    search = flattener.project_search_from_flattened(base)

    assert search is not None
    assert len(search["sn"]) == 1
    assert search["sn"][0]["data"]["value"]["value"] == "diagnosis value"
