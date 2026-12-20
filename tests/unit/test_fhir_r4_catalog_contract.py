from kehrnel.engine.strategies.fhir.resource_store.scripts import resource_catalog as catalog

def test_r4_catalog_uses_the_same_full_schema_as_the_runtime():
    schema = catalog._schema("R4")
    assert "Encounter" in schema["definitions"]
    assert "Condition" in schema["definitions"]
    assert "Procedure" in schema["definitions"]
    index = catalog._resource_index("R4")
    assert index["resource_count"] > 100
    assert "Encounter" in index["resources"]
    assert "subject" in index["resources"]["Encounter"]["fields"]
    fields = catalog._fields_for_definition("Encounter", schema["definitions"], path="Encounter", depth=1, seen=frozenset({"Encounter"}))
    assert any(field["name"] == "subject" for field in fields)
