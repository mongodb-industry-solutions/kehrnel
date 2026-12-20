"""The activation GUI exposes only qualified choices from the pack schema."""
from pathlib import Path
from kehrnel.engine.core.pack_loader import load_strategy


def test_sample_activation_owns_its_database_default_and_fixed_dataset():
    manifest = load_strategy("snomedct.mongodb", Path("src/kehrnel/engine/strategies/snomedct/mongodb"))
    schema = manifest.config_schema
    assert manifest.default_config["database"] == "snomed-ct-mongodb"
    assert schema["properties"]["database"]["default"] == "snomed-ct-mongodb"
    assert schema["properties"]["database"]["x-ui"]["useAsActivationDefault"] is True
    assert schema["x-ui"]["activationFields"] == ["database"]
    assert schema["x-ui"]["activeFields"] == []
    assert manifest.default_config["release"]["id"] == "20260601"
    assert {field["path"] for field in schema["x-ui"]["readOnlyFields"]} == {"release.id", "release.label", "languages"}
    # Settings remain in the runtime contract and defaults; presentation does not
    # pretend to remove supported programmatic configuration.
    assert "collections" in schema["properties"]
    assert manifest.default_config["collections"]["sidecar_enabled"] is True
