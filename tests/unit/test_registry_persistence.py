import importlib.util
import json
from copy import deepcopy
from pathlib import Path

import pytest

spec = importlib.util.spec_from_file_location("registry_preflight", Path(__file__).resolve().parents[2] / "scripts/check_registry_persistence.py")
guard = importlib.util.module_from_spec(spec)
spec.loader.exec_module(guard)


def configuration():
    compose = {"name": "example", "services": {"kehrnel-api": {
        "image": "example/release:sha", "environment": {"KEHRNEL_REGISTRY_PATH": "/state/registry.json"},
        "volumes": [{"type": "volume", "source": "registry", "target": "/state"}],
    }}, "volumes": {"registry": {"name": "example_registry"}}}
    config = {"Cmd": ["kehrnel-api"], "WorkingDir": "/app", "Env": ["KEHRNEL_REGISTRY_PATH=/state/registry.json"]}
    image = {"Config": deepcopy(config)}
    current = {"Config": config, "Mounts": [{"Type": "volume", "Name": "example_registry", "Destination": "/state", "RW": True}]}
    return compose, image, current


def test_same_named_volume_and_relative_registry_file_survive_a_mount_path_change():
    compose, image, current = configuration()
    compose["services"]["kehrnel-api"]["environment"]["KEHRNEL_REGISTRY_PATH"] = "/new-state/registry.json"
    compose["services"]["kehrnel-api"]["volumes"][0]["target"] = "/new-state"
    assert guard.check_registry_storage(compose, "kehrnel-api", image, current)["registry_storage_compatible"]


def test_existing_ephemeral_registry_refuses_replacement_even_with_a_new_durable_mount():
    compose, image, current = configuration()
    current["Mounts"] = []
    with pytest.raises(guard.RegistryPersistenceError, match="Migrate the existing registry"):
        guard.check_registry_storage(compose, "kehrnel-api", image, current)


@pytest.mark.parametrize("change", ["unmounted", "readonly", "anonymous", "different-volume", "different-file", "file-mount"])
def test_target_changes_cannot_silently_discard_or_make_registry_state_unwritable(change):
    compose, image, current = configuration()
    service = compose["services"]["kehrnel-api"]
    volume = service["volumes"][0]
    if change == "unmounted":
        service["volumes"] = []
    elif change == "readonly":
        volume["read_only"] = True
    elif change == "anonymous":
        volume.pop("source")
    elif change == "different-volume":
        compose["volumes"]["registry"]["name"] = "replacement_empty_registry"
    elif change == "different-file":
        service["environment"]["KEHRNEL_REGISTRY_PATH"] = "/state/new.json"
    else:
        volume["target"] = "/state/registry.json"
    with pytest.raises(guard.RegistryPersistenceError):
        guard.check_registry_storage(compose, "kehrnel-api", image, current)


def test_bind_directory_is_compared_by_host_source_and_relative_file():
    compose, image, current = configuration()
    compose["services"]["kehrnel-api"]["volumes"] = [{"type": "bind", "source": "/srv/private-state", "target": "/state"}]
    current["Mounts"] = [{"Type": "bind", "Source": "/srv/private-state", "Destination": "/state", "RW": True}]
    assert guard.check_registry_storage(compose, "kehrnel-api", image, current)["ok"]
    current["Mounts"][0]["Source"] = "/srv/other-state"
    with pytest.raises(guard.RegistryPersistenceError, match="change registry storage"):
        guard.check_registry_storage(compose, "kehrnel-api", image, current)


def test_mongodb_registry_requires_the_same_uri_and_database_without_exposing_credentials():
    compose, image, current = configuration()
    values = {"KEHRNEL_REGISTRY_BACKEND": "mongodb", "CORE_MONGODB_URL": "mongodb://example-user:example-secret@localhost", "KEHRNEL_REGISTRY_DATABASE": "runtime_registry"}
    compose["services"]["kehrnel-api"]["environment"] = values
    current["Config"]["Env"] = [f"{key}={value}" for key, value in values.items()]
    assert guard.check_registry_storage(compose, "kehrnel-api", image, current)["registry_backend"] == "mongodb"
    compose["services"]["kehrnel-api"]["environment"] = {**values, "KEHRNEL_REGISTRY_DATABASE": "empty_registry"}
    with pytest.raises(guard.RegistryPersistenceError) as caught:
        guard.check_registry_storage(compose, "kehrnel-api", image, current)
    assert "example-secret" not in str(caught.value)
    assert "mongodb://" not in str(caught.value)


def test_configured_mongodb_without_uri_does_not_silently_fall_back_to_ephemeral_file():
    compose, image, current = configuration()
    compose["services"]["kehrnel-api"]["environment"]["KEHRNEL_REGISTRY_BACKEND"] = "mongodb"
    with pytest.raises(guard.RegistryPersistenceError, match="fall back"):
        guard.check_registry_storage(compose, "kehrnel-api", image, current)


def test_inspection_uses_only_read_only_docker_commands(monkeypatch):
    compose, image, current = configuration()
    responses = [json.dumps(compose), json.dumps([image]), "existing-container\n", json.dumps([current])]
    calls = []

    def command(arguments):
        calls.append(arguments)
        return responses.pop(0)

    monkeypatch.setattr(guard, "_command", command)
    assert guard.inspect_deployment(["base.yml", "release.yml"], "kehrnel-api")["ok"]
    assert [arguments[:3] for arguments in calls] == [["docker", "compose", "-f"], ["docker", "image", "inspect"], ["docker", "compose", "-f"], ["docker", "inspect", "existing-container"]]
    assert not any(word in {"up", "stop", "run", "cp", "exec", "rm"} for arguments in calls for word in arguments)


def test_deployment_checks_registry_before_replacing_the_service():
    workflow = (Path(__file__).resolve().parents[2] / ".github/workflows/deploy.yml").read_text()
    assert "docker-compose.registry.yml" in workflow
    assert "-f /tmp/kehrnel-registry-compose.yml" in workflow
    assert workflow.index("shlex.quote(registry_check)") < workflow.index("{compose} up -d")
