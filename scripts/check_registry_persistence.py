#!/usr/bin/env python3
"""Read-only preflight: do not replace a container with incompatible registry storage."""
from __future__ import annotations

import argparse
import hashlib
import json
import os
import posixpath
import subprocess
from pathlib import PurePosixPath


class RegistryPersistenceError(RuntimeError):
    pass


def _environment(config):
    values = {}
    for entry in config.get("Env") or []:
        key, separator, value = entry.partition("=")
        if separator:
            values[key] = value
    return values


def _location(config, environment=None):
    if config.get("Cmd") != ["kehrnel-api"] or config.get("Entrypoint"):
        raise RegistryPersistenceError("Cannot verify registry configuration for this container command; review it before replacement.")
    env = _environment(config) if environment is None else environment
    backend = (env.get("KEHRNEL_REGISTRY_BACKEND") or "file").strip().lower()
    if backend == "mongodb":
        uri = env.get("KEHRNEL_REGISTRY_MONGODB_URI") or env.get("CORE_MONGODB_URL")
        if not uri:
            raise RegistryPersistenceError("MongoDB registry configuration has no URI; the application would fall back to a file registry.")
        # Compare exact configured targets without exposing credentials in diagnostics.
        return backend, hashlib.sha256(uri.encode()).hexdigest(), env.get("KEHRNEL_REGISTRY_DATABASE") or "kehrnel_registry"
    if backend != "file":
        raise RegistryPersistenceError("Unsupported registry backend; review it before replacement.")
    workdir = config.get("WorkingDir") or "/"
    path = env.get("KEHRNEL_REGISTRY_PATH") or ".kehrnel_registry.json"
    return backend, posixpath.normpath(posixpath.join(workdir, path))


def _file_storage(path, mounts):
    registry = PurePosixPath(path)
    if not registry.is_absolute():
        raise RegistryPersistenceError("The registry path could not be resolved to an absolute location.")
    enclosing = []
    for mount in mounts:
        destination = PurePosixPath(mount.get("Destination") or "")
        if destination.is_absolute() and (destination == registry or destination in registry.parents):
            enclosing.append((destination, mount))
    if not enclosing:
        raise RegistryPersistenceError("The file registry is in the container writable layer. Migrate the existing registry to durable storage before replacing the container.")
    destination, mount = max(enclosing, key=lambda pair: len(pair[0].parts))
    if destination == registry or not mount.get("RW", False):
        raise RegistryPersistenceError("The registry needs a writable directory mount so its atomic file replacements remain durable.")
    relative = str(registry.relative_to(destination))
    if mount.get("Type") == "volume" and mount.get("Name"):
        return "volume", mount["Name"], relative
    if mount.get("Type") == "bind" and mount.get("Source") and os.path.isabs(mount["Source"]):
        return "bind", os.path.realpath(mount["Source"]), relative
    raise RegistryPersistenceError("The registry mount must be a named volume or an absolute host directory; anonymous and temporary storage are refused.")


def _compose_mounts(compose, service):
    mounts = []
    for volume in service.get("volumes") or []:
        source = volume.get("source")
        specification = (compose.get("volumes") or {}).get(source) or {}
        name = specification.get("name")
        if not name and source and compose.get("name"):
            name = f"{compose['name']}_{source}"
        mounts.append({"Type": volume.get("type"), "Destination": volume.get("target"),
            "Source": source, "Name": name if volume.get("type") == "volume" else None,
            "RW": not volume.get("read_only", False)})
    return mounts


def check_registry_storage(compose, service_name, image, current=None):
    service = (compose.get("services") or {}).get(service_name)
    if not isinstance(service, dict):
        raise RegistryPersistenceError("The requested backend service is missing from the deployment configuration.")
    config = dict(image.get("Config") or {})
    environment = _environment(config)
    for key, value in (service.get("environment") or {}).items():
        if value is None:
            environment.pop(key, None)
        else:
            environment[key] = str(value)
    if service.get("working_dir") is not None:
        config["WorkingDir"] = service["working_dir"]
    if service.get("command") is not None:
        config["Cmd"] = service["command"]
    if service.get("entrypoint") is not None:
        config["Entrypoint"] = service["entrypoint"]
    target = _location(config, environment)
    target_storage = _file_storage(target[1], _compose_mounts(compose, service)) if target[0] == "file" else target
    if current is not None:
        existing = _location(current.get("Config") or {})
        existing_storage = _file_storage(existing[1], current.get("Mounts") or []) if existing[0] == "file" else existing
        if existing_storage != target_storage:
            raise RegistryPersistenceError("The deployment would change registry storage. Complete and verify an explicit registry migration before replacement.")
    return {"ok": True, "registry_backend": target[0], "registry_storage_compatible": True}


def _command(arguments):
    try:
        result = subprocess.run(arguments, capture_output=True, text=True, timeout=20)
    except (OSError, subprocess.TimeoutExpired) as exc:
        raise RegistryPersistenceError("Deployment configuration inspection is unavailable; container replacement is refused.") from exc
    if result.returncode:
        # Docker configuration output can contain secrets. Never echo it or stderr.
        raise RegistryPersistenceError("Could not inspect deployment configuration; container replacement is refused.")
    return result.stdout


def _json_command(arguments):
    try:
        return json.loads(_command(arguments))
    except (TypeError, ValueError) as exc:
        raise RegistryPersistenceError("Deployment configuration inspection returned invalid JSON.") from exc


def inspect_deployment(compose_files, service_name):
    command = ["docker", "compose"]
    for path in compose_files:
        command.extend(["-f", path])
    command.extend(["--profile", "api"])
    compose = _json_command([*command, "config", "--format", "json"])
    service = (compose.get("services") or {}).get(service_name) or {}
    if not service.get("image"):
        raise RegistryPersistenceError("An immutable release image must be supplied before inspecting registry storage.")
    images = _json_command(["docker", "image", "inspect", service["image"]])
    ids = _command([*command, "ps", "--all", "--quiet", service_name]).split()
    if len(ids) > 1 or not isinstance(images, list) or len(images) != 1:
        raise RegistryPersistenceError("Registry inspection requires one backend service container and one release image.")
    current = _json_command(["docker", "inspect", ids[0]]) if ids else None
    if current is not None and (not isinstance(current, list) or len(current) != 1):
        raise RegistryPersistenceError("Could not identify the existing registry container.")
    return check_registry_storage(compose, service_name, images[0], current[0] if current else None)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--compose-file", action="append", required=True)
    parser.add_argument("--service", default="kehrnel-api")
    args = parser.parse_args()
    try:
        print(json.dumps(inspect_deployment(args.compose_file, args.service), sort_keys=True))
    except RegistryPersistenceError as exc:
        parser.exit(1, f"Registry persistence check failed: {exc}\n")


if __name__ == "__main__":
    main()
