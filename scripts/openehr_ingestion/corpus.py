"""Versioned OPT inventory and payload manifests; never execute supplied curl."""

from __future__ import annotations

import hashlib
import json
import shlex
import zipfile
from collections import defaultdict
from dataclasses import dataclass
from pathlib import Path
from xml.etree import ElementTree as ET

MAX_FILE = 16 * 1024 * 1024
MAX_TOTAL = 256 * 1024 * 1024
NS = "{http://schemas.openehr.org/v1}"


def digest(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def read_source(source: dict, root: Path) -> bytes:
    """Read a bounded, pinned file or ZIP entry without extracting an archive."""
    path = (root / source["path"]).resolve()
    if source.get("entry") is not None:
        with zipfile.ZipFile(path) as archive:
            info = archive.getinfo(source["entry"])
            if info.is_dir() or info.file_size > MAX_FILE:
                raise ValueError("Invalid or oversized archive member")
            data = archive.read(info)
    else:
        if not path.is_file() or path.stat().st_size > MAX_FILE:
            raise ValueError("Missing or oversized corpus file")
        data = path.read_bytes()
    if len(data) > MAX_FILE or digest(data) != source["sha256"]:
        raise ValueError("Corpus source digest mismatch")
    return data


def template_id(data: bytes) -> str:
    if b"<!DOCTYPE" in data.upper() or b"<!ENTITY" in data.upper():
        raise ValueError("DTD/entity declarations are not accepted")
    tree = ET.fromstring(data)
    value = tree.findtext(f"{NS}template_id/{NS}value")
    if not value:
        raise ValueError("Not an operational template with an exact template ID")
    return value


def inventory(paths: list[Path]) -> dict:
    rows, rejected, total = [], [], 0
    for path in paths:
        if path.suffix.lower() == ".zip":
            with zipfile.ZipFile(path) as archive:
                sources = [
                    ({"path": str(path.resolve()), "entry": i.filename}, i.file_size)
                    for i in archive.infolist()
                    if not i.is_dir()
                    and "__MACOSX" not in Path(i.filename).parts
                    and i.filename.lower().endswith((".opt", ".xml"))
                ]
                for source, size in sources:
                    total += size
                    if size > MAX_FILE or total > MAX_TOTAL:
                        raise ValueError("Corpus exceeds bounded input size")
                    data = archive.read(source["entry"])
                    try:
                        rows.append(
                            {
                                "template_id": template_id(data),
                                "source": {**source, "sha256": digest(data)},
                            }
                        )
                    except (ValueError, ET.ParseError) as exc:
                        rejected.append({"source": source, "error": type(exc).__name__})
        else:
            candidates = sorted(path.rglob("*")) if path.is_dir() else [path]
            for file in candidates:
                if not file.is_file() or file.suffix.lower() not in (".opt", ".xml"):
                    continue
                total += file.stat().st_size
                if file.stat().st_size > MAX_FILE or total > MAX_TOTAL:
                    raise ValueError("Corpus exceeds bounded input size")
                data = file.read_bytes()
                source = {"path": str(file.resolve()), "sha256": digest(data)}
                try:
                    rows.append({"template_id": template_id(data), "source": source})
                except (ValueError, ET.ParseError) as exc:
                    rejected.append({"source": source, "error": type(exc).__name__})
    unique = {}
    versions = defaultdict(list)
    for row in rows:
        sha = row["source"]["sha256"]
        if sha not in unique:
            unique[sha] = row
            versions[row["template_id"]].append(sha)
    # Same-ID revisions cannot silently replace one another in a test server.
    groups = []
    for index in range(max(map(len, versions.values()), default=0)):
        groups.append(
            [
                unique[versions[key][index]]
                for key in sorted(versions)
                if index < len(versions[key])
            ]
        )
    return {
        "schema": "openehr-template-inventory/v1",
        "files": len(rows),
        "distinct_ids": len(versions),
        "distinct_definitions": len(unique),
        "duplicate_files": len(rows) - len(unique),
        "conflicting_ids": sum(len(items) > 1 for items in versions.values()),
        "groups": groups,
        "rejected": rejected,
        "coverage": "template inventory only; no payload or HTTP acceptance implied",
    }


def curl_payload(path: Path) -> dict:
    """Extract literal JSON from a curl example; ignore its URL and never run it."""
    if path.stat().st_size > MAX_FILE:
        raise ValueError("Oversized curl example")
    tokens = shlex.split(path.read_text())
    candidates = [
        tokens[i + 1]
        for i, token in enumerate(tokens[:-1])
        if token in ("-d", "--data", "--data-raw", "--data-binary")
    ]
    if len(candidates) != 1 or candidates[0].startswith("@"):
        raise ValueError(
            "Expected one literal JSON body; file references are not executed"
        )
    data = json.loads(candidates[0])
    if not isinstance(data, dict):
        raise TypeError("Expected a JSON object")
    return data


@dataclass
class Case:
    id: str
    template_id: str
    opt: bytes
    payload: dict
    format: str = "STRUCTURED"
    expected: dict | None = None
    expected_error: dict | None = None
    checks: dict | None = None
    source: str = "independent fixture"

    def __post_init__(self):
        if not isinstance(self.payload, dict) or (
            self.expected is not None and not isinstance(self.expected, dict)
        ):
            raise ValueError(
                "Composition inputs and canonical expectations must be objects"
            )
        if self.expected_error is not None and not (
            isinstance(self.expected_error, dict)
            and isinstance(self.expected_error.get("status"), int)
            and 400 <= self.expected_error["status"] < 500
        ):
            raise ValueError("Negative cases require an explicit 4xx expectation")
        if self.format not in ("STRUCTURED", "FLAT", "CANONICAL"):
            raise ValueError("Unknown composition format")
        if (self.expected is None) == (self.expected_error is None):
            raise ValueError(
                "Case requires an independent canonical oracle OR an expected error"
            )
        if template_id(self.opt) != self.template_id:
            raise ValueError("Case template identity mismatch")


def load_manifest(path: Path) -> list[Case]:
    document = json.loads(path.read_text())
    if document.get("schema") != "openehr-ingestion-corpus/v1":
        raise ValueError("Unknown ingestion manifest schema")
    templates, ids, result = {}, set(), []
    for item in document["templates"]:
        data = read_source(item["source"], path.parent)
        if item["id"] in templates or template_id(data) != item["template_id"]:
            raise ValueError("Duplicate or conflicting manifest template")
        templates[item["id"]] = (item["template_id"], data)
    for item in document["cases"]:
        if item["id"] in ids:
            raise ValueError("Duplicate case ID")
        ids.add(item["id"])
        tid, opt = templates[item["template"]]
        expected = (
            json.loads(read_source(item["expected_canonical"], path.parent))
            if item.get("expected_canonical")
            else None
        )
        result.append(
            Case(
                item["id"],
                tid,
                opt,
                json.loads(read_source(item["input"], path.parent)),
                item.get("format", "STRUCTURED"),
                expected,
                item.get("expected_error"),
                item.get("structured_checks"),
                item.get("source", "private supplied fixture"),
            )
        )
    if not result:
        raise ValueError(
            "No payload cases; template inventory is not an acceptance test"
        )
    return result
