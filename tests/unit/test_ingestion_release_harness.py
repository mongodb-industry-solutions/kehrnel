"""Acceptance tooling must reject drift and cannot turn missing coverage green."""

import hashlib
import json
import zipfile

import pytest

from scripts.openehr_ingestion.corpus import (
    Case,
    curl_payload,
    inventory,
    load_manifest,
    read_source,
    template_id,
)
from scripts.openehr_ingestion.lifecycle import difference_paths, localhost_url, pointer
from scripts.openehr_ingestion.server import local_mongo_uri
from scripts.openehr_ingestion.upgrade import normalized_party_encoding


def opt(tid="Neutral.template", marker="a"):
    return f'<template xmlns="http://schemas.openehr.org/v1"><template_id><value>{tid}</value></template_id><definition>{marker}</definition></template>'.encode()


def source(tmp_path, name, data):
    (tmp_path / name).write_bytes(data)
    return {"path": name, "sha256": hashlib.sha256(data).hexdigest()}


def test_same_id_revisions_are_separate_and_identical_exports_deduplicate(tmp_path):
    archive = tmp_path / "templates.zip"
    with zipfile.ZipFile(archive, "w") as z:
        z.writestr("first.opt", opt())
        z.writestr("duplicate.opt", opt())
        z.writestr("changed.opt", opt(marker="b"))
        z.writestr("../../not-extracted.opt", opt("Other.template"))
        z.writestr("__MACOSX/metadata.opt", b"ignored")
    result = inventory([archive])
    assert (
        result["files"],
        result["distinct_ids"],
        result["distinct_definitions"],
        result["conflicting_ids"],
    ) == (4, 2, 3, 1)
    assert len(result["groups"]) == 2
    for group in result["groups"]:
        assert len({r["template_id"] for r in group}) == len(group)
    assert list(tmp_path.iterdir()) == [archive]
    assert "no payload" in result["coverage"]


def test_pinned_source_change_and_entity_xml_are_rejected(tmp_path):
    src = source(tmp_path, "fixture.opt", opt())
    assert read_source(src, tmp_path) == opt()
    (tmp_path / "fixture.opt").write_bytes(opt(marker="changed"))
    with pytest.raises(ValueError, match="digest"):
        read_source(src, tmp_path)
    with pytest.raises(ValueError, match="DTD"):
        template_id(b'<!DOCTYPE x [<!ENTITY x SYSTEM "file:///private">]>' + opt())


def test_inventory_without_payload_is_not_a_green_acceptance_manifest(tmp_path):
    p = tmp_path / "manifest.json"
    p.write_text(
        json.dumps(
            {"schema": "openehr-ingestion-corpus/v1", "templates": [], "cases": []}
        )
    )
    with pytest.raises(ValueError, match="No payload"):
        load_manifest(p)


@pytest.mark.parametrize(
    "expected_error", [{}, {"status": 200}, {"status": 500}, {"status": "422"}]
)
def test_negative_oracle_requires_explicit_client_rejection(expected_error):
    with pytest.raises(ValueError, match="4xx"):
        Case("empty", "Neutral.template", opt(), {}, expected_error=expected_error)


def test_curl_is_data_never_a_command(tmp_path):
    p = tmp_path / "request.txt"
    marker = tmp_path / "executed"
    p.write_text(
        'curl https://untrusted.invalid --data \'{"example":"$(touch '
        + str(marker)
        + ")\"}'"
    )
    result = curl_payload(p)
    assert result["example"].startswith("$(touch")
    assert not marker.exists()
    p.write_text("curl http://localhost --data @/etc/passwd")
    with pytest.raises(ValueError, match="file references"):
        curl_payload(p)


@pytest.mark.parametrize(
    "url",
    [
        "https://example.org",
        "http://example.org",
        "http://127.0.0.1@evil.invalid",
        "http://127.0.0.1?env=live",
        "file:///tmp/server",
        "http://169.254.169.254",
    ],
)
def test_runner_cannot_write_to_remote_or_credentialed_target(url):
    with pytest.raises(ValueError):
        localhost_url(url)


@pytest.mark.parametrize(
    "uri",
    [
        "mongodb+srv://example",
        "mongodb://user:secret@localhost",
        "mongodb://localhost,example",
        "mongodb://example",
    ],
)
def test_snapshot_cannot_read_nonlocal_database(uri):
    with pytest.raises(ValueError):
        local_mongo_uri(uri)


def test_comparison_preserves_false_zero_null_and_precision():
    assert difference_paths({"x": 0}, {"x": 0.0}) == []
    assert difference_paths({"x": False}, {"x": 0}) == ["/x"]
    assert difference_paths({"x": None}, {}) == ["/x"]
    assert difference_paths(
        {"t": "2026-01-01T01:00:00+01:00"}, {"t": "2026-01-01T00:00:00Z"}
    ) == ["/t"]
    assert pointer({"a/b": {"~": [7]}}, "/a~1b/~0/0") == 7
    assert pointer({"": 9}, "/") == 9


def test_upgrade_exception_is_exact_and_lossless():
    assert normalized_party_encoding(
        {"composer": [{"|raw": {"_type": "PARTY_IDENTIFIED", "name": "Example"}}]}
    ) == {"composer": [{"|name": "Example"}]}
    assert normalized_party_encoding(
        {"c/composer|raw": {"_type": "PARTY_IDENTIFIED", "name": "Example"}}
    ) == {"c/composer|name": "Example"}
    assert normalized_party_encoding({"c/subject|raw": {"_type": "PARTY_SELF"}}) == {
        "c/subject|_type": "PARTY_SELF"
    }
    extended = {
        "|raw": {
            "_type": "PARTY_IDENTIFIED",
            "name": "Example",
            "external_ref": {"id": "retained"},
        }
    }
    assert normalized_party_encoding(extended) == extended
    clinical = {"|raw": {"_type": "DV_IDENTIFIER", "id": ""}}
    assert normalized_party_encoding(clinical) == clinical


def test_reference_import_removes_only_the_new_composition_uid():
    from scripts.openehr_ingestion.reference import without_root_uid

    flat = {
        "example/_uid": "new-root",
        "example/entry:0/_uid": "authored-entry",
        "example/entry:0/value": 0,
    }
    assert without_root_uid(flat, "FLAT") == {
        "example/entry:0/_uid": "authored-entry",
        "example/entry:0/value": 0,
    }
    structured = {
        "example": {"_uid": ["new-root"], "entry": [{"_uid": ["authored-entry"]}]}
    }
    assert without_root_uid(structured, "STRUCTURED") == {
        "example": {"entry": [{"_uid": ["authored-entry"]}]}
    }
    assert "_uid" in structured["example"]


def test_differential_oracle_reimports_the_same_wire_payload(tmp_path):
    import httpx

    from scripts.openehr_ingestion.reference import probe_template

    original = {
        "_type": "COMPOSITION",
        "uid": {"value": "reference::system::1"},
        "clinical": 7,
        "optional_metadata": "reference export omits this",
    }
    reimported = {
        "_type": "COMPOSITION",
        "uid": {"value": "other::system::1"},
        "clinical": 7,
    }

    class Reference:
        def __init__(self):
            self.posts = []

        def upload(self, *args):
            pass

        def new_ehr(self):
            return "local-test-ehr"

        def request(self, method, path, **kwargs):
            if path.endswith("/example"):
                return httpx.Response(200, json=original)
            if method == "POST":
                self.posts.append(kwargs["json"])
                return httpx.Response(
                    201,
                    json=original
                    if len(self.posts) == 1
                    else {"example": {"clinical": [7]}},
                    headers={"etag": "other::system::1"},
                )
            if kwargs.get("params", {}).get("format") == "JSON":
                return httpx.Response(200, json=reimported)
            return httpx.Response(200, json={"example": {"clinical": [7]}})

    class Candidate:
        def __init__(self, changed=False):
            self.posts = []
            self.changed = changed

        def upload(self, *args):
            pass

        def new_ehr(self):
            return "local-test-ehr"

        def request(self, method, path, **kwargs):
            self.posts.append(kwargs["json"])
            return httpx.Response(
                201, json={**reimported, "clinical": 8 if self.changed else 7}
            )

    item = {
        "template_id": "Neutral.template",
        "source": source(tmp_path, "test.opt", opt()),
    }
    item["source"]["path"] = str(tmp_path / "test.opt")
    reference = Reference()
    candidate = Candidate()
    row = probe_template(candidate, reference, item)
    assert row["status"] == "passed"
    assert reference.posts[1:] == candidate.posts
    assert all(
        "/optional_metadata" in f["reference_roundtrip_difference_paths"]
        for f in row["formats"]
    )
    changed = probe_template(Candidate(changed=True), Reference(), item)
    assert changed["status"] == "failed"
    assert all(f["difference_paths"] == ["/clinical"] for f in changed["formats"])
