"""Run a complete composition lifecycle on a disposable localhost REST server."""

from __future__ import annotations

import ipaddress
from copy import deepcopy
from time import perf_counter
from urllib.parse import quote, urlsplit
from uuid import uuid4

import httpx

from .corpus import Case, digest

MEDIA = {
    "CANONICAL": "application/json",
    "STRUCTURED": "application/openehr.wt.structured+json",
    "FLAT": "application/openehr.wt.flat+json",
}


def localhost_url(url: str) -> str:
    parsed = urlsplit(url)
    if (
        parsed.scheme != "http"
        or parsed.username
        or parsed.password
        or parsed.query
        or parsed.fragment
    ):
        raise ValueError("Use a plain disposable localhost HTTP base URL")
    host = parsed.hostname
    if host != "localhost":
        try:
            if not ipaddress.ip_address(host or "").is_loopback:
                raise ValueError("The test runner cannot write to a non-local server")
        except ValueError as exc:
            raise ValueError(
                "The test runner cannot write to a non-local server"
            ) from exc
    return url.rstrip("/")


def canonical_values(value):
    """Only the composition UID is assigned by this POST; preserve every other field."""
    result = deepcopy(value)
    result.pop("uid", None)
    return result


def pointer(value, path):
    if path and not path.startswith("/"):
        raise ValueError("Invalid JSON pointer")
    for token in path[1:].split("/") if path else []:
        token = token.replace("~1", "/").replace("~0", "~")
        value = value[int(token)] if isinstance(value, list) else value[token]
    return value


def difference_paths(left, right, path=""):
    if type(left) is not type(right):
        # JSON numbers have one semantic numeric domain; bool must stay distinct.
        if (
            not isinstance(left, bool)
            and not isinstance(right, bool)
            and isinstance(left, (int, float))
            and isinstance(right, (int, float))
            and left == right
        ):
            return []
        return [path or "/"]
    if isinstance(left, dict):
        return [path + "/" + str(k) for k in left.keys() ^ right.keys()] + [
            p
            for k in left.keys() & right.keys()
            for p in difference_paths(left[k], right[k], path + "/" + str(k))
        ]
    if isinstance(left, list):
        return ([path + "/length"] if len(left) != len(right) else []) + [
            p
            for i, (a, b) in enumerate(zip(left, right))
            for p in difference_paths(a, b, path + "/" + str(i))
        ]
    return [] if left == right else [path or "/"]


def error_contract(response):
    try:
        detail = response.json().get("detail", {})
    except (ValueError, AttributeError):
        detail = {}
    if not isinstance(detail, dict):
        detail = {}
    paths = [detail["path"]] if "path" in detail else []
    paths += [
        i["path"]
        for i in detail.get("issues", [])
        if isinstance(i, dict) and "path" in i
    ]
    return {"status": response.status_code, "code": detail.get("code"), "paths": paths}


class AcceptanceError(AssertionError):
    pass


class Target:
    def __init__(self, base_url, *, headers=None):
        self.base_url = localhost_url(base_url)
        self.http = httpx.Client(
            base_url=self.base_url,
            timeout=60,
            headers=headers or {},
            follow_redirects=False,
            trust_env=False,
        )
        self.templates = {}

    def close(self):
        self.http.close()

    def request(self, method, path, **kwargs):
        # Absolute URLs/redirects from fixture content can never choose the target.
        if not path.startswith("/") or path.startswith("//"):
            raise ValueError("Expected a relative API resource path")
        return self.http.request(method, self.base_url + path, **kwargs)

    def upload(self, tid, opt):
        sha = digest(opt)
        if tid in self.templates:
            if self.templates[tid] != sha:
                raise AcceptanceError(
                    "Conflicting OPT versions require separate disposable test runs"
                )
            return
        response = self.request(
            "POST",
            "/definition/template/adl1.4",
            content=opt,
            headers={"Content-Type": "application/xml"},
        )
        if response.status_code == 409:
            existing = self.request(
                "GET",
                "/definition/template/adl1.4/" + quote(tid, safe=""),
                headers={"Accept": "application/xml"},
            )
            if existing.status_code != 200 or digest(existing.content) != sha:
                raise AcceptanceError(
                    "Existing template differs; use a fresh disposable database"
                )
        elif response.status_code not in (200, 201):
            raise AcceptanceError(
                "Template upload returned " + str(response.status_code)
            )
        self.templates[tid] = sha

    def new_ehr(self):
        uid = str(uuid4())
        response = self.request("PUT", "/ehr/" + uid)
        if response.status_code not in (200, 201, 204):
            raise AcceptanceError("EHR creation returned " + str(response.status_code))
        return uid

    def query_rows(self, ehr):
        query = f"SELECT c/uid/value FROM EHR e CONTAINS COMPOSITION c WHERE e/ehr_id/value = '{ehr}'"
        response = self.request("POST", "/query/aql", json={"q": query})
        if response.status_code != 200:
            raise AcceptanceError(
                "Post-ingestion query returned " + str(response.status_code)
            )
        return response.json().get("rows", [])

    def run(self, case: Case, *, snapshot=None, lifecycle=True):
        started = perf_counter()
        row = {
            "id": case.id,
            "template_id": case.template_id,
            "template_sha256": digest(case.opt),
            "source": case.source,
            "input_format": case.format,
            "steps": [],
            "status": "failed",
        }
        step = "upload"
        try:
            self.upload(case.template_id, case.opt)
            row["steps"].append(step)
            step = "create-ehr"
            ehr = self.new_ehr()
            row["steps"].append(step)
            root = "/ehr/" + ehr + "/composition"
            before = snapshot() if snapshot else None
            query_before = self.query_rows(ehr)
            step = "create"
            response = self.request(
                "POST",
                root,
                json=case.payload,
                params={"format": case.format, "templateId": case.template_id},
                headers={
                    "Content-Type": MEDIA[case.format],
                    "Accept": "application/json",
                    "Prefer": "return=representation",
                },
            )
            if case.expected_error is not None:
                actual = error_contract(response)
                for key, expected in case.expected_error.items():
                    if key == "path":
                        if expected not in actual["paths"]:
                            raise AcceptanceError(
                                "Rejection did not identify the expected path"
                            )
                    elif actual.get(key) != expected:
                        raise AcceptanceError("Rejection contract differs at " + key)
                if self.query_rows(ehr) != query_before:
                    raise AcceptanceError(
                        "Rejected input created a queryable composition"
                    )
                if snapshot and snapshot() != before:
                    raise AcceptanceError(
                        "Rejected input changed persisted records or audit"
                    )
                row.update(status="passed", outcome="expected rejection", error=actual)
                row["steps"].append(
                    "atomic-rejection" if snapshot else "rejection-query-check"
                )
                return row
            if response.status_code != 201:
                row["error"] = error_contract(response)
                raise AcceptanceError(
                    "Composition creation returned " + str(response.status_code)
                )
            original = response.json()
            uid = original.get("uid", {}).get("value")
            if not uid:
                raise AcceptanceError("Created composition has no version UID")
            diff = difference_paths(case.expected, canonical_values(original))
            if diff:
                row["difference_paths"] = diff[:30]
                raise AcceptanceError(
                    "Canonical write response differs from independent oracle"
                )
            if response.headers.get("etag", "").strip('"') != uid:
                raise AcceptanceError("ETag does not identify the created version")
            row["steps"].append("canonical-oracle")
            step = "read-back"
            before_reads = snapshot() if snapshot else None
            from kehrnel.engine.domains.openehr.simplified import (
                SimplifiedCompositionCodec,
            )

            codec = SimplifiedCompositionCodec.from_opt(case.opt.decode())
            for format, media in MEDIA.items():
                read = self.request(
                    "GET", root + "/" + quote(uid, safe=""), headers={"Accept": media}
                )
                if read.status_code != 200 or not read.headers.get(
                    "content-type", ""
                ).startswith(media):
                    raise AcceptanceError(format + " retrieval failed")
                if read.headers.get("etag") != response.headers.get("etag"):
                    raise AcceptanceError(format + " retrieval changed ETag")
                data = read.json()
                if format == "CANONICAL":
                    restored = data
                else:
                    restored = codec.decode(data, format=format)
                    if format == "STRUCTURED":
                        for path, expected in (case.checks or {}).items():
                            if pointer(data, path) != expected:
                                raise AcceptanceError(
                                    "Independent STRUCTURED assertion failed at " + path
                                )
                diff = difference_paths(original, restored)
                if diff:
                    row["difference_paths"] = diff[:30]
                    raise AcceptanceError(
                        format + " retrieval changed canonical values"
                    )
                row["steps"].append("read-" + format.lower())
            if snapshot and snapshot() != before_reads:
                raise AcceptanceError(
                    "Read-only format conversion changed persisted data"
                )
            step = "query"
            if [uid] not in self.query_rows(ehr):
                raise AcceptanceError("Created version is absent from the EHR query")
            row["steps"].append(step)
            if lifecycle:
                step = "update"
                updated = self.request(
                    "PUT",
                    root + "/" + uid.split("::")[0],
                    json=case.payload,
                    params={"format": case.format, "templateId": case.template_id},
                    headers={
                        "Content-Type": MEDIA[case.format],
                        "Accept": "application/json",
                        "Prefer": "return=representation",
                        "If-Match": response.headers["etag"],
                    },
                )
                if updated.status_code != 200:
                    raise AcceptanceError("Update returned " + str(updated.status_code))
                if difference_paths(case.expected, canonical_values(updated.json())):
                    raise AcceptanceError("Update changed independent canonical values")
                newer = updated.json()["uid"]["value"]
                if newer == uid:
                    raise AcceptanceError("Update did not produce a new version")
                row["steps"].append(step)
                step = "stale-update"
                stale_before = snapshot() if snapshot else None
                stale = self.request(
                    "PUT",
                    root + "/" + uid.split("::")[0],
                    json=case.payload,
                    params={"format": case.format, "templateId": case.template_id},
                    headers={
                        "Content-Type": MEDIA[case.format],
                        "If-Match": response.headers["etag"],
                    },
                )
                if stale.status_code != 412 or (
                    snapshot and snapshot() != stale_before
                ):
                    raise AcceptanceError("Stale update was not rejected atomically")
                row["steps"].append(step)
                step = "history"
                historic = self.request(
                    "GET",
                    root + "/" + quote(uid, safe=""),
                    headers={"Accept": MEDIA["STRUCTURED"]},
                )
                if historic.status_code != 200 or difference_paths(
                    original, codec.decode(historic.json())
                ):
                    raise AcceptanceError(
                        "Historical STRUCTURED retrieval changed the first version"
                    )
                row["steps"].append(step)
                step = "delete"
                deleted = self.request("DELETE", root + "/" + quote(newer, safe=""))
                if deleted.status_code != 204:
                    raise AcceptanceError("Delete failed")
                retained = self.request("GET", root + "/" + quote(uid, safe=""))
                if retained.status_code != 200 or retained.json() != original:
                    raise AcceptanceError("Delete lost the historical version")
                row["steps"].append(step)
            row["status"] = "passed"
        except (
            AcceptanceError,
            ValueError,
            KeyError,
            TypeError,
            httpx.HTTPError,
        ) as exc:
            row.update(failed_step=step, error_type=type(exc).__name__)
            # No response bodies or submitted values in the report.
            if isinstance(exc, AcceptanceError):
                row["reason"] = str(exc)
        finally:
            row["duration_ms"] = round((perf_counter() - started) * 1000, 3)
        return row
