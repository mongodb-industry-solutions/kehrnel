"""Independent example/serialization probe against a pinned localhost reference.

A generated example must be accepted by the reference before it becomes a
comparison input. Outcomes are recorded separately; this is not certification.
"""

from copy import deepcopy
from pathlib import Path
from urllib.parse import quote

import httpx

from .corpus import read_source
from .lifecycle import (
    MEDIA,
    AcceptanceError,
    Target,
    canonical_values,
    difference_paths,
    error_contract,
)


def without_root_uid(payload, format):
    """Only a newly assigned composition UID is omitted; nested UIDs survive."""
    result = deepcopy(payload)
    if format == "FLAT":
        return {
            k: v
            for k, v in result.items()
            if not (k.count("/") == 1 and k.endswith("/_uid"))
        }
    for value in result.values():
        if isinstance(value, dict):
            value.pop("_uid", None)
    return result


def probe_template(candidate, reference, item):
    tid, source = item["template_id"], item["source"]
    opt = read_source(source, Path("/"))
    row = {
        "template_sha256": source["sha256"],
        "template_id": tid,
        "status": "failed",
        "stage": "candidate-upload",
    }
    try:
        candidate.upload(tid, opt)
        row["candidate_upload"] = "passed"
        row["stage"] = "reference-upload"
        reference.upload(tid, opt)
        row["reference_upload"] = "passed"
        row["stage"] = "reference-example"
        example = reference.request(
            "GET",
            "/definition/template/adl1.4/" + quote(tid, safe="") + "/example",
            params={"format": "JSON"},
        )
        if example.status_code != 200:
            row["http_status"] = example.status_code
            return row
        authored = example.json()
        authored.pop("uid", None)
        ehr = reference.new_ehr()
        root = "/ehr/" + ehr + "/composition"
        row["stage"] = "reference-admission"
        create = reference.request(
            "POST",
            root,
            json=authored,
            headers={
                "Content-Type": "application/json",
                "Prefer": "return=representation",
            },
        )
        if create.status_code != 201:
            row["http_status"] = create.status_code
            return row
        original = create.json()
        uid = original["uid"]["value"]
        expected = canonical_values(original)
        row["stage"] = "candidate-comparison"
        outcomes = []
        for format in ("CANONICAL", "STRUCTURED", "FLAT"):
            read = reference.request(
                "GET",
                root + "/" + quote(uid, safe=""),
                params={"format": "JSON" if format == "CANONICAL" else format},
                headers={"Accept": "application/json"},
            )
            outcome = {"format": format, "status": "failed"}
            outcomes.append(outcome)
            if read.status_code != 200:
                outcome.update(stage="reference-read", http_status=read.status_code)
                continue
            payload = read.json()
            if format == "CANONICAL":
                payload.pop("uid", None)
            else:
                payload = without_root_uid(payload, format)
            # A reference export may itself omit optional canonical metadata.
            # Compare both systems admitting the SAME wire payload; separately
            # report loss in the reference's own export/import cycle.
            reference_ehr = reference.new_ehr()
            reference_copy = reference.request(
                "POST",
                "/ehr/" + reference_ehr + "/composition",
                json=payload,
                params={
                    "format": "JSON" if format == "CANONICAL" else format,
                    "templateId": tid,
                },
                headers={
                    "Content-Type": "application/json",
                    "Accept": "application/json",
                    "Prefer": "return=representation",
                },
            )
            if reference_copy.status_code != 201:
                outcome.update(
                    stage="reference-reimport", http_status=reference_copy.status_code
                )
                continue
            # EHRbase's format query parameter also selects the POST response
            # representation, even with Accept: application/json. Fetch canonical
            # explicitly; comparing a simplified POST body to canonical is invalid.
            reference_uid = reference_copy.headers.get("etag", "").strip('"')
            if not reference_uid:
                outcome.update(stage="reference-reimport", error="missing-etag")
                continue
            canonical_read = reference.request(
                "GET",
                "/ehr/"
                + reference_ehr
                + "/composition/"
                + quote(reference_uid, safe=""),
                params={"format": "JSON"},
                headers={"Accept": "application/json"},
            )
            if (
                canonical_read.status_code != 200
                or canonical_read.json().get("_type") != "COMPOSITION"
            ):
                outcome.update(
                    stage="reference-canonical-read",
                    http_status=canonical_read.status_code,
                )
                continue
            wire_expected = canonical_values(canonical_read.json())
            reference_diffs = difference_paths(expected, wire_expected)
            if reference_diffs:
                outcome["reference_roundtrip_difference_paths"] = reference_diffs[:40]
            target_ehr = candidate.new_ehr()
            result = candidate.request(
                "POST",
                "/ehr/" + target_ehr + "/composition",
                json=payload,
                params={"format": format, "templateId": tid},
                headers={
                    "Content-Type": MEDIA[format],
                    "Accept": "application/json",
                    "Prefer": "return=representation",
                },
            )
            if result.status_code != 201:
                outcome.update(
                    stage="candidate-admission", error=error_contract(result)
                )
                continue
            diffs = difference_paths(wire_expected, canonical_values(result.json()))
            if diffs:
                outcome.update(
                    stage="canonical-comparison", difference_paths=diffs[:40]
                )
            else:
                outcome["status"] = "passed"
        row["formats"] = outcomes
        row["status"] = (
            "passed" if all(x["status"] == "passed" for x in outcomes) else "failed"
        )
        return row
    except (AcceptanceError, ValueError, KeyError, TypeError, httpx.HTTPError) as exc:
        # Customer data may occur in exception messages: retain the type only.
        row["error_type"] = type(exc).__name__
        return row


def main():
    import argparse
    import json
    from collections import Counter
    from zipfile import ZipFile

    from .corpus import digest, template_id

    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--sdk-jar", type=Path, required=True)
    parser.add_argument("--candidate-url", required=True)
    parser.add_argument("--reference-url", required=True)
    parser.add_argument("--report", type=Path, required=True)
    parser.add_argument(
        "--group",
        type=int,
        default=0,
        help="Conflicting same-ID revisions require separate empty servers",
    )
    args = parser.parse_args()
    expected = "2e8bf603e7b52358a2d67ef4f88fdaeab1f1720643147db220b3c23d466671e8"
    if digest(args.sdk_jar.read_bytes()) != expected:
        parser.error("SDK test-data 2.37.0 archive digest does not match the pin")
    rows = []
    candidate = Target(args.candidate_url)
    reference = Target(args.reference_url)
    try:
        from collections import defaultdict

        versions = defaultdict(list)
        seen = set()
        with ZipFile(args.sdk_jar) as archive:
            for entry in sorted(archive.namelist()):
                if not entry.startswith("operationaltemplate/") or not entry.endswith(
                    ".opt"
                ):
                    continue
                data = archive.read(entry)
                sha = digest(data)
                if sha in seen:
                    continue
                seen.add(sha)
                versions[template_id(data)].append(
                    {"path": str(args.sdk_jar.resolve()), "entry": entry, "sha256": sha}
                )
        group_count = max(map(len, versions.values()), default=0)
        if not 0 <= args.group < group_count:
            parser.error("Requested template group does not exist")
        for tid, definitions in versions.items():
            if args.group >= len(definitions):
                continue
            source = definitions[args.group]
            row = probe_template(
                candidate, reference, {"template_id": tid, "source": source}
            )
            rows.append({"source_entry": source["entry"], **row})
        result = {
            "schema": "openehr-reference-audit/v1",
            "sdk_version": "2.37.0",
            "group": args.group,
            "group_count": group_count,
            "total_definitions": len(seen),
            "sdk_sha256": expected,
            "reference_image": "ehrbase/ehrbase:2.40.0 (use pinned compose file)",
            "counts": dict(Counter(r["status"] for r in rows)),
            "cases": rows,
            "interpretation": "Discovery audit: reference acceptance is not a standards oracle. Each difference needs RM/OPT and wire-format review; no failure is silently excluded.",
        }
        args.report.write_text(json.dumps(result, indent=2) + "\n")
        print(json.dumps(result["counts"]))
        return bool(result["counts"].get("failed"))
    finally:
        candidate.close()
        reference.close()


if __name__ == "__main__":
    import sys

    sys.exit(main())
