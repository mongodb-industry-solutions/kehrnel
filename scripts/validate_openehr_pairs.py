#!/usr/bin/env python3
"""Check local OPT/FLAT/STRUCTURED pairs without writing clinical payloads.

Usage: PYTHONPATH=src python scripts/validate_openehr_pairs.py /path/to/Templates
The report contains filenames, OPT hashes and validation diagnostics only.
"""

from __future__ import annotations
import argparse
import json
from pathlib import Path
from kehrnel.engine.domains.openehr.simplified import (
    SimplifiedCompositionCodec,
    SimplifiedFormatError,
)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("directory", type=Path)
    args = parser.parse_args()
    reports = []
    for opt in sorted(args.directory.rglob("*.opt")):
        codec = SimplifiedCompositionCodec.from_opt(opt.read_text())
        report = {
            "opt": str(opt.relative_to(args.directory)),
            "template_id": codec.template.template_id,
            "source_digest": codec.template.source_digest,
            "inputs": [],
        }
        for format in ("STRUCTURED", "FLAT"):
            for source in sorted(opt.parent.glob(f"input-{format.lower()}-*.json")):
                item = {"file": source.name, "format": format}
                try:
                    metadata = {}
                    canonical = codec.decode(
                        json.loads(source.read_text()),
                        format=format,
                        default_time="2000-01-01T00:00:00Z",
                        metadata=metadata,
                    )
                    for target in ("STRUCTURED", "FLAT"):
                        recovered_metadata = {}
                        recovered = codec.decode(
                            codec.encode(canonical, format=target, metadata=metadata),
                            format=target,
                            metadata=recovered_metadata,
                        )
                        if recovered != canonical or recovered_metadata.get(
                            "context"
                        ) != metadata.get("context"):
                            raise ValueError(
                                f"{target} round trip changed canonical content or metadata"
                            )
                    item["status"] = "passed"
                except SimplifiedFormatError as exc:
                    item.update(status="rejected", diagnostic=exc.as_dict())
                except (ValueError, OSError) as exc:
                    item.update(status="failed", diagnostic=str(exc))
                report["inputs"].append(item)
        reports.append(report)
    if not reports:
        parser.error("No OPT files found")
    items = [item for report in reports for item in report["inputs"]]
    print(
        json.dumps(
            {
                "templates": reports,
                "summary": {
                    status: sum(item["status"] == status for item in items)
                    for status in ("passed", "rejected", "failed")
                },
            },
            indent=2,
        )
    )
    return int(any(item["status"] != "passed" for item in items))


if __name__ == "__main__":
    raise SystemExit(main())
