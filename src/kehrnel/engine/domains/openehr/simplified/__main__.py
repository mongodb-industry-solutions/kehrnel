"""Local conversion without an API server or database.

Canonical output is an envelope so Better metadata and OPT provenance survive
subsequent ingestion. Its canonicalJSON member is the ordinary RM composition.
"""

from __future__ import annotations

import argparse
import json
from pathlib import Path

from . import SimplifiedCompositionCodec, SimplifiedFormatError


def main(argv=None):
    parser = argparse.ArgumentParser(
        description="Convert openEHR canonical, FLAT, and STRUCTURED compositions using an exact OPT"
    )
    parser.add_argument("input", type=Path)
    parser.add_argument("--opt", type=Path, required=True)
    parser.add_argument(
        "--from",
        dest="source_format",
        choices=["CANONICAL", "STRUCTURED", "FLAT"],
        required=True,
    )
    parser.add_argument(
        "--to",
        dest="target_format",
        choices=["CANONICAL", "STRUCTURED", "FLAT"],
        required=True,
    )
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument(
        "--time", help="Default clinical time when the source omits ctx/time"
    )
    args = parser.parse_args(argv)
    try:
        payload = json.loads(args.input.read_text())
        codec = SimplifiedCompositionCodec.from_opt(args.opt.read_text())
        metadata = {}
        if args.source_format == "CANONICAL":
            canonical = payload.get("canonicalJSON", payload)
            metadata = payload.get("source_metadata") or {}
            codec.validate(canonical)
        else:
            canonical = codec.decode(
                payload,
                format=args.source_format,
                default_time=args.time,
                metadata=metadata,
            )
        if args.target_format == "CANONICAL":
            output = {"canonicalJSON": canonical}
            if metadata:
                output["source_metadata"] = metadata
        else:
            output = codec.encode(
                canonical, format=args.target_format, metadata=metadata
            )
        with args.output.open("x") as stream:
            json.dump(output, stream, indent=2, ensure_ascii=False, allow_nan=False)
            stream.write("\n")
    except (OSError, ValueError, SimplifiedFormatError) as exc:
        parser.error(str(exc))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
