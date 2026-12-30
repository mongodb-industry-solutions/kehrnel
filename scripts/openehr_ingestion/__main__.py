"""Private manifest and synthetic HTTP acceptance runner (localhost only)."""

import argparse
import json
import sys
from collections import Counter
from pathlib import Path

from .corpus import inventory, load_manifest
from .lifecycle import Target


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--inventory", type=Path, nargs="+")
    parser.add_argument("--manifest", type=Path)
    parser.add_argument("--synthetic", action="store_true")
    parser.add_argument("--base-url")
    parser.add_argument("--mongo")
    parser.add_argument("--database")
    parser.add_argument("--report", type=Path, required=True)
    args = parser.parse_args()
    if args.inventory:
        result = inventory(args.inventory)
        args.report.write_text(json.dumps(result, indent=2) + "\n")
        print(
            json.dumps(
                {k: v for k, v in result.items() if k not in ("groups", "rejected")}
            )
        )
        return bool(result["rejected"])
    if not args.base_url or (bool(args.manifest) == args.synthetic):
        parser.error("Choose --synthetic OR --manifest and provide --base-url")
    if bool(args.mongo) != bool(args.database):
        parser.error("--mongo and --database must be supplied together")
    snapshot, client = None, None
    if args.mongo:
        import hashlib

        from bson.json_util import CANONICAL_JSON_OPTIONS, dumps
        from pymongo import MongoClient

        from .server import local_mongo_uri

        if not args.database.startswith("ingestion_gate_"):
            parser.error("Snapshot requires a disposable ingestion_gate_ database")
        client = MongoClient(local_mongo_uri(args.mongo), serverSelectionTimeoutMS=3000)
        db = client[args.database]

        def snapshot():
            # Full document hashes, not counts: a rejected write must not alter
            # an existing composition, projection, version, audit or dictionary.
            return {
                name: sorted(
                    hashlib.sha256(
                        dumps(
                            doc, sort_keys=True, json_options=CANONICAL_JSON_OPTIONS
                        ).encode()
                    ).hexdigest()
                    for doc in db[name].find({})
                )
                for name in db.list_collection_names()
            }

    from .synthetic import cases

    selected = list(cases()) if args.synthetic else load_manifest(args.manifest)
    target = Target(args.base_url)
    results = []
    try:
        for case in selected:
            results.append(target.run(case, snapshot=snapshot))
        counts = Counter(row["status"] for row in results)
        result = {
            "schema": "openehr-http-acceptance/v1",
            "counts": dict(counts),
            "atomicity": "full document hashes"
            if snapshot
            else "query visibility only",
            "cases": results,
            "scope": "Supplied cases only; not universal openEHR certification",
        }
        args.report.write_text(json.dumps(result, indent=2) + "\n")
        print(json.dumps({"counts": dict(counts), "report": str(args.report)}))
        return counts["failed"] > 0
    finally:
        target.close()
        if client:
            client.close()


if __name__ == "__main__":
    sys.exit(main())
