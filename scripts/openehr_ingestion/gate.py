"""Required installed-wheel HTTP matrix; no production targets or skip mode."""

import argparse
import json
from collections import Counter
from pathlib import Path
from uuid import uuid4

from .lifecycle import Target
from .server import local_mongo_uri
from .synthetic import cases
from .upgrade import Server, database_snapshot, wheel_install


def run(wheel, mongo, work):
    from pymongo import MongoClient

    work.mkdir(parents=True, exist_ok=False)
    package = work / "package"
    wheel_install(wheel, package)
    database = "ingestion_gate_matrix_" + uuid4().hex
    client = MongoClient(local_mongo_uri(mongo), serverSelectionTimeoutMS=3000)
    db = client[database]
    server = None
    try:
        server = Server(package, mongo, database, work / "state", work / "server.log")
        selected = list(cases())
        if len(selected) < 285:
            raise AssertionError(
                "Release corpus is incomplete: expected at least 285 scenarios"
            )
        target = Target(server.base)
        try:
            results = [
                target.run(case, snapshot=lambda: database_snapshot(db))
                for case in selected
            ]
        finally:
            target.close()
        return {
            "schema": "openehr-installed-http-gate/v1",
            "counts": dict(Counter(r["status"] for r in results)),
            "cases": results,
            "atomicity": "full document hashes",
            "coverage": "Authored positive/negative and blank-value cases, not every possible OPT or composition",
        }
    finally:
        if server:
            server.close()
        client.drop_database(database)
        client.close()


if __name__ == "__main__":
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--wheel", type=Path, required=True)
    p.add_argument("--mongo", required=True)
    p.add_argument("--work", type=Path, required=True)
    p.add_argument("--report", type=Path, required=True)
    args = p.parse_args()
    result = run(args.wheel.resolve(), args.mongo, args.work.resolve())
    args.report.write_text(json.dumps(result, indent=2) + "\n")
    print(json.dumps(result["counts"]))
    raise SystemExit(bool(result["counts"].get("failed")))
