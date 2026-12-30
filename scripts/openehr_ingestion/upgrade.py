"""Write with a pinned old wheel; upgrade in place; read the unchanged database."""

import argparse
import hashlib
import json
import os
import socket
import subprocess
import sys
import time
from collections import Counter
from pathlib import Path
from uuid import uuid4

from .lifecycle import MEDIA, Target, difference_paths, error_contract
from .server import local_mongo_uri


def wheel_install(wheel, target):
    subprocess.run(
        [
            "uv",
            "pip",
            "install",
            "--python",
            sys.executable,
            "--target",
            str(target),
            "--upgrade",
            "--no-deps",
            str(wheel),
        ],
        check=True,
        capture_output=True,
    )


def free_port():
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


class Server:
    def __init__(self, package, mongo, database, state, log):
        self.port = free_port()
        self.base = f"http://127.0.0.1:{self.port}/openehr/v1"
        env = {
            k: v
            for k, v in os.environ.items()
            if not k.startswith(("KEHRNEL_", "MONGODB_"))
        }
        env.update(PYTHONPATH=str(package), KEHRNEL_SKIP_DOTENV="true")
        self.log = log.open("wb")
        self.process = subprocess.Popen(
            [
                sys.executable,
                str(Path(__file__).with_name("server.py")),
                "--mongo",
                mongo,
                "--database",
                database,
                "--state",
                str(state),
                "--port",
                str(self.port),
            ],
            env=env,
            cwd=state.parent,
            stdout=self.log,
            stderr=subprocess.STDOUT,
        )
        import httpx

        try:
            for _ in range(180):
                if self.process.poll() is not None:
                    raise RuntimeError(
                        "Isolated server exited; inspect its private log"
                    )
                try:
                    r = httpx.get(
                        f"http://127.0.0.1:{self.port}/health",
                        timeout=1,
                        trust_env=False,
                    )
                    if r.status_code == 200:
                        return
                except httpx.HTTPError:
                    pass
                time.sleep(1)
            raise TimeoutError("Isolated server did not become ready")
        except BaseException:
            self.close()
            raise

    def close(self):
        if self.process.poll() is None:
            self.process.terminate()
            try:
                self.process.wait(20)
            except subprocess.TimeoutExpired:
                self.process.kill()
                self.process.wait()
        self.log.close()


def database_snapshot(db):
    from bson.json_util import CANONICAL_JSON_OPTIONS, dumps

    return {
        name: sorted(
            hashlib.sha256(
                dumps(d, sort_keys=True, json_options=CANONICAL_JSON_OPTIONS).encode()
            ).hexdigest()
            for d in db[name].find({})
        )
        for name in db.list_collection_names()
    }


def normalized_party_encoding(value):
    """Reviewed 0.3.3 change: simple parties gained native simplified mappings.

    Normalize only the two exact, lossless old raw shapes. No arbitrary raw
    value, clinical data, missing field or unknown party metadata is ignored.
    """
    if isinstance(value, list):
        return [normalized_party_encoding(v) for v in value]
    if not isinstance(value, dict):
        return value
    if set(value) == {"|raw"}:
        raw = value["|raw"]
        if raw == {"_type": "PARTY_SELF"}:
            return {"|_type": "PARTY_SELF"}
        if (
            isinstance(raw, dict)
            and set(raw) == {"_type", "name"}
            and raw["_type"] == "PARTY_IDENTIFIED"
        ):
            return {"|name": raw["name"]}
    result = {}
    for key, item in value.items():
        if key != "|raw" and key.endswith("|raw"):
            mapped = normalized_party_encoding({"|raw": item})
            if "|raw" not in mapped:
                result.update({key[:-4] + suffix: m for suffix, m in mapped.items()})
                continue
        result[key] = normalized_party_encoding(item)
    return result


def run(old_wheel, candidate_wheel, mongo, work):
    from copy import deepcopy

    from pymongo import MongoClient

    from .synthetic import cases

    if (
        hashlib.sha256(old_wheel.read_bytes()).hexdigest()
        != "b835a7ef5ae0be3ada5b812ef13f0cd04c6d1b46965819e550a3798ed2509af6"
    ):
        raise ValueError("Old wheel does not match pinned release 0.3.2")
    work.mkdir(parents=True, exist_ok=False)
    package = work / "package"
    state = work / "state"
    database = "ingestion_gate_upgrade_" + uuid4().hex
    client = MongoClient(local_mongo_uri(mongo), serverSelectionTimeoutMS=3000)
    db = client[database]
    server = None
    results = []
    try:
        wheel_install(old_wheel, package)
        server = Server(package, mongo, database, state, work / "old.log")
        target = Target(server.base)
        case = next(
            c for c in cases(include_empty=False) if c.id == "canonical/dv_identifier"
        )
        target.upload(case.template_id, case.opt)
        records = []
        for kind in ("valid", "legacy-empty-identifier"):
            root = "/ehr/" + target.new_ehr() + "/composition"
            source = deepcopy(case.payload)
            if kind == "legacy-empty-identifier":
                source["content"][0]["data"]["items"][0]["value"]["id"] = ""
            etag = None
            uid = None
            for version in (1, 2):
                source["context"]["location"] = "Synthetic revision " + str(version)
                response = target.request(
                    "POST" if version == 1 else "PUT",
                    root if version == 1 else root + "/" + uid.split("::")[0],
                    json=source,
                    headers={
                        "Prefer": "return=representation",
                        **({"If-Match": etag} if etag else {}),
                    },
                )
                if response.status_code != (201 if version == 1 else 200):
                    raise AssertionError(
                        "Pinned old release did not admit the upgrade fixture"
                    )
                uid = response.json()["uid"]["value"]
                etag = response.headers["etag"]
                record = {
                    "kind": kind,
                    "version": version,
                    "root": root,
                    "uid": uid,
                    "etag": etag,
                    "representations": {},
                }
                for format, media in MEDIA.items():
                    read = target.request(
                        "GET", root + "/" + uid, headers={"Accept": media}
                    )
                    if read.status_code != 200:
                        raise AssertionError("Old release read failed")
                    record["representations"][format] = read.json()
                records.append(record)
        target.close()
        server.close()
        server = None
        before = database_snapshot(db)
        # Same install path as a real pip/uv upgrade. Moving a private strategy
        # registration to another package root is a different migration.
        wheel_install(candidate_wheel, package)
        server = Server(package, mongo, database, state, work / "candidate.log")
        target = Target(server.base)
        for record in records:
            for format, media in MEDIA.items():
                response = target.request(
                    "GET",
                    record["root"] + "/" + record["uid"],
                    headers={"Accept": media},
                )
                ok = (
                    response.status_code == 200
                    and normalized_party_encoding(response.json())
                    == normalized_party_encoding(record["representations"][format])
                    and response.headers.get("etag") == record["etag"]
                )
                results.append(
                    {
                        "case": record["kind"],
                        "version": record["version"],
                        "format": format,
                        "status": "passed" if ok else "failed",
                        "http_status": response.status_code,
                        "difference_paths": difference_paths(
                            record["representations"][format], response.json()
                        )[:30],
                        **(
                            {"error": error_contract(response)}
                            if response.status_code != 200
                            else {}
                        ),
                    }
                )
        if database_snapshot(db) != before:
            raise AssertionError("Upgrade reads changed persisted records")
        legacy = next(r for r in records if r["kind"] == "legacy-empty-identifier")
        rejected = target.request(
            "POST", legacy["root"], json=legacy["representations"]["CANONICAL"]
        )
        if rejected.status_code != 422 or database_snapshot(db) != before:
            raise AssertionError(
                "New admission did not reject the invalid legacy value atomically"
            )
        results.append({"case": "strict-new-write", "status": "passed"})
        target.close()
        return {
            "schema": "openehr-wheel-upgrade/v1",
            "old_wheel_sha256": hashlib.sha256(old_wheel.read_bytes()).hexdigest(),
            "candidate_wheel_sha256": hashlib.sha256(
                candidate_wheel.read_bytes()
            ).hexdigest(),
            "counts": dict(Counter(r["status"] for r in results)),
            "cases": results,
            "database_unchanged": True,
            "source": "actual old-version HTTP writes; no direct record mutation",
            "allowed_encoding_changes": [
                "Exact minimal PARTY_IDENTIFIED and PARTY_SELF raw forms gained native mappings in 0.3.3; compared without losing fields"
            ],
        }
    finally:
        if server:
            server.close()
        client.drop_database(database)
        client.close()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--old-wheel", type=Path, required=True)
    parser.add_argument("--candidate-wheel", type=Path, required=True)
    parser.add_argument("--mongo", required=True)
    parser.add_argument("--work", type=Path, required=True)
    parser.add_argument("--report", type=Path, required=True)
    args = parser.parse_args()
    result = run(
        args.old_wheel.resolve(),
        args.candidate_wheel.resolve(),
        args.mongo,
        args.work.resolve(),
    )
    args.report.write_text(json.dumps(result, indent=2) + "\n")
    print(json.dumps(result["counts"]))
    sys.exit(bool(result["counts"].get("failed")))
