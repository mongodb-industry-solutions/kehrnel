"""Run independently specified STRUCTURED conversion contracts from the wheel.

This checks conversion, RM/OPT validation and exact canonical reconstruction.
It does not claim REST persistence or external vendor interoperability evidence.
"""
from copy import deepcopy
import hashlib

from . import data_root, load_json


def datatype_cases():
    return load_json("structured/catalog.json")["cases"]


def datatype_template():
    return data_root().joinpath("structured/datatypes.opt").read_text(encoding="utf-8")


def structure_cases():
    return load_json("structured/structures.json")["cases"]


def extension_cases():
    return load_json("structured/extensions.json")["cases"]


def datatype_payload(case, value=None):
    return {
        "ctx": {"language": "en", "territory": "GB", "composer_name": "Example clinician",
                "time": "2026-09-09T12:00:00Z"},
        "structured_contract": {"values": [{case["alias"]: [
            deepcopy(case["input"] if value is None else value),
        ]}]},
    }


def datatype_expected(case):
    expected = load_json("structured/canonical-envelope.json")
    expected["content"][0]["data"]["items"] = [{
        "_type": "ELEMENT", "name": {"_type": "DV_TEXT", "value": case["alias"]},
        "archetype_node_id": case["nodeId"], "value": deepcopy(case["canonical"]),
    }]
    return expected


def run_structured():
    from fastapi import HTTPException
    from kehrnel.api.domains.openehr.validation import validate_rm
    from kehrnel.engine.domains.openehr.simplified import SimplifiedCompositionCodec, SimplifiedFormatError

    codec = SimplifiedCompositionCodec.from_opt(datatype_template())
    results = []
    for case in datatype_cases():
        expected = datatype_expected(case)
        variants = {"declared-input": case["input"], "canonical-value": {"|raw": case["canonical"]}}
        if case["mode"] == "native":
            variants["attribute-aliases"] = {
                k[1:] if k.startswith("|") else "|" + k: v for k, v in case["input"].items()
            }
        for variant, value in variants.items():
            row = {"id": case["id"] + "/" + variant, "rmType": case["rmType"], "mode": case["mode"]}
            try:
                payload = datatype_payload(case, value)
                original = deepcopy(payload)
                canonical = codec.decode(payload)
                if payload != original:
                    raise AssertionError("Conversion changed its input")
                if canonical != expected:
                    raise AssertionError("Canonical output differs from independently specified expected data")
                validate_rm(canonical, "Composition")
                encoded = codec.encode(canonical)
                if "|raw" in encoded["structured_contract"]:
                    raise AssertionError("The entire composition fell back to raw JSON")
                if codec.decode(encoded) != expected:
                    raise AssertionError("STRUCTURED readback changed canonical content")
                row["status"] = "passed"
            except Exception as exc:
                row.update(status="failed", error=type(exc).__name__, message=str(exc))
            results.append(row)
        # Unexpected attributes must never disappear, including next to |raw.
        row = {"id": case["id"] + "/unknown-attribute", "rmType": case["rmType"], "mode": case["mode"]}
        try:
            codec.decode(datatype_payload(case, {**case["input"], "|unexpected": "must fail"}))
            row.update(status="failed", message="Unexpected attribute was accepted")
        except SimplifiedFormatError:
            row["status"] = "expected_rejection"
        except Exception as exc:
            row.update(status="failed", error=type(exc).__name__, message=str(exc))
        results.append(row)
        row = {"id": case["id"] + "/incomplete-canonical-value", "rmType": case["rmType"], "mode": case["mode"]}
        try:
            invalid = codec.decode(datatype_payload(case, {"|raw": {"_type": case["rmType"]}}))
            validate_rm(invalid, "Composition")
            row.update(status="failed", message="Incomplete canonical data value was accepted")
        except SimplifiedFormatError:
            row["status"] = "expected_rejection"
        except HTTPException as exc:
            row["status"] = "expected_rejection" if exc.status_code == 422 else "failed"
            row["httpStatus"] = exc.status_code
        except Exception as exc:
            row.update(status="failed", error=type(exc).__name__, message=str(exc))
        results.append(row)
        if case["mode"] == "raw-only":
            row = {"id": case["id"] + "/unsupported-native-form", "rmType": case["rmType"], "mode": "raw-only"}
            try:
                codec.decode(datatype_payload(case, {k: v for k, v in case["canonical"].items() if k != "_type"}))
                row.update(status="failed", message="Native form requires an explicit compatibility contract")
            except SimplifiedFormatError as exc:
                row.update(status="expected_rejection" if exc.code == "OPENEHR_SIMPLIFIED_UNSUPPORTED" else "failed", code=exc.code)
            except Exception as exc:
                row.update(status="failed", error=type(exc).__name__, message=str(exc))
            results.append(row)
    for case in structure_cases() + extension_cases():
        row = {"id": case["id"], "rmTypes": case["rmTypes"], "mode": "native"}
        try:
            shape_codec = SimplifiedCompositionCodec.from_opt(
                data_root().joinpath("structured", case["template"]).read_text(encoding="utf-8"))
            original = deepcopy(case["payload"])
            canonical = shape_codec.decode(case["payload"])
            if original != case["payload"] or canonical != case["canonical"]:
                raise AssertionError("Structure differs from independent oracle or input was modified")
            validate_rm(canonical, "Composition")
            encoded = shape_codec.encode(canonical)
            if "|raw" in encoded[shape_codec.template.root.alias]:
                raise AssertionError("Entire composition fell back to raw JSON")
            if shape_codec.decode(encoded) != case["canonical"]:
                raise AssertionError("Structured shape changed on readback")
            row["status"] = "passed"
        except Exception as exc:
            row.update(status="failed", error=type(exc).__name__, message=str(exc))
        results.append(row)
    from .empty_values import run_empty_values
    results.extend(run_empty_values())
    import kehrnel
    resources = ["catalog.json", "canonical-envelope.json", "datatypes.opt", "structures.json", "extensions.json", "requirements.json"]
    resources.extend(case["template"] for case in structure_cases())
    return {
        "format": "openehr-structured-report/v1",
        "packageVersion": kehrnel.__version__,
        "fixtureDigests": {name: hashlib.sha256(data_root().joinpath("structured", name).read_bytes()).hexdigest()
                           for name in resources},
        "profile": load_json("structured/catalog.json")["profile"],
        "requirements": load_json("structured/requirements.json"),
        "scope": ["STRUCTURED decoding", "independent canonical oracle", "RM and OPT validation", "lossless readback", "unknown-attribute rejection", "native datatype empty-value matrix in STRUCTURED and FLAT"],
        "notRun": ["REST persistence", "live vendor interoperability", "all combinations of OPT constraints"],
        "knownLimits": ["Five RM data-value types without published native mappings use canonical |raw",
                        "External terminology-service membership and arbitrary vendor extensions are not certified"],
        "nativeDataValueTypes": [c["rmType"] for c in datatype_cases() if c["mode"] == "native"],
        "rawOnlyDataValueTypes": [c["rmType"] for c in datatype_cases() if c["mode"] == "raw-only"],
        "structureTypes": sorted({rm for c in structure_cases() for rm in c["rmTypes"]}),
        "cases": len(results),
        "passed": sum(r["status"] in {"passed", "expected_rejection"} for r in results),
        "results": results,
    }
