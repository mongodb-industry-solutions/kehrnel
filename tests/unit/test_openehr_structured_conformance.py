"""The distributed STRUCTURED matrix must be explicit and executable."""
from copy import deepcopy
from datetime import date

import pytest
from hypothesis import given, settings, strategies as st

from kehrnel.api.domains.openehr.validation import specification, validation_specification, validate_rm
from kehrnel.engine.domains.openehr.testing.structured import (
    datatype_cases, datatype_template, datatype_payload, datatype_expected, structure_cases, run_structured,
)


def test_every_declared_data_value_type_has_a_compatibility_case():
    declared = set(validation_specification()["components"]["schemas"]["UDataValue"]["discriminator"]["mapping"])
    cases = datatype_cases()
    assert {case["rmType"] for case in cases} == declared
    assert len(cases) == len(declared)
    assert {case["rmType"] for case in cases if case["mode"] == "raw-only"} == {
        "DV_SCALE", "DV_STATE", "DV_PARAGRAPH", "DV_PERIODIC_TIME_SPECIFICATION", "DV_GENERAL_TIME_SPECIFICATION",
    }


def test_distributed_structured_contracts():
    report = run_structured()
    failures = [row for row in report["results"] if row["status"] == "failed"]
    assert not failures, failures
    assert report["cases"] == report["passed"]


def test_structural_contracts_cover_entry_and_item_structure_families():
    covered = {rm for case in structure_cases() for rm in case["rmTypes"]}
    assert {"OBSERVATION", "EVALUATION", "INSTRUCTION", "ACTION", "ADMIN_ENTRY",
            "ACTIVITY", "HISTORY", "POINT_EVENT", "INTERVAL_EVENT", "ISM_TRANSITION",
            "ITEM_TREE", "ITEM_LIST", "ITEM_TABLE", "ITEM_SINGLE", "CLUSTER"} <= covered


def test_schema_corrections_are_explicit_and_keep_upstream_unchanged():
    import hashlib
    from pathlib import Path
    from kehrnel.api.domains.openehr import validation
    original = deepcopy(specification())
    corrected = validation_specification()
    before, after = original["components"]["schemas"], corrected["components"]["schemas"]
    changed = {k for k in before.keys() | after.keys() if before.get(k) != after.get(k)}
    assert changed == {"UDataValue", "Archetyped", "PartyRef", "DvInterval", "UDvOrdered", "UMDvInterval",
                       "UMDvParagraph", "UMDvPeriodicTimeSpecification", "UMDvGeneralTimeSpecification"}
    assert original == specification()
    source = Path(validation.__file__).with_name("specification") / "rm-1.1.0.json"
    assert hashlib.sha256(source.read_bytes()).hexdigest() == "57595ad01c7d58e46e691c09c0d3caba81c24e6ddd9b19d5b8bfc803d2523927"
    validate_rm({"_type": "DV_TIME", "value": "12:34:56.125"}, "UDataValue")


@pytest.mark.parametrize("value", ["25:00:00", "2026-09-09", "not a time", None])
def test_invalid_times_still_fail(value):
    from fastapi import HTTPException
    with pytest.raises(HTTPException):
        validate_rm({"_type": "DV_TIME", "value": value}, "UDataValue")


def test_generic_interval_accepts_ordered_bounds_and_rejects_nonordered_values():
    from fastapi import HTTPException
    interval = {"_type": "DV_INTERVAL", "lower": {"_type": "DV_COUNT", "magnitude": 1},
                "upper": {"_type": "DV_COUNT", "magnitude": 2}, "lower_unbounded": False,
                "upper_unbounded": False, "lower_included": True, "upper_included": True}
    validate_rm(interval, "UDataValue")
    interval["upper"] = {"_type": "DV_TEXT", "value": "not ordered"}
    with pytest.raises(HTTPException) as failure:
        validate_rm(interval, "UDataValue")
    assert failure.value.status_code == 422
    assert failure.value.detail["code"] == "OPENEHR_RM_VALIDATION_FAILED"


@settings(max_examples=50, deadline=None, derandomize=True)
@given(text=st.text(alphabet=st.characters(blacklist_categories=("Cs",)), min_size=1, max_size=80),
       count=st.integers(min_value=-(2**31), max_value=2**31-1),
       quantity=st.floats(min_value=-1e6, max_value=1e6, allow_nan=False, allow_infinity=False),
       flag=st.booleans(), day=st.dates(min_value=date(1900, 1, 1), max_value=date(2100, 12, 31)))
def test_generated_boundary_values_preserve_exact_canonical_content(text, count, quantity, flag, day):
    from kehrnel.engine.domains.openehr.simplified import SimplifiedCompositionCodec
    codec = SimplifiedCompositionCodec.from_opt(datatype_template())
    cases = {case["rmType"]: deepcopy(case) for case in datatype_cases()}
    for kind, attr, value in [("DV_TEXT", "value", text), ("DV_COUNT", "magnitude", count),
                              ("DV_QUANTITY", "magnitude", quantity), ("DV_BOOLEAN", "value", flag),
                              ("DV_DATE", "value", day.isoformat())]:
        case = cases[kind]
        case["input"]["|" + attr] = value
        case["canonical"][attr] = value
        expected = datatype_expected(case)
        actual = codec.decode(datatype_payload(case))
        validate_rm(actual, "Composition")
        assert actual == expected
        assert codec.decode(codec.encode(actual)) == expected


def test_requirements_inventory_covers_all_published_rm_and_context_sections():
    from kehrnel.engine.domains.openehr.testing import load_json
    inventory=load_json("structured/requirements.json")
    rows=inventory["requirements"]
    ids=[row["section"] for row in rows]
    assert len(ids)==len(set(ids))
    assert {"5."+str(i) for i in range(1,44)} <= set(ids)
    assert {"6."+str(i) for i in range(1,18)} <= set(ids)
    assert all(row["tests"] for row in rows)
    assert inventory["notClaimed"]
    from kehrnel.api.domains.openehr.validation import canonical_specification
    definitions=canonical_specification()["definitions"]
    assert {case["rmType"] for case in datatype_cases()} == {key for key in definitions if key.startswith("DV_") and key not in {"DV_ORDERED","DV_QUANTIFIED","DV_AMOUNT","DV_ABSOLUTE_QUANTITY","DV_TEMPORAL","DV_ENCAPSULATED","DV_TIME_SPECIFICATION"}}
