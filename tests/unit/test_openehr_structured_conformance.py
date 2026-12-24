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
    declared = set(specification()["components"]["schemas"]["UDataValue"]["discriminator"]["mapping"])
    cases = datatype_cases()
    assert {case["rmType"] for case in cases} == declared
    assert len(cases) == len(declared)
    assert {case["rmType"] for case in cases if case["mode"] == "raw-only"} == {
        "DV_MULTIMEDIA", "DV_SCALE", "DV_STATE",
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


def test_time_schema_correction_is_narrow_and_keeps_pinned_source_unchanged():
    original = deepcopy(specification())
    corrected = deepcopy(validation_specification())
    original_union = original["components"]["schemas"]["UDataValue"]["oneOf"]
    corrected_union = corrected["components"]["schemas"]["UDataValue"]["oneOf"]
    time_ref = {"$ref": "#/components/schemas/UMDvTime"}
    assert time_ref in corrected_union
    corrected_union[:] = original_union
    assert corrected == original == specification()
    validate_rm({"_type": "DV_TIME", "value": "12:34:56.125"}, "UDataValue")


@pytest.mark.parametrize("value", ["25:00:00", "2026-09-09", "not a time", None])
def test_invalid_times_still_fail(value):
    from fastapi import HTTPException
    with pytest.raises(HTTPException):
        validate_rm({"_type": "DV_TIME", "value": value}, "UDataValue")


def test_generic_interval_boundary_is_explicit_until_supported():
    from fastapi import HTTPException
    interval = {"_type": "DV_INTERVAL", "lower": {"_type": "DV_COUNT", "magnitude": 1},
                "upper": {"_type": "DV_COUNT", "magnitude": 2}, "lower_unbounded": False,
                "upper_unbounded": False, "lower_included": True, "upper_included": True}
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
