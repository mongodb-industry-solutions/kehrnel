"""Lenient handling ignores unsupported *result* controls (reported); strict rejects them."""

import pytest

from kehrnel.engine.core.errors import KehrnelError
from kehrnel.engine.strategies.fhir.resource_store.scripts.query import _split_result_controls


@pytest.mark.parametrize("control", ["_include=Observation:subject", "_revinclude=Observation:subject", "_elements=id", "_summary=true", "_total=accurate", "_contained=true"])
def test_strict_rejects_unsupported_result_controls(control):
    with pytest.raises(KehrnelError) as exc:
        _split_result_controls(f"gender=female&{control}")
    assert exc.value.code == "FHIR_SEARCH_UNSUPPORTED_PARAM"


@pytest.mark.parametrize("control", ["_include=Observation:subject", "_elements=id", "_total=accurate"])
def test_lenient_drops_and_reports_unsupported_result_controls(control):
    filter_qs, controls = _split_result_controls(f"gender=female&{control}&_count=5", "lenient")
    assert filter_qs == "gender=female"
    assert controls["_count"] == "5"
    assert controls["_ignored"] == [{"name": control.split("=")[0], "value": control.split("=", 1)[1], "reason": "unsupported result parameter"}]
