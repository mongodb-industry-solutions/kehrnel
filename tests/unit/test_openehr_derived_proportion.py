"""RM DV_PROPORTION.is_integral is computed, never an authored JSON field."""

from copy import deepcopy

import pytest

from kehrnel.api.domains.openehr.validation import validate_rm
from kehrnel.engine.domains.openehr.simplified import (
    SimplifiedCompositionCodec,
    SimplifiedFormatError,
)
from kehrnel.engine.domains.openehr.testing.derived_values import (
    proportion_fixture as fixture,
)
from kehrnel.engine.domains.openehr.testing.structured import (
    datatype_expected,
    datatype_payload,
)


def proportion_fixture(integral):
    row, opt = fixture(integral)
    return row, SimplifiedCompositionCodec.from_opt(opt.decode())


@pytest.mark.parametrize(
    "integral,numerator,precision",
    [(True, 25, 0), (True, 25.0, None), (False, 25.5, 1), (False, 25.5, None)],
)
def test_proportion_derived_constraint_accepts_correct_value_without_mutation(
    integral, numerator, precision
):
    row, codec = proportion_fixture(integral)
    row["input"]["|numerator"] = row["canonical"]["numerator"] = numerator
    if precision is not None:
        row["input"]["|precision"] = row["canonical"]["precision"] = precision
    expected = datatype_expected(row)
    before = deepcopy(expected)
    validate_rm(expected, "Composition")
    codec.validate(expected)
    assert codec.decode(datatype_payload(row)) == expected
    assert codec.decode(codec.encode(expected)) == expected
    assert expected == before
    assert "is_integral" not in expected["content"][0]["data"]["items"][0]["value"]


@pytest.mark.parametrize("integral,numerator", [(True, 25.5), (False, 25)])
def test_proportion_derived_constraint_rejects_opposite_value(integral, numerator):
    row, codec = proportion_fixture(integral)
    row["input"]["|numerator"] = row["canonical"]["numerator"] = numerator
    with pytest.raises(SimplifiedFormatError, match="is_integral"):
        codec.validate(datatype_expected(row))
    with pytest.raises(SimplifiedFormatError, match="is_integral"):
        codec.decode(datatype_payload(row))
