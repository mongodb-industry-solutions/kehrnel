"""Regression cases for OPT constraints that previously accepted invalid values."""

from pathlib import Path
import xml.etree.ElementTree as ET
import pytest
from kehrnel.engine.domains.openehr.templates import TemplateParser, kehrnelValidator


@pytest.fixture
def validator():
    return kehrnelValidator(
        TemplateParser(Path(__file__).parents[1] / "fixtures/openehr_rest/vitals.opt")
    )


def node(contents):
    return ET.fromstring(
        '<item xmlns="http://schemas.openehr.org/v1">' + contents + "</item>"
    )


@pytest.mark.parametrize(
    "handler,good,bad", [("_check_integer", 2, 1), ("_check_real", 2.5, 3)]
)
def test_nested_numeric_ranges_respect_exclusive_bounds(validator, handler, good, bad):
    constraint = node(
        "<range><lower>1</lower><upper>3</upper><lower_included>false</lower_included><upper_included>false</upper_included></range>"
    )
    assert not getattr(validator, handler)(good, constraint, "/value")
    assert getattr(validator, handler)(bad, constraint, "/value")


@pytest.mark.parametrize("handler", ["_check_integer", "_check_real"])
def test_numeric_lists_and_boolean_values(validator, handler):
    constraint = node("<list>1</list><list>3</list>")
    assert not getattr(validator, handler)(3, constraint, "/value")
    assert getattr(validator, handler)(2, constraint, "/value")
    assert getattr(validator, handler)(True, constraint, "/value")


def test_date_range_rejects_outside_values_without_type_error(validator):
    constraint = node(
        "<range><lower>2026-01-01</lower><upper>2026-12-31</upper></range>"
    )
    assert not validator._check_date("2026-06-30", constraint, "/value")
    assert validator._check_date("2027-01-01", constraint, "/value")


@pytest.mark.parametrize(
    "handler,lower,upper,inside,outside",
    [
        ("_check_time", "09:00:00", "17:00:00", "12:30:00", "18:00:00"),
        ("_check_duration", "PT30M", "PT2H", "PT1H", "PT3H"),
        ("_check_duration", "P1M", "P1Y", "P40D", "P367D"),
    ],
)
def test_time_and_duration_ranges(validator, handler, lower, upper, inside, outside):
    constraint = node(f"<range><lower>{lower}</lower><upper>{upper}</upper></range>")
    assert not getattr(validator, handler)(inside, constraint, "/value")
    assert getattr(validator, handler)(outside, constraint, "/value")


def test_bounded_datetime_without_required_offset_is_a_validation_error(validator):
    constraint = node("<range><lower>2026-01-01T00:00:00Z</lower></range>")
    issues = validator._check_datetime("2026-06-30T12:00:00", constraint, "/value")
    assert issues and issues[0].code == "VAL_TEMPORAL_ZONE"
