"""FHIR R5 date prefix semantics over implicit ranges (search [start, end) vs stored target intervals)."""

from datetime import datetime

import pytest

from fhir_search_to_mql import FHIRSearchConverter


@pytest.fixture(scope="module")
def converter():
    return FHIRSearchConverter()


def _elem(query):
    (field, condition), = query.items()
    return field, condition


def _matches(condition, target_start, target_end):
    """Evaluate a {"$elemMatch": {...}} / {"$not": {...}} condition against one interval."""
    if "$not" in condition:
        return not _matches(condition["$not"], target_start, target_end)
    spec = condition["$elemMatch"]
    values = {"start": target_start, "end": target_end}
    ops = {"$gt": lambda a, b: a > b, "$gte": lambda a, b: a >= b, "$lt": lambda a, b: a < b, "$lte": lambda a, b: a <= b}
    return all(ops[op](values[key], bound) for key, rule in spec.items() for op, bound in rule.items())


DAY = (datetime(1996, 11, 14), datetime(1996, 11, 15))   # target birthDate 1996-11-14
YEAR = (datetime(1996, 1, 1), datetime(1997, 1, 1))      # target birthDate 1996


@pytest.mark.parametrize("search, target, expected", [
    ("eq1996-11-14", DAY, True),
    ("eq1996-11-14", YEAR, False),   # search day does not contain the whole target year
    ("eq1996", DAY, True),           # search year contains the target day
    ("ne1996-11-14", YEAR, True),
    ("ne1996-11-14", DAY, False),
    ("gt1996-06-01", YEAR, True),    # the year extends beyond the search day
    ("gt1996-11-14", DAY, False),
    ("lt1996-06-01", YEAR, True),    # the year starts before the search day
    ("lt1996-11-14", DAY, False),
    ("ge1996-11-14", DAY, True),
    ("le1996-11-14", DAY, True),
    ("sa1996-06-01", YEAR, False),   # the year does not start after the day
    ("sa1995", DAY, True),
    ("eb1997", DAY, True),
    ("eb1996-06-01", YEAR, False),
])
def test_prefix_semantics(converter, search, target, expected):
    query = converter.convert("Patient", f"birthdate={search}")
    _, condition = _elem(query)
    assert _matches(condition, *target) is expected, (search, target, query)
