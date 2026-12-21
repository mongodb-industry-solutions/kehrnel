"""FHIR comma-OR semantics: ``param=a,b`` matches a OR b (FHIR R5 §3.2.1.5.5)."""

from datetime import datetime

import pytest

from fhir_search_to_mql import FHIRSearchConverter


@pytest.fixture
def converter():
    return FHIRSearchConverter()


def test_token_values_are_ored(converter):
    assert converter.convert("Patient", "gender=male,female") == {
        "$or": [{"gender": "male"}, {"gender": "female"}]
    }


def test_single_value_is_unchanged(converter):
    assert converter.convert("Patient", "gender=male") == {"gender": "male"}


def test_system_code_alternatives_each_keep_their_system(converter):
    query = converter.convert("Condition", "code=http://snomed.info/sct|44054006,http://snomed.info/sct|38341003")
    assert set(query) == {"$or"}
    rendered = repr(query)
    assert "'http://snomed.info/sct|44054006'" in rendered and "'http://snomed.info/sct|38341003'" in rendered
    assert "44054006" in rendered and "38341003" in rendered
    assert "44054006,http" not in rendered, "the comma list must not be matched as one literal token"


def test_escaped_comma_stays_literal(converter):
    query = converter.convert("Patient", "family=Smith\,Jones")
    assert "$or" not in repr(query)
    assert "smith,jones" in repr(query).lower()


def test_each_date_alternative_carries_its_own_prefix(converter):
    query = converter.convert("Observation", "date=ge2020-01-01,le2010-01-01")
    assert set(query) == {"$or"} and len(query["$or"]) == 2
    first, second = query["$or"]
    # Period-overlap semantics: ge2020 → the period ends after 2020-01-01;
    # le2010 → the period starts before the end of 2010-01-01.
    assert first["_search._dates.date"]["$elemMatch"]["end"]["$gt"] == datetime(2020, 1, 1)
    assert second["_search._dates.date"]["$elemMatch"]["start"]["$lt"] == datetime(2010, 1, 2)


def test_not_modifier_excludes_every_alternative(converter):
    query = converter.convert("Patient", "gender:not=male,female")
    assert set(query) == {"$and"} and len(query["$and"]) == 2


def test_token_text_modifier_requires_text_projections():
    from fhir_search_to_mql.core.exceptions import ConversionError
    from fhir_search_to_mql.converters.token_converter import TokenConverter

    plain = TokenConverter({"type": "token", "fields": [{"field": "_search.codeCode", "tokenType": "code"}]})
    with pytest.raises(ConversionError):
        plain.convert("atrial", modifier="text")
    with_text = TokenConverter({"type": "token", "fields": {"default": [{"field": "_search.code_codes"}], "text": [{"field": "_search.code_displays_lower"}]}})
    assert with_text.convert("Atrial", modifier="text") == {"_search.code_displays_lower": {"$regex": "^atrial"}}
