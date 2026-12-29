"""Empty form placeholders are distinct from valid, invalid and required data."""
from copy import deepcopy
from xml.etree import ElementTree as ET

import pytest

from kehrnel.engine.domains.openehr.simplified import SimplifiedCompositionCodec, SimplifiedFormatError
from kehrnel.engine.domains.openehr.simplified.codec import structured_to_flat
from kehrnel.engine.domains.openehr.simplified.template import NS
from kehrnel.engine.domains.openehr.testing.structured import datatype_cases, datatype_template, datatype_payload, datatype_expected
from kehrnel.engine.domains.openehr.testing.empty_values import empty_value_cases, empty_value_payload, VALUE_ATTRIBUTES
from kehrnel.api.domains.openehr.validation import validate_rm

NATIVE = [case for case in datatype_cases() if case['mode'] == 'native']


def wire(codec, payload, format):
    return structured_to_flat(payload, codec.template) if format == 'FLAT' else payload


def test_empty_policy_inventory_covers_every_native_data_value():
    assert set(VALUE_ATTRIBUTES) == {case['rmType'] for case in NATIVE}


@pytest.fixture(scope='module')
def codec():
    return SimplifiedCompositionCodec.from_opt(datatype_template())


@pytest.mark.parametrize('row,format', [pytest.param(row, format, id=row['id'] + '/' + format)
    for row in empty_value_cases()
    for format in (('STRUCTURED',) if row['state'] == 'plain-empty-value' else ('STRUCTURED', 'FLAT'))])
def test_optional_placeholder_omits_only_the_empty_leaf(codec, row, format):
    payload, expected = empty_value_payload(row)
    data = wire(codec, payload, format)
    before = deepcopy(data)
    canonical = codec.decode(data, format=format)
    assert data == before
    assert canonical == expected
    validate_rm(canonical, 'Composition')
    assert codec.decode(codec.encode(canonical, format=format), format=format) == expected


@pytest.mark.parametrize('format', ['STRUCTURED', 'FLAT'])
@pytest.mark.parametrize('case', NATIVE, ids=lambda c: c['id'])
@pytest.mark.parametrize('blank', ['', None])
def test_unknown_empty_attributes_are_not_silently_discarded(codec, case, blank, format):
    row = {'case': case, 'state': 'empty-value'}
    payload, _ = empty_value_payload(row)
    payload['structured_contract']['values'][0][case['alias']] = [{'|unexpected': blank}]
    with pytest.raises(SimplifiedFormatError, match='Unknown value attributes|must be|requires'):
        codec.decode(wire(codec, payload, format), format=format)


@pytest.mark.parametrize('case', NATIVE, ids=lambda c: c['id'])
@pytest.mark.parametrize('value', [{'|value': ''}, {'|value': None}, ''])
def test_required_values_cannot_be_satisfied_by_placeholders(case, value):
    root = ET.fromstring(datatype_template())
    element = next(n for n in root.iter() if n.findtext('o:rm_type_name', '', NS) == 'ELEMENT'
                   and n.findtext('o:node_id', '', NS) == case['nodeId'])
    element.find('o:occurrences/o:lower', NS).text = '1'
    codec = SimplifiedCompositionCodec.from_opt(ET.tostring(root, encoding='unicode'))
    payload, _ = empty_value_payload({'case': case, 'state': 'empty-value'})
    payload['structured_contract']['values'][0][case['alias']] = [value]
    with pytest.raises(SimplifiedFormatError) as caught:
        codec.decode(payload)
    assert caught.value.code == 'OPENEHR_TEMPLATE_VALIDATION_FAILED'


@pytest.mark.parametrize('format', ['STRUCTURED', 'FLAT'])
@pytest.mark.parametrize('kind,value', [
    ('DV_COUNT', {'|magnitude': '0'}), ('DV_COUNT', {'|magnitude': False}),
    ('DV_COUNT', {'|magnitude': 1.5}), ('DV_COUNT', {'|value': 7}),
    ('DV_COUNT', {'|value': '', '|unexpected': None}),
    ('DV_COUNT', {'|value': '', 'value': ''}),
    ('DV_QUANTITY', {'|magnitude': 0, '|unit': None}),
    ('DV_PROPORTION', {'|numerator': 0, '|denominator': '', '|type': 2}),
    ('DV_CODED_TEXT', {'|value': 'Present', '|code': ''}),
    ('DV_BOOLEAN', {'|value': 'false'}), ('DV_DATE', {'|value': ' '}),
    ('DV_COUNT', {'|magnitude': ' '}), ('DV_COUNT', {'|raw': {}}),
])
def test_partial_or_malformed_values_still_fail(codec, kind, value, format):
    case = next(c for c in NATIVE if c['rmType'] == kind)
    with pytest.raises(SimplifiedFormatError):
        canonical = codec.decode(wire(codec, datatype_payload(case, value), format), format=format)
        validate_rm(canonical, 'Composition')


@pytest.mark.parametrize('kind,value,expected', [
    ('DV_COUNT', {'|magnitude': 0}, {'_type': 'DV_COUNT', 'magnitude': 0}),
    ('DV_BOOLEAN', {'|value': False}, {'_type': 'DV_BOOLEAN', 'value': False}),
    ('DV_TEXT', {'|value': ' '}, {'_type': 'DV_TEXT', 'value': ' '}),
    ('DV_DURATION', {'day': 1, 'hour': '', 'minute': None}, {'_type': 'DV_DURATION', 'value': 'P1D'}),
])
def test_zero_false_text_and_populated_duration_survive(codec, kind, value, expected):
    case = deepcopy(next(c for c in NATIVE if c['rmType'] == kind))
    case['canonical'] = expected
    assert codec.decode(datatype_payload(case, value)) == datatype_expected(case)
