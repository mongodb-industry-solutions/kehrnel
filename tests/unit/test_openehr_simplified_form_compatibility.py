"""Neutral form contracts for alternatives, placeholders and duration components."""
from xml.etree import ElementTree as ET

import pytest

from kehrnel.api.domains.openehr.validation import validate_rm
from kehrnel.engine.domains.openehr.simplified import SimplifiedCompositionCodec, SimplifiedFormatError
from kehrnel.engine.domains.openehr.simplified.codec import structured_to_flat
from kehrnel.engine.domains.openehr.simplified.datatypes import decode_leaf, empty_leaf
from kehrnel.engine.domains.openehr.simplified.template import Node, NS
from tests.unit.test_openehr_simplified_formats import (
    _attribute, _coding, _node, fixture_opt, structured,
)


def _xml(fragment):
    return ET.fromstring('<root xmlns="http://schemas.openehr.org/v1" '
                         'xmlns:xsi="http://www.w3.org/2001/XMLSchema-instance">'
                         + fragment + '</root>')[0]


def form_opt(*, mandatory_cluster=False):
    root = ET.fromstring(fixture_opt())
    quantity = _node('DV_QUANTITY', children='<list><units>mL/h</units></list>')
    rate = _node('ELEMENT', 'at0041', 'Rate',
                 _attribute('value', quantity + _node('DV_COUNT'), required=True))
    flag = _node('ELEMENT', 'at0042', 'Confirmed',
                 _attribute('value', _node('DV_BOOLEAN'), required=True))
    cluster = _node('CLUSTER', 'at0040', 'Optional details',
                    _attribute('items', rate + flag, multiple=True, required=True),
                    required=mandatory_cluster)
    evaluation = next(n for n in root.iter() if n.findtext('o:rm_type_name', '', NS) == 'EVALUATION')
    tree = next(n for n in evaluation.iter() if n.findtext('o:rm_type_name', '', NS) == 'ITEM_TREE')
    next(a for a in tree.findall('o:attributes', NS)
         if a.findtext('o:rm_attribute_name', '', NS) == 'items').append(_xml(cluster))
    elapsed = _node('ELEMENT', 'at0043', 'Elapsed',
                    _attribute('value', _node('DV_DURATION'), required=True))
    next(a for a in tree.findall('o:attributes', NS)
         if a.findtext('o:rm_attribute_name', '', NS) == 'items').append(_xml(elapsed))
    alternatives = ''.join(
        _node('ISM_TRANSITION', 'at01' + str(index), children=
              _attribute('current_state', _coding([state], 'openehr'), required=True)
              + _attribute('careflow_step', _coding(['at02' + str(index)])))
        for index, state in enumerate(['529', '245', '530', '531', '532'])
    )
    description = _node('ITEM_TREE', 'at0030', 'Description',
                         _attribute('items', rate, multiple=True))
    action = _node('ACTION', 'at0000', 'Medication action',
                   _attribute('description', description, required=True)
                   + _attribute('ism_transition', alternatives, required=True),
                   archetype='openEHR-EHR-ACTION.example_medication.v1')
    section = next(n for n in root.iter() if n.findtext('o:rm_type_name', '', NS) == 'SECTION')
    next(a for a in section.findall('o:attributes', NS)
         if a.findtext('o:rm_attribute_name', '', NS) == 'items').append(_xml(action))
    return ET.tostring(root, encoding='unicode')


def _decode(payload, *, format='STRUCTURED', mandatory_cluster=False):
    codec = SimplifiedCompositionCodec.from_opt(form_opt(mandatory_cluster=mandatory_cluster))
    wire = structured_to_flat(payload, codec.template) if format == 'FLAT' else payload
    canonical = codec.decode(wire, format=format)
    validate_rm(canonical, 'Composition')
    return codec, canonical


@pytest.mark.parametrize('state,index', [('529', 0), ('245', 1), ('530', 2), ('531', 3), ('532', 4)])
@pytest.mark.parametrize('format', ['STRUCTURED', 'FLAT'])
def test_action_alternatives_share_one_alias_and_preserve_state(structured, state, index, format):
    transition = {'current_state': [{'|code': state}],
                  'careflow_step': [{'|code': 'at02' + str(index), '|value': 'Example step'}]}
    structured['vitals_test']['physiological_measurements'][0]['medication_action'] = [{
        'rate': [{'quantity_value': [{'|magnitude': 0, '|unit': 'mL/h'}]}],
        'ism_transition': [transition],
    }]
    codec, canonical = _decode(structured, format=format)
    action = next(x for x in canonical['content'][0]['items'] if x['_type'] == 'ACTION')
    assert action['ism_transition']['current_state']['defining_code']['code_string'] == state
    assert action['ism_transition']['careflow_step']['defining_code']['code_string'] == 'at02' + str(index)
    encoded = codec.encode(canonical, format=format)
    assert codec.decode(encoded, format=format) == canonical
    if format == 'STRUCTURED':
        assert 'ism_transition' in encoded['vitals_test']['physiological_measurements'][0]['medication_action'][0]


@pytest.mark.parametrize('transition', [
    {'current_state': [{'|code': '999', '|value': 'Invalid'}]},
] + [
    {'current_state': [{'|code': state}],
     'careflow_step': [{'|code': 'at02' + str(step), '|value': 'Wrong pairing'}]}
    for index, state in enumerate(['529', '245', '530', '531', '532'])
    for step in range(5) if step != index
])
def test_action_alternatives_cannot_mix_incompatible_branches(structured, transition):
    structured['vitals_test']['physiological_measurements'][0]['medication_action'] = [{
        'rate': [{'quantity_value': [{'|magnitude': 1, '|unit': 'mL/h'}]}], 'ism_transition': [transition],
    }]
    with pytest.raises(SimplifiedFormatError):
        _decode(structured)


def quantity_choice():
    values = [_xml(_node('DV_QUANTITY')), _xml(_node('DV_COUNT'))]
    return Node('ELEMENT', 'items', 'rate', values=values)


@pytest.mark.parametrize('value', [
    {'quantity_value': [{'|unit': 'mL/h'}]},
    {'quantity_value': [{'|magnitude': None, '|unit': 'mL/h'}]},
])
def test_choice_quantity_placeholder_is_empty(value):
    assert empty_leaf(quantity_choice(), value)


@pytest.mark.parametrize('value', [
    {'quantity_value': [{'|magnitude': 0, '|unit': 'mL/h'}]},
    {'quantity_value': [{'|magnitude': False, '|unit': 'mL/h'}]},
    {'quantity_value': [{'|unit': 'mL/h', '|unexpected': 'retain error'}]},
])
def test_choice_quantity_does_not_discard_data_or_errors(value):
    assert not empty_leaf(quantity_choice(), value)
    if value['quantity_value'][0].get('|magnitude') is False or '|unexpected' in value['quantity_value'][0]:
        with pytest.raises(SimplifiedFormatError):
            decode_leaf(quantity_choice(), value, 'rate')
    else:
        assert decode_leaf(quantity_choice(), value, 'rate')['magnitude'] == 0


@pytest.mark.parametrize('props,expected', [
    ({'day': 1, 'hour': None, 'year': None}, 'P1D'),
    ({'|day': 1, '|hour': 2, '|minute': 3, '|second': 4.125}, 'P1DT2H3M4.125S'),
    ({'year': 1, 'month': 2}, 'P1Y2M'),
    ({'week': 2}, 'P2W'),
    ({'second': 0}, 'PT0S'),
    ({'second': 0.000001}, 'PT0.000001S'),
    ({'|value': 'P1DT2H'}, 'P1DT2H'),
])
def test_duration_components_preserve_units_and_precision(props, expected):
    assert decode_leaf(Node('DV_DURATION', 'width', 'width'), props, 'width') == {
        '_type': 'DV_DURATION', 'value': expected,
    }


@pytest.mark.parametrize('props', [
    {'day': True}, {'day': '1'}, {'day': -1}, {'day': 1.5},
    {'second': float('nan')}, {'second': float('inf')},
    {'day': 1, 'value': 'P1D'}, {'day': 1, 'unexpected': 2},
])
def test_duration_components_reject_invalid_or_conflicting_values(props):
    with pytest.raises(SimplifiedFormatError):
        decode_leaf(Node('DV_DURATION', 'width', 'width'), props, 'width')


def test_duration_blank_components_omit_value_but_zero_remains():
    node = Node('DV_DURATION', 'width', 'width')
    assert empty_leaf(node, {'year': None, 'day': None, 'second': None})
    assert not empty_leaf(node, {'day': 0})


@pytest.mark.parametrize('format', ['STRUCTURED', 'FLAT'])
@pytest.mark.parametrize('rate', [
    {'quantity_value': [{'|unit': 'mL/h'}]}, {'|unit': 'mL/h'},
])
def test_blank_nested_cluster_is_omitted_after_leaf_conversion(structured, format, rate):
    assessment = structured['vitals_test']['examinations'][0]['assessment'][0]
    assessment['optional_details'] = [{'rate': [rate]}]
    _, canonical = _decode(structured, format=format)
    items = canonical['content'][1]['items'][0]['data']['items']
    assert all(x['archetype_node_id'] != 'at0040' for x in items)


def test_empty_required_cluster_is_still_rejected(structured):
    structured['vitals_test']['examinations'][0]['assessment'][0]['optional_details'] = [{'rate': [{'quantity_value': [{'|unit': 'mL/h'}]}]}]
    with pytest.raises(SimplifiedFormatError):
        _decode(structured, mandatory_cluster=True)


def test_zero_quantity_and_false_in_cluster_are_preserved(structured):
    structured['vitals_test']['examinations'][0]['assessment'][0]['optional_details'] = [{
        'rate': [{'quantity_value': [{'|unit': 'mL/h', '|magnitude': 0}]}],
        'confirmed': [{'|value': False}],
    }]
    _, canonical = _decode(structured)
    cluster = next(x for x in canonical['content'][1]['items'][0]['data']['items'] if x['_type'] == 'CLUSTER')
    assert cluster['items'][0]['value']['magnitude'] == 0
    assert cluster['items'][1]['value']['value'] is False
