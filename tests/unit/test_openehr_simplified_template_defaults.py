"""Synthetic OPT defaults must preserve coded names and proportion semantics."""
from copy import deepcopy
from xml.etree import ElementTree as ET

import pytest

from kehrnel.api.domains.openehr.validation import validate_rm
from kehrnel.engine.domains.openehr.simplified import SimplifiedCompositionCodec, SimplifiedFormatError
from kehrnel.engine.domains.openehr.simplified.codec import structured_to_flat
from kehrnel.engine.domains.openehr.simplified.datatypes import decode_leaf
from kehrnel.engine.domains.openehr.simplified.template import Node, NS
from tests.unit.test_openehr_simplified_formats import _attribute, _coding, _node, fixture_opt, structured
from tests.unit.test_openehr_simplified_form_compatibility import _xml


def proportion_spec(types=(2,), *, interval=False):
    constraint = ('<range><lower>2</lower><upper>2</upper>'
                  '<lower_included>true</lower_included><upper_included>true</upper_included></range>'
                  if interval else ''.join(f'<list>{t}</list>' for t in types))
    primitive = ('<children xsi:type="C_PRIMITIVE_OBJECT"><rm_type_name>INTEGER</rm_type_name>'
                 f'<item xsi:type="C_INTEGER">{constraint}</item></children>')
    return _node('DV_PROPORTION', children=_attribute('type', primitive, required=True))


def defaults_opt(*, types=(2,), ambiguous=False):
    root = ET.fromstring(fixture_opt())
    evaluation = next(n for n in root.iter() if n.findtext('o:rm_type_name', '', NS) == 'EVALUATION')
    for code, label in [('at0050', 'Interpretation'), ('at0051', 'Interpretation' if ambiguous else 'Other name'),
                        ('at0052', 'Interpretation')]:
        definition = ET.SubElement(evaluation, '{'+NS['o']+'}term_definitions', code=code)
        ET.SubElement(definition, '{'+NS['o']+'}items', id='text').text = label
    interpretation = _node('ELEMENT', 'at0050', children=
        _attribute('name', _coding(['at0051', 'at0052']), required=True)
        + _attribute('value', _node('DV_TEXT'), required=True))
    percentage = _node('ELEMENT', 'at0060', 'Percentage',
                       _attribute('value', proportion_spec(types), required=True))
    tree = next(n for n in evaluation.iter() if n.findtext('o:rm_type_name', '', NS) == 'ITEM_TREE')
    items = next(a for a in tree.findall('o:attributes', NS) if a.findtext('o:rm_attribute_name', '', NS) == 'items')
    items.extend([_xml(interpretation), _xml(percentage)])
    return ET.tostring(root, encoding='unicode')


def populate(payload, *, explicit_type=None, numerator=98):
    assessment = payload['vitals_test']['examinations'][0]['assessment'][0]
    assessment['interpretation'] = [{'|value': 'Synthetic clinical finding'}]
    assessment['percentage'] = [{'|numerator': numerator, '|denominator': 100}]
    if explicit_type is not None:
        assessment['percentage'][0]['|type'] = explicit_type
    return payload


def assert_defaults(canonical, numerator=98):
    items = canonical['content'][1]['items'][0]['data']['items']
    interpreted = next(n for n in items if n['archetype_node_id'] == 'at0050')
    assert interpreted['value']['value'] == 'Synthetic clinical finding'
    assert interpreted['name'] == {
        '_type': 'DV_CODED_TEXT', 'value': 'Interpretation',
        'defining_code': {'_type': 'CODE_PHRASE', 'code_string': 'at0052',
                         'terminology_id': {'_type': 'TERMINOLOGY_ID', 'value': 'local'}},
    }
    assert next(n for n in items if n['archetype_node_id'] == 'at0060')['value'] == {
        '_type': 'DV_PROPORTION', 'numerator': numerator, 'denominator': 100, 'type': 2,
    }


@pytest.mark.parametrize('format', ['STRUCTURED', 'FLAT'])
@pytest.mark.parametrize('explicit_type', [None, 2])
@pytest.mark.parametrize('numerator', [0, 98])
def test_template_defaults_decode_validate_and_roundtrip(structured, format, explicit_type, numerator):
    codec = SimplifiedCompositionCodec.from_opt(defaults_opt())
    wire = populate(structured, explicit_type=explicit_type, numerator=numerator)
    if format == 'FLAT':
        wire = structured_to_flat(wire, codec.template)
    canonical = codec.decode(wire, format=format)
    validate_rm(canonical, 'Composition')
    assert_defaults(canonical, numerator)
    assert codec.decode(codec.encode(canonical, format=format), format=format) == canonical


@pytest.mark.parametrize('props', [
    {'|type': 0}, {'|type': 1}, {'|type': True}, {'|type': 2.5},
    {'|denominator': 1}, {'|denominator': 0},
])
def test_fixed_percentage_rejects_conflicting_or_invalid_values(structured, props):
    codec = SimplifiedCompositionCodec.from_opt(defaults_opt())
    payload = populate(structured)
    payload['vitals_test']['examinations'][0]['assessment'][0]['percentage'][0].update(props)
    with pytest.raises(SimplifiedFormatError):
        codec.decode(payload)


def test_ambiguous_name_does_not_choose_the_first_code(structured):
    codec = SimplifiedCompositionCodec.from_opt(defaults_opt(ambiguous=True))
    with pytest.raises(SimplifiedFormatError, match='unambiguous coded name'):
        codec.decode(populate(structured))


def test_canonical_other_coded_name_is_not_silently_lost(structured):
    codec = SimplifiedCompositionCodec.from_opt(defaults_opt())
    canonical = codec.decode(populate(structured))
    element = next(n for n in canonical['content'][1]['items'][0]['data']['items']
                   if n['archetype_node_id'] == 'at0050')
    element['name']['value'] = 'Other name'
    element['name']['defining_code']['code_string'] = 'at0051'
    codec.validate(canonical)
    with pytest.raises(SimplifiedFormatError, match='canonical representation'):
        codec.encode(canonical)


def test_multiple_proportion_types_require_explicit_choice(structured):
    codec = SimplifiedCompositionCodec.from_opt(defaults_opt(types=(0, 2)))
    payload = populate(structured)
    with pytest.raises(SimplifiedFormatError, match='Supply a proportion type'):
        codec.decode(payload)
    assert_defaults(codec.decode(populate(deepcopy(structured), explicit_type=2)))


def test_fixed_interval_and_unconstrained_proportions():
    for spec, expected in [(_xml(proportion_spec(interval=True)), 2), (_xml(_node('DV_PROPORTION')), 0)]:
        node = Node('ELEMENT', 'items', 'proportion', values=[spec])
        assert decode_leaf(node, {'|numerator': 98, '|denominator': 100}, 'proportion')['type'] == expected
