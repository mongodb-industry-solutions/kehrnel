"""Empty form quantities must not create invalid RM containers."""
from copy import deepcopy
from xml.etree import ElementTree as ET

import pytest
from fastapi import HTTPException

from kehrnel.api.domains.openehr.composition import serialization
from kehrnel.api.domains.openehr.validation import validate_rm
from kehrnel.engine.domains.openehr.simplified import SimplifiedCompositionCodec
from kehrnel.engine.domains.openehr.simplified.codec import structured_to_flat
from kehrnel.engine.domains.openehr.simplified.template import NS
from tests.unit.test_openehr_simplified_formats import fixture_opt, structured, _events


def empty_events(payload, quantity):
    body = payload['vitals_test']['physiological_measurements'][0]['blood_pressure'][0]
    body['any_event'] = [{'systolic': [deepcopy(quantity)]}]
    return payload


@pytest.mark.asyncio
@pytest.mark.parametrize('format', ['STRUCTURED', 'FLAT'])
@pytest.mark.parametrize('quantity', [
    {'|magnitude': None, '|unit': 'mm[Hg]'}, {'|unit': 'mm[Hg]'},
    {'|magnitude': None, '|unit': 'mm[Hg]', '|precision': 0},
])
async def test_quantity_placeholders_prune_empty_event_and_observation(monkeypatch, structured, format, quantity):
    codec = SimplifiedCompositionCodec.from_opt(fixture_opt(require_measurement=False))
    async def load(*args):
        return codec
    monkeypatch.setattr(serialization, 'load_codec', load)
    payload = empty_events(structured, quantity)
    wire = structured_to_flat(payload, codec.template) if format == 'FLAT' else payload
    before = deepcopy(wire)
    model = await serialization.canonicalize(wire, db=object(), format=format, template_id='Vitals.test')
    canonical = model.content
    assert wire == before
    assert len(canonical['content']) == 1
    assert canonical['content'][0]['items'][0]['_type'] == 'EVALUATION'
    validate_rm(canonical, 'Composition')
    assert codec.decode(codec.encode(canonical, format=format), format=format) == canonical


@pytest.mark.parametrize('format', ['STRUCTURED', 'FLAT'])
def test_zero_and_explicit_event_time_survive_empty_neighbors(structured, format):
    codec = SimplifiedCompositionCodec.from_opt(fixture_opt(require_measurement=False))
    payload = empty_events(structured, {'|magnitude': None, '|unit': 'mm[Hg]'})
    events = payload['vitals_test']['physiological_measurements'][0]['blood_pressure'][0]['any_event']
    events.extend([
        {'systolic': [{'|magnitude': 0, '|unit': 'mm[Hg]'}]},
        {'systolic': [{'|unit': 'mm[Hg]'}], 'time': [{'|value': '2026-06-01T12:00:00+05:30'}]},
    ])
    wire = structured_to_flat(payload, codec.template) if format == 'FLAT' else payload
    canonical = codec.decode(wire, format=format)
    retained = _events(canonical)
    assert len(retained) == 2
    assert retained[0]['data']['items'][0]['value']['magnitude'] == 0
    assert retained[1]['time']['value'] == '2026-06-01T12:00:00+05:30'
    assert retained[1]['data']['_type'] == 'ITEM_TREE'
    assert 'items' not in retained[1]['data']
    validate_rm(canonical, 'Composition')


def test_missing_required_observation_still_fails_template_validation(structured):
    root = ET.fromstring(fixture_opt())
    for node in root.iter():
        if node.findtext('o:rm_type_name', '', NS) in {'SECTION', 'OBSERVATION'}:
            node.find('o:occurrences/o:lower', NS).text = '1'
    codec = SimplifiedCompositionCodec.from_opt(ET.tostring(root, encoding='unicode'))
    from kehrnel.engine.domains.openehr.simplified import SimplifiedFormatError
    with pytest.raises(SimplifiedFormatError):
        codec.decode(empty_events(structured, {'|magnitude': None, '|unit': 'mm[Hg]'}))


def test_nested_rm_error_identifies_missing_event_data(structured):
    codec = SimplifiedCompositionCodec.from_opt(fixture_opt())
    canonical = codec.decode(structured)
    del _events(canonical)[0]['data']
    with pytest.raises(HTTPException) as failure:
        validate_rm(canonical, 'Composition')
    assert failure.value.status_code == 422
    issues = failure.value.detail['issues']
    assert issues == [{
        'path': '/content/0/items/0/data/events/0/data',
        'constraint': 'required',
        'expected': ['name', 'archetype_node_id', 'time', 'data'],
        'message': "'data' is a required property",
    }]


def test_rm_diagnostics_do_not_echo_submitted_values(structured):
    codec = SimplifiedCompositionCodec.from_opt(fixture_opt())
    canonical = codec.decode(structured)
    _events(canonical)[0]['data']['items'][0]['value']['magnitude'] = 'PRIVATE_CLINICAL_TEXT'
    with pytest.raises(HTTPException) as failure:
        validate_rm(canonical, 'Composition')
    assert 'PRIVATE_CLINICAL_TEXT' not in str(failure.value.detail)
    assert any(i['path'].endswith('/value/magnitude') and i['constraint'] == 'type'
               for i in failure.value.detail['issues'])


def test_unknown_rm_type_keeps_union_error_and_issue_limit(structured):
    codec = SimplifiedCompositionCodec.from_opt(fixture_opt())
    canonical = codec.decode(structured)
    canonical['content'][0]['_type'] = 'UNKNOWN_PRIVATE_TYPE'
    with pytest.raises(HTTPException) as failure:
        validate_rm(canonical, 'Composition')
    assert failure.value.detail['issues'][0]['constraint'] == 'oneOf'
    assert 'UNKNOWN_PRIVATE_TYPE' not in str(failure.value.detail)
    canonical['content'] *= 30
    with pytest.raises(HTTPException) as limited:
        validate_rm(canonical, 'Composition')
    assert len(limited.value.detail['issues']) == 20
