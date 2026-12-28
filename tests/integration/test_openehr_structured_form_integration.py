"""Exercise form compatibility through public REST writes and versioned reads."""
from copy import deepcopy

import pytest

from kehrnel.engine.domains.openehr.simplified import SimplifiedCompositionCodec
from tests.integration.test_openehr_rest_integration import api, pytestmark
from tests.unit.test_openehr_simplified_form_compatibility import form_opt
from tests.unit.test_openehr_simplified_formats import structured
from kehrnel.engine.domains.openehr.testing import data_root
from kehrnel.engine.domains.openehr.testing.structured import (
    datatype_cases, datatype_template, datatype_payload, datatype_expected, structure_cases,
)


@pytest.mark.asyncio
@pytest.mark.parametrize('format', ['STRUCTURED', 'FLAT'])
async def test_empty_quantity_events_create_read_and_roundtrip(api, structured, format):
    from tests.unit.test_openehr_simplified_formats import fixture_opt
    from tests.unit.test_openehr_empty_events import empty_events
    from kehrnel.engine.domains.openehr.simplified.codec import structured_to_flat

    http, db, ehr = api
    xml = fixture_opt(require_measurement=False).replace('Vitals.test', 'EmptyEvents.example')
    registered = await http.post('/openehr/v1/definition/template/adl1.4',
                                 content=xml, headers={'Content-Type': 'application/xml'})
    assert registered.status_code == 201, registered.text
    codec = SimplifiedCompositionCodec.from_opt(xml)
    payload = empty_events(structured, {'|magnitude': None, '|unit': 'mm[Hg]'})
    if format == 'FLAT':
        payload = structured_to_flat(payload, codec.template)
    endpoint = f'/openehr/v1/ehr/{ehr}/composition'
    saved = await http.post(endpoint, params={'format': format, 'templateId': 'EmptyEvents.example'},
                            json=payload, headers={'Prefer': 'return=representation'})
    assert saved.status_code == 201, saved.text
    document = saved.json()
    assert len(document['content']) == 1
    assert document['content'][0]['items'][0]['_type'] == 'EVALUATION'
    uid = document['uid']['value']
    assert (await http.get(endpoint + '/' + uid)).json() == document
    wire = await http.get(endpoint + '/' + uid, params={'format': format})
    assert wire.status_code == 200, wire.text
    assert codec.decode(wire.json(), format=format) == document
    assert await db.compositions.count_documents({}) == 1


@pytest.mark.asyncio
@pytest.mark.parametrize('state,index', [('529', 0), ('245', 1), ('530', 2), ('531', 3), ('532', 4)])
async def test_structured_form_create_read_update_delete(api, structured, state, index):
    http, db, ehr = api
    xml = form_opt().replace('Vitals.test', 'Form.example')
    registered = await http.post('/openehr/v1/definition/template/adl1.4',
                                 content=xml, headers={'Content-Type': 'application/xml'})
    assert registered.status_code == 201, registered.text
    transition = {'current_state': [{'|code': state}],
                  'careflow_step': [{'|code': 'at02' + str(index), '|value': 'Example step'}]}
    structured['vitals_test']['physiological_measurements'][0]['medication_action'] = [{
        'rate': [{'quantity_value': [{'|magnitude': 0, '|unit': 'mL/h'}]}],
        'ism_transition': [transition],
    }]
    assessment = structured['vitals_test']['examinations'][0]['assessment'][0]
    assessment['optional_details'] = [{'rate': [{'quantity_value': [{'|unit': 'mL/h'}]}]}]
    assessment['elapsed'] = [{'day': 1, 'hour': None, 'second': 0.125}]
    endpoint = f'/openehr/v1/ehr/{ehr}/composition'
    params = {'format': 'STRUCTURED', 'templateId': 'Form.example'}
    saved = await http.post(endpoint, params=params, json=structured,
                            headers={'Prefer': 'return=representation'})
    assert saved.status_code == 201, saved.text
    document = saved.json()
    uid = document['uid']['value']
    action = next(n for n in document['content'][0]['items'] if n['_type'] == 'ACTION')
    assert action['ism_transition']['current_state']['defining_code']['code_string'] == state
    items = document['content'][1]['items'][0]['data']['items']
    assert all(n['archetype_node_id'] != 'at0040' for n in items)
    assert next(n for n in items if n['archetype_node_id'] == 'at0043')['value']['value'] == 'P1DT0.125S'
    assert (await http.get(endpoint + '/' + uid)).json() == document

    represented = await http.get(endpoint + '/' + uid, params={'format': 'STRUCTURED'})
    assert represented.status_code == 200, represented.text
    assert SimplifiedCompositionCodec.from_opt(xml).decode(represented.json()) == document

    # An invalid state/careflow pairing must fail before any write occurs.
    invalid = deepcopy(structured)
    invalid['vitals_test']['physiological_measurements'][0]['medication_action'][0][
        'ism_transition'][0]['careflow_step'][0]['|code'] = 'at02' + str((index + 1) % 5)
    rejected = await http.post(endpoint, params=params, json=invalid)
    assert rejected.status_code == 422, rejected.text
    assert await db.compositions.count_documents({}) == 1

    updated = await http.put(endpoint + '/' + uid, params=params, json=structured,
                             headers={'If-Match': saved.headers['etag'], 'Prefer': 'return=representation'})
    assert updated.status_code == 200, updated.text
    latest_uid = updated.json()['uid']['value']
    assert latest_uid.endswith('::2')
    assert updated.json()['content'] == document['content']
    deleted = await http.delete(endpoint + '/' + latest_uid)
    assert deleted.status_code == 204, deleted.text
    assert (await http.get(endpoint + '/' + latest_uid.split('::')[0])).status_code == 204
    assert (await http.get(endpoint + '/' + uid)).json() == document


def conformance_cases():
    for case in datatype_cases():
        yield {'id': case['id'], 'xml': datatype_template(),
               'payload': datatype_payload(case), 'canonical': datatype_expected(case)}
    for case in structure_cases():
        yield {**case, 'xml': data_root().joinpath('structured', case['template']).read_text()}


@pytest.mark.asyncio
@pytest.mark.parametrize('case', list(conformance_cases()), ids=lambda c: c['id'])
async def test_matrix_through_public_rest_and_storage(api, case):
    http, db, ehr = api
    registered = await http.post('/openehr/v1/definition/template/adl1.4', content=case['xml'],
                                 headers={'Content-Type': 'application/xml'})
    assert registered.status_code == 201, registered.text
    template_id = case['canonical']['archetype_details']['template_id']['value']
    endpoint = f'/openehr/v1/ehr/{ehr}/composition'
    params = {'format': 'STRUCTURED', 'templateId': template_id}
    saved = await http.post(endpoint, params=params, json=case['payload'],
                            headers={'Prefer': 'return=representation'})
    assert saved.status_code == 201, saved.text
    document = saved.json()
    expected = deepcopy(case['canonical'])
    expected['uid'] = document['uid']
    assert document == expected
    uid = document['uid']['value']
    assert (await http.get(endpoint + '/' + uid)).json() == expected
    wire = await http.get(endpoint + '/' + uid, params={'format': 'STRUCTURED'})
    assert wire.status_code == 200, wire.text
    assert SimplifiedCompositionCodec.from_opt(case['xml']).decode(wire.json()) == expected
    updated = await http.put(endpoint + '/' + uid, params=params, json=case['payload'],
                             headers={'If-Match': saved.headers['etag'], 'Prefer': 'return=representation'})
    assert updated.status_code == 200, updated.text
    expected['uid'] = updated.json()['uid']
    assert updated.json() == expected
    assert expected['uid']['value'].endswith('::2')
    assert await db.compositions.count_documents({}) == 2
    assert (await http.delete(endpoint + '/' + expected['uid']['value'])).status_code == 204
    assert (await http.get(endpoint + '/' + uid.split('::')[0])).status_code == 204
    assert (await http.get(endpoint + '/' + uid)).json() == document
