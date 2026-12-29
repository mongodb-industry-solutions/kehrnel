"""Exercise form compatibility through public REST writes and versioned reads."""
from copy import deepcopy

import pytest

from kehrnel.engine.domains.openehr.simplified import SimplifiedCompositionCodec
from tests.integration.test_openehr_rest_integration import api, pytestmark
from tests.unit.test_openehr_simplified_form_compatibility import form_opt
from tests.unit.test_openehr_simplified_formats import structured
from kehrnel.engine.domains.openehr.testing import data_root
from kehrnel.engine.domains.openehr.testing.structured import (
    datatype_cases, datatype_template, datatype_payload, datatype_expected, structure_cases, extension_cases,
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
    for case in structure_cases() + extension_cases():
        yield {**case, 'xml': data_root().joinpath('structured', case['template']).read_text()}


@pytest.mark.asyncio
@pytest.mark.parametrize('case', list(conformance_cases()), ids=lambda c: c['id'])
@pytest.mark.parametrize('format', ['STRUCTURED', 'FLAT', 'CANONICAL'])
async def test_matrix_through_public_rest_and_storage(api, case, format):
    http, db, ehr = api
    registered = await http.post('/openehr/v1/definition/template/adl1.4', content=case['xml'],
                                 headers={'Content-Type': 'application/xml'})
    assert registered.status_code == 201, registered.text
    template_id = case['canonical']['archetype_details']['template_id']['value']
    endpoint = f'/openehr/v1/ehr/{ehr}/composition'
    from kehrnel.engine.domains.openehr.simplified.codec import structured_to_flat
    codec = SimplifiedCompositionCodec.from_opt(case['xml'])
    params = {'format': format, 'templateId': template_id}
    request_payload = case['canonical'] if format == 'CANONICAL' else structured_to_flat(case['payload'], codec.template) if format == 'FLAT' else case['payload']
    saved = await http.post(endpoint, params=params, json=request_payload,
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
    updated = await http.put(endpoint + '/' + uid, params=params, json=request_payload,
                             headers={'If-Match': saved.headers['etag'], 'Prefer': 'return=representation'})
    assert updated.status_code == 200, updated.text
    expected['uid'] = updated.json()['uid']
    assert updated.json() == expected
    assert expected['uid']['value'].endswith('::2')
    assert await db.compositions.count_documents({}) == 2
    assert (await http.delete(endpoint + '/' + expected['uid']['value'])).status_code == 204
    assert (await http.get(endpoint + '/' + uid.split('::')[0])).status_code == 204
    assert (await http.get(endpoint + '/' + uid)).json() == document


@pytest.mark.asyncio
@pytest.mark.parametrize('format', ['STRUCTURED', 'FLAT'])
@pytest.mark.parametrize('case', [c for c in datatype_cases() if c['mode'] == 'native'], ids=lambda c: c['id'])
async def test_empty_value_matrix_through_rest_write_and_read(api, case, format):
    from kehrnel.engine.domains.openehr.testing.empty_values import empty_value_payload
    from kehrnel.engine.domains.openehr.simplified.codec import structured_to_flat

    http, db, ehr = api
    xml = datatype_template()
    codec = SimplifiedCompositionCodec.from_opt(xml)
    registered = await http.post('/openehr/v1/definition/template/adl1.4', content=xml,
                                 headers={'Content-Type': 'application/xml'})
    assert registered.status_code == 201, registered.text
    # Keep a populated sibling and exercise both generic blank and typed metadata
    # placeholders in separate persisted requests.
    endpoint = f'/openehr/v1/ehr/{ehr}/composition'
    params = {'format': format, 'templateId': 'Structured.contract'}
    for state in ('empty-value', 'empty-native'):
        payload, expected = empty_value_payload({'case': case, 'state': state})
        wire = structured_to_flat(payload, codec.template) if format == 'FLAT' else payload
        saved = await http.post(endpoint, params=params, json=wire,
                                headers={'Prefer': 'return=representation'})
        assert saved.status_code == 201, saved.text
        canonical = saved.json()
        expected['uid'] = canonical['uid']
        assert canonical == expected
        uid = canonical['uid']['value']
        assert (await http.get(endpoint + '/' + uid)).json() == canonical
        represented = await http.get(endpoint + '/' + uid, params={'format': format})
        assert represented.status_code == 200, represented.text
        assert codec.decode(represented.json(), format=format) == canonical
    assert await db.compositions.count_documents({}) == 2


@pytest.mark.asyncio
@pytest.mark.parametrize('format', ['STRUCTURED', 'FLAT'])
async def test_required_empty_count_rejection_is_atomic(api, format):
    from xml.etree import ElementTree as ET
    from kehrnel.engine.domains.openehr.simplified.template import NS
    from kehrnel.engine.domains.openehr.simplified.codec import structured_to_flat

    http, db, ehr = api
    case = next(c for c in datatype_cases() if c['rmType'] == 'DV_COUNT')
    root = ET.fromstring(datatype_template())
    element = next(n for n in root.iter() if n.findtext('o:rm_type_name', '', NS) == 'ELEMENT'
                   and n.findtext('o:node_id', '', NS) == case['nodeId'])
    element.find('o:occurrences/o:lower', NS).text = '1'
    xml = ET.tostring(root, encoding='unicode')
    codec = SimplifiedCompositionCodec.from_opt(xml)
    registered = await http.post('/openehr/v1/definition/template/adl1.4', content=xml,
                                 headers={'Content-Type': 'application/xml'})
    assert registered.status_code == 201
    endpoint = f'/openehr/v1/ehr/{ehr}/composition'
    params = {'format': format, 'templateId': 'Structured.contract'}
    baseline = await db.contributions.count_documents({})
    from kehrnel.engine.domains.openehr.testing.empty_values import empty_value_payload
    for blank in ('', None):
        payload, _ = empty_value_payload({'case': case, 'state': 'empty-value'})
        payload['structured_contract']['values'][0][case['alias']] = [{'|value': blank}]
        wire = structured_to_flat(payload, codec.template) if format == 'FLAT' else payload
        rejected = await http.post(endpoint, params=params, json=wire)
        assert rejected.status_code == 422, rejected.text
        assert rejected.json()['detail']['code'] == 'OPENEHR_TEMPLATE_VALIDATION_FAILED'
    assert await db.compositions.count_documents({}) == 0
    assert await db.contributions.count_documents({}) == baseline


@pytest.mark.asyncio
@pytest.mark.parametrize('format', ['STRUCTURED', 'FLAT', 'CANONICAL'])
async def test_shared_value_rejection_is_atomic_for_create_and_update(api, format):
    from kehrnel.engine.domains.openehr.simplified.codec import structured_to_flat
    http, db, ehr = api
    xml = datatype_template()
    codec = SimplifiedCompositionCodec.from_opt(xml)
    case = next(c for c in datatype_cases() if c['rmType'] == 'DV_COUNT')
    uploaded = await http.post('/openehr/v1/definition/template/adl1.4', content=xml,
                               headers={'Content-Type': 'application/xml'})
    assert uploaded.status_code == 201
    endpoint = f'/openehr/v1/ehr/{ehr}/composition'
    params = {'format': format, 'templateId': 'Structured.contract'}
    good = datatype_expected(case) if format == 'CANONICAL' else datatype_payload(case)
    if format == 'FLAT':good = structured_to_flat(good, codec.template)
    saved = await http.post(endpoint, params=params, json=good, headers={'Prefer':'return=representation'})
    assert saved.status_code == 201, saved.text
    uid = saved.json()['uid']['value']
    before = {name: await db[name].count_documents({}) for name in ('compositions','contributions','compositions_rps','compositions_search')}
    for field, value in [('accuracy',101),('normal_status','not-a-status'),('magnitude_status','invalid-status'),('unexpected_attribute','must-not-disappear')]:
        if format == 'CANONICAL':
            invalid = datatype_expected(case)
            leaf = invalid['content'][0]['data']['items'][0]['value']
            leaf[field] = ({'_type':'CODE_PHRASE','code_string':value,'terminology_id':{'value':'openehr'}} if field == 'normal_status' else value)
            if field == 'accuracy':leaf['accuracy_is_percent'] = True
        else:
            fields = {**case['input'], '|' + field:value}
            if field == 'accuracy':fields['|accuracy_is_percent'] = True
            invalid = datatype_payload(case, fields)
            if format == 'FLAT':invalid = structured_to_flat(invalid, codec.template)
        created = await http.post(endpoint, params=params, json=invalid)
        updated = await http.put(endpoint + '/' + uid, params=params, json=invalid, headers={'If-Match':saved.headers['etag']})
        assert created.status_code == updated.status_code == 422, (created.text, updated.text)
        assert {name: await db[name].count_documents({}) for name in before} == before
        assert (await http.get(endpoint + '/' + uid)).json() == saved.json()
