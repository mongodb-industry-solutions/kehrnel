"""Canonical fixtures with independent sibling values; no flattened test seeds."""
from copy import deepcopy
from bson import BSON
from kehrnel.engine.strategies.openehr.rps_dual.ingest.flattener import CompositionFlattener

ROOT = 'openEHR-EHR-COMPOSITION.identity_test.v1'
SECTION = 'openEHR-EHR-SECTION.identity_test.v1'
OBS = 'openEHR-EHR-OBSERVATION.identity_test.v1'
READING = 'openEHR-EHR-CLUSTER.identity_reading.v1'
TEMPLATE = 'IdentityTest.v1'

def named(rm, code, name, **fields):
    return {'_type': rm, 'archetype_node_id': code, 'name': {'_type': 'DV_TEXT', 'value': name}, **fields}

def reading(name, systolic, diastolic):
    return named('CLUSTER', READING, name, items=[
        named('ELEMENT', 'at0001', 'Systolic', value={'_type': 'DV_QUANTITY', 'magnitude': systolic, 'units': 'mm[Hg]'}),
        named('ELEMENT', 'at0002', 'Diastolic', value={'_type': 'DV_QUANTITY', 'magnitude': diastolic, 'units': 'mm[Hg]'}),
    ])

def observation(name, groups):
    return named('OBSERVATION', OBS, name,
        data=named('HISTORY', 'at0001', 'History', origin={'_type':'DV_DATE_TIME','value':'2026-12-23T10:00:00Z'},
            events=[named('POINT_EVENT','at0006',f'Event {i}',
                time={'_type':'DV_DATE_TIME','value':f'2026-12-23T10:0{i}:00Z'},
                data=named('ITEM_TREE','at0003','Event data',items=items)) for i,items in enumerate(groups)]),
        protocol=named('ITEM_TREE','at0010','Protocol',items=[reading('Protocol-only',999,999)]))

def canonical():
    return named('COMPOSITION', ROOT, 'Identity fixture',
        uid={'_type':'OBJECT_VERSION_ID','value':'identity::test::1'},
        archetype_details={'template_id':{'value':TEMPLATE}},
        context={'_type':'EVENT_CONTEXT','start_time':{'_type':'DV_DATE_TIME','value':'2026-12-23T10:00:00Z'},
                 'other_context':named('ITEM_TREE','at0099','Context',items=[named('ELEMENT','at0098','Flag',value={'_type':'DV_BOOLEAN','value':False})])},
        content=[
            named('SECTION',SECTION,'North',items=[
                observation('Target',[[reading('A',150,90)],[reading('B',100,70)]]),
                observation('Other',[[reading('C',150,70),reading('D',150,70)]])]),
            named('SECTION',SECTION,'South',items=[observation('Target',[[reading('E',160,65)]])])])

def flattened(separator=':', shortcuts=True):
    prefix=f"/content[{SECTION},'North']/items[{OBS},'Other']/data[at0001]/events[at0006]/data[at0003]/items[{READING}]"
    mapping={'templates':[{'templateId':TEMPLATE,'fields':[
        {'path':prefix+f'/items[{code}]/value/magnitude','extract':'value.magnitude','rmType':'DV_QUANTITY'}
        for code in ['at0001','at0002']]}]}
    cfg={'apply_shortcuts':shortcuts,'paths':{'separator':separator},'collections':{
        'compositions':{'encodingProfile':'profile.codedpath'},'search':{'encodingProfile':'profile.search_shortcuts','enabled':True}}}
    f=CompositionFlattener(None,cfg,'',mappings_content=mapping)
    if shortcuts:
        f.shortcut_keys={'archetype_node_id':'ani','name':'n','value':'v','context':'cx','start_time':'st','items':'i','events':'ev'}
        f.shortcut_vals={'DV_DATE_TIME':'ddt','DV_QUANTITY':'dq','OBSERVATION':'obs','CLUSTER':'cl'}
    f._refresh_codec()
    original=canonical()
    base,search=f.transform_composition({'_id':'identity::test::1','ehr_id':'ehr-identity','composition_version':1,'canonicalJSON':deepcopy(original)})
    return original,BSON.encode(base).decode(),BSON.encode(search).decode(),f

FROM=f'FROM EHR e CONTAINS COMPOSITION c CONTAINS SECTION s[{SECTION}] CONTAINS OBSERVATION o[{OBS}] CONTAINS CLUSTER r[{READING}]'
SYS='r/items[at0001]/value/magnitude'
DIA='r/items[at0002]/value/magnitude'
