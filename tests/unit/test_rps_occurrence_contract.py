from copy import deepcopy
import random
from collections import Counter
import pytest
from bson import BSON
from tests.fixtures.rps_occurrence_fixture import flattened
from kehrnel.engine.strategies.openehr.rps_dual.ingest.unflattener import CompositionUnflattener


def bag(nodes):
    return Counter(BSON.encode(node) for node in nodes)

@pytest.mark.parametrize('separator',['.',':','/','|','~'])
@pytest.mark.parametrize('shortcuts',[False,True])
def test_canonical_roundtrip_and_mirror_identity(separator,shortcuts):
    original,base,search,f=flattened(separator,shortcuts)
    decoder=CompositionUnflattener.from_flattener(f)
    assert decoder.unflatten(base)==original
    assert len(search['sn'])==4
    identity=lambda n:(n['p'],tuple(n.get('pi',[])),tuple(n.get('kp',[])))
    by_identity={identity(n):n for n in base['cn']}
    for n in search['sn']:
        assert identity(n) in by_identity
    assert bag(f.project_search_from_flattened(base)['sn'])==bag(search['sn'])
    # Order is a storage implementation detail, never a parent identity.
    random.Random(42).shuffle(base['cn'])
    assert decoder.unflatten(base)==original
    rebuilt=f.project_search_from_flattened(base)
    assert rebuilt is not None
    assert bag(rebuilt['sn'])==bag(search['sn'])
    assert bag(f.project_search_document(base)['sn'])==bag(search['sn'])

@pytest.mark.parametrize('mutation',['length','negative','boolean','string','duplicate','missing_parent','different_attribute'])
def test_malformed_or_ambiguous_identity_is_rejected(mutation):
    _,base,_,f=flattened()
    node=next(n for n in base['cn'] if n.get('pi') and len(n['pi'])>3)
    if mutation=='length':node['pi']=node['pi'][:-1]
    elif mutation=='negative':node['pi'][0]=-2
    elif mutation=='boolean':node['pi'][0]=True
    elif mutation=='string':node['pi'][0]='0'
    elif mutation=='duplicate':base['cn'].append(deepcopy(node))
    elif mutation=='different_attribute':
        conflict=deepcopy(node);conflict['kp']=['protocol'];base['cn'].append(conflict)
    else:
        parent_p=node['p'].split(':')[1:];parent_pi=node['pi'][1:]
        base['cn']=[n for n in base['cn'] if not(n['p']==':'.join(parent_p) and n.get('pi',[-1]*len(parent_p))==parent_pi)]
    with pytest.raises(ValueError):CompositionUnflattener.from_flattener(f).unflatten(base)


@pytest.mark.parametrize('index',[True, '0', -2, [], [0, 0]])
def test_invalid_root_and_selected_identity(index):
    _,base,_,f=flattened()
    root=next(n for n in base['cn'] if ':' not in n['p'])
    instance=index if isinstance(index,list) else [index]
    decoder=CompositionUnflattener.from_flattener(f)
    with pytest.raises(ValueError):
        decoder.unflatten(base,node_path=root['p'],node_instance=instance)
    root['pi']=instance
    with pytest.raises(ValueError):decoder.unflatten(base)


def test_different_paths_cannot_overwrite_same_canonical_slot():
    _,base,_,f=flattened()
    node=next(n for n in base['cn'] if n.get('pi') and len(n['pi'])>3)
    conflict=deepcopy(node)
    conflict['p']='-999999:'+node['p'].split(':',1)[1]
    base['cn'].append(conflict)
    with pytest.raises(ValueError,match='same canonical attribute'):
        CompositionUnflattener.from_flattener(f).unflatten(base)


def test_ingestion_rejects_attribute_routes_with_indistinguishable_identity():
    original,_,_,f=flattened()
    # Reused node IDs under separate single-valued attributes cannot be
    # distinguished by p/pi alone. Never silently persist this ambiguity.
    observation=original['content'][0]['items'][0]
    observation['state']=deepcopy(observation['data'])
    with pytest.raises(ValueError,match='duplicate node instances'):
        f.transform_composition({'canonicalJSON':original,'ehr_id':'ehr-identity'})
