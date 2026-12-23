from copy import deepcopy
import random
import pytest
from bson import BSON
from tests.fixtures.rps_occurrence_fixture import flattened
from tests.fixtures.rps_inline_path import pack_document, unpack_document
from kehrnel.engine.strategies.openehr.rps_dual.ingest.unflattener import CompositionUnflattener

@pytest.mark.parametrize('separator',['.',':','/','|','~'])
def test_inline_base_and_mirror_are_lossless(separator):
    original,base,mirror,f=flattened(separator)
    for document,nodes in [(base,'cn'),(mirror,'sn')]:
        packed=pack_document(document,nodes=nodes,separator=separator)
        assert all('pi' not in n for n in packed[nodes])
        restored=unpack_document(BSON.encode(packed).decode(),nodes=nodes,separator=separator)
        assert restored==document
        assert len(BSON.encode(packed))<len(BSON.encode(document))
    restored=unpack_document(pack_document(base,separator=separator),separator=separator)
    assert CompositionUnflattener.from_flattener(f).unflatten(restored)==original
    assert f.project_search_from_flattened(restored)==mirror

@pytest.mark.parametrize('bad',['1[-1]','1[]','1[true]','1[01]','1[0][1]','1[x]','1:','x',''])
def test_malformed_inline_tokens_fail(bad):
    doc={'_rps_path_encoding':'inline-instance-v1','cn':[{'p':bad,'data':{}}]}
    with pytest.raises(ValueError):unpack_document(doc)

def test_random_occurrences_roundtrip_without_losing_zero_or_scalar_edges():
    randomizer=random.Random(19)
    for _ in range(250):
        depth=randomizer.randint(1,20)
        node={'p':':'.join(str(randomizer.randint(-5000,5000)) for _ in range(depth)),
              'pi':[randomizer.choice([-1,0,1,10,1000]) for _ in range(depth)],'kp':['items'],'data':{}}
        original={'cn':[node]}
        restored=unpack_document(pack_document(original))
        assert restored['cn'][0]['p']==node['p']
        assert restored['cn'][0].get('pi',[-1]*depth)==node['pi']
        assert restored['cn'][0]['kp']==node['kp']
