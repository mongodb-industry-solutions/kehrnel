"""Independent controls for authored values, identity and projection types."""
from copy import deepcopy
import pytest
from bson import BSON
from kehrnel.engine.strategies.openehr.rps_dual.ingest.flattener import CompositionFlattener
from kehrnel.engine.strategies.openehr.rps_dual.ingest.unflattener import CompositionUnflattener

ROOT = 'openEHR-EHR-COMPOSITION.integrity.v1'

def flattener(**kwargs):
    result = CompositionFlattener(None, {'apply_shortcuts': True}, '', mappings_content={}, **kwargs)
    result.shortcut_keys = {'value':'v', 'name':'n', 'archetype_node_id':'ani'}
    result.shortcut_vals = {'DV_BOOLEAN':'db', 'ELEMENT':'U', 'OBSERVATION':'O'}
    result._refresh_codec()
    return result

@pytest.mark.parametrize('text', ['DV_BOOLEAN','ELEMENT','OBSERVATION','db','U','O'])
def test_value_shortcuts_only_change_rm_type(text):
    f=flattener()
    authored={'_type':'ELEMENT','name':{'value':text},'value':{'_type':'DV_TEXT','value':text},'identifier':{'type':text}}
    encoded=f._apply_sc_deep(authored)
    assert encoded['_type']=='U'
    assert encoded['n']['v']==text
    assert encoded['v']['v']==text
    assert f._expand_sc_deep(encoded)==authored


def test_key_shortcuts_cannot_silently_overwrite_application_keys():
    f=flattener()
    with pytest.raises(ValueError, match='shortcut|key'):
        f._apply_sc_deep({'name':'first','n':'second'})

@pytest.mark.parametrize('conflicting',[False,True])
def test_authored_archetype_identity_and_type_marker_survive_roundtrip(conflicting):
    f=flattener()
    original={'_type':'COMPOSITION','archetype_node_id':ROOT,'name':{'_type':'DV_TEXT','value':'Example'},
        'archetype_details':{'archetype_id':{'_type':'ARCHETYPE_ID','value':ROOT if not conflicting else 'openEHR-EHR-COMPOSITION.other.v1'},'template_id':{'value':'Integrity.v1'}}}
    raw={'_id':'example::test::1','ehr_id':'example-ehr','canonicalJSON':deepcopy(original)}
    base,_=f.transform_composition(raw)
    unflatten=CompositionUnflattener(codec=f.path_codec,shortcuts=f.shortcut_keys,value_shortcuts=f.shortcut_vals)
    assert unflatten.unflatten(base)==original
    assert raw['canonicalJSON']==original


def test_all_bundled_shortcuts_preserve_ordinary_nested_strings():
    import json
    from pathlib import Path
    bundled = Path(__file__).parents[2] / 'src/kehrnel/engine/strategies/openehr/rps_dual/bundles/shortcuts/shortcuts.json'
    data = json.loads(bundled.read_text())
    f = flattener()
    f.shortcut_keys = data.get('keys', data.get('items', {}))
    f.shortcut_vals = data.get('values', {})
    for text in [*f.shortcut_keys, *f.shortcut_keys.values(), *f.shortcut_vals, *f.shortcut_vals.values()]:
        original = {'_type':'ELEMENT', 'name':{'_type':'DV_TEXT', 'value':text}, 'value':{'_type':'DV_TEXT','value':text}, 'extensions':[{'type':text,'items':[text,None,False]}]}
        assert f._expand_sc_deep(f._apply_sc_deep(original)) == original


def test_version_family_mapping_is_not_silently_reused():
    fields=[{'path':'/context/location','extract':'location'}]
    f=CompositionFlattener(None, {}, '', mappings_content={'templates':[{'templateId':'Example.v1','fields':fields}]})
    assert f._get_simple_fields_for('Example.v1') == fields
    assert f._get_simple_fields_for('Example.v2') is None
    from kehrnel.engine.strategies.openehr.rps_dual.strategy import _mapped_template_filter
    assert _mapped_template_filter('tid',['Example.v1']) == {'$or':[{'tid':{'$in':['Example.v1']}}]}
    from kehrnel.engine.strategies.openehr.rps_dual.ingest.exceptions_g import FlattenerError
    with pytest.raises(FlattenerError, match='Conflicting mappings'):
        CompositionFlattener(None, {}, '', mappings_content={'templates':[{'templateId':'Example.v1','fields':fields},{'templateId':'Example.v1','fields':[{'path':'/content','extract':'content'}]}]})


@pytest.mark.parametrize('separator',[':', '/'])
def test_leading_zero_encoding_is_injective_and_reloadable(separator):
    from kehrnel.engine.strategies.openehr.rps_dual.ingest.at_codes import encode_compact
    selectors=['at0','at00','at000','at0000','at029','at0029','at00001','at1','at123456789','at0001.1','at0001.10.2','at001.1']
    values=[encode_compact(s,'leading_zeros',separator) for s in selectors]
    assert len(set(values)) == len(selectors)
    assert values[4:6] == ['C29','B29']
    f=CompositionFlattener(None,{'paths':{'separator':separator}},'',mappings_content={},coding_opts={'atcodes':{'strategy':'compact_prefix','compact_prefix_convention':'leading_zeros'}})
    assert [f._at_code_to_int(s) for s in selectors] == values
    from kehrnel.engine.strategies.openehr.rps_dual.ingest.encoding import PathCodec
    codec=PathCodec(at_codes=dict(f.path_codec.at_codes),separator=separator)
    for selector, value in zip(selectors,values):
        assert codec.decode_path(value,'profile.codedpath') == [selector]
    from kehrnel.engine.strategies.openehr.rps_dual.query.transformers.archetype_resolver import ArchetypeResolver
    resolver=ArchetypeResolver(None,atcode_strategy='compact_prefix',separator=separator,compact_prefix_convention='leading_zeros')
    assert [resolver._synthesize_at_code(s) for s in selectors] == values


@pytest.mark.parametrize('selector',['at','at-1','at1.','at1..2','at1x','at 01'])
def test_malformed_local_identifiers_are_rejected(selector):
    from kehrnel.engine.strategies.openehr.rps_dual.ingest.at_codes import encode_compact
    with pytest.raises(ValueError,match='Invalid'): encode_compact(selector)


def test_legacy_collisions_are_rejected_without_reassigning_dictionary():
    f=flattener();assert f._at_code_to_int('at029') == -29
    with pytest.raises(ValueError,match='collision'): f._at_code_to_int('at0029')
    assert f.code_book['at'] == {'at029':-29}


@pytest.mark.parametrize('file',['Test_dv_boolean.v0__.json','ips_canonical.json','informe_amb_1_arquetip_OBS.json','minimal_action2_1.json'])
def test_public_compositions_preserve_every_authored_value(file):
    import json
    from pathlib import Path
    directory=Path(__file__).parents[2]/'src/kehrnel/engine/domains/openehr/testing/data/public/compositions'
    original=json.loads((directory/file).read_text())
    f=CompositionFlattener(None,{},'',mappings_content={},coding_opts={'atcodes':{'strategy':'compact_prefix','compact_prefix_convention':'leading_zeros'}})
    bundled=json.loads((Path(__file__).parents[2]/'src/kehrnel/engine/strategies/openehr/rps_dual/bundles/shortcuts/shortcuts.json').read_text())
    f.shortcut_keys=bundled['keys'];f.shortcut_vals=bundled['values'];f._refresh_codec()
    raw={'_id':'public::test::1','ehr_id':'public-ehr','canonicalJSON':deepcopy(original)}
    base,_=f.transform_composition(raw)
    assert CompositionUnflattener.from_flattener(f).unflatten(BSON.encode(base).decode())==original
    assert raw['canonicalJSON']==original


@pytest.mark.parametrize('shortcuts',[False,True])
@pytest.mark.parametrize('profile',['negative_int','literal','compact_prefix'])
def test_search_rebuild_keeps_field_maps_envelopes_and_bson_types(shortcuts,profile):
    from tests.integration.test_rps_public_integrity import public_weight,make_flattener
    original=public_weight();f=make_flattener(original,shortcuts=shortcuts,at_strategy=profile)
    f.compact_prefix_convention='leading_zeros'
    if shortcuts:
        f.shortcut_keys={'archetype_node_id':'ani','name':'n','value':'v'};f.shortcut_vals={'DV_TEXT':'dvt'};f._refresh_codec()
    f.field_map={'compositions':{'tid':'template','comp_id':'composition','cn':'nodes'},'composition_nodes':{'p':'path','pi':'instances','data':'payload'},'search':{'tid':'template','sn':'projections'},'search_nodes':{'p':'path','data':'payload'}}
    f.base_envelope_fields={'audit.user':'base_user'};f.search_envelope_fields={'audit.user':'search_user'}
    base,live=f.transform_composition({'_id':'public::test::1','ehr_id':'public-ehr','canonicalJSON':original,'audit':{'user':'synthetic'}})
    base=BSON.encode(base).decode()
    before=deepcopy(base)
    assert BSON.encode(live)==BSON.encode(f.project_search_document(base))
    assert BSON.encode(live)==BSON.encode(f.project_search_from_flattened(base))
    assert base==before


def test_missing_composition_identity_is_rejected_instead_of_invented():
    from kehrnel.engine.strategies.openehr.rps_dual.ingest.exceptions_g import FlattenerError
    with pytest.raises(FlattenerError,match='archetype_node_id'):
        flattener().transform_composition({'_id':'example::test::1','ehr_id':'example-ehr','canonicalJSON':{'_type':'COMPOSITION'}})


@pytest.mark.asyncio
@pytest.mark.parametrize('strategy,convention,stored',[('negative_int','legacy',-29),('compact_prefix','significant_digits','C29')])
async def test_query_fallback_cannot_match_another_local_identifier(strategy,convention,stored):
    from kehrnel.engine.strategies.openehr.rps_dual.query.transformers.archetype_resolver import ArchetypeResolver
    resolver=ArchetypeResolver(None,code_items={'at029':stored},atcode_strategy=strategy,compact_prefix_convention=convention)
    assert await resolver.get_at_code('at029')==stored
    assert await resolver.get_at_code('at0029') is None
    assert 'at0029' not in resolver._at_code_to_int_cache


def test_secondary_projection_cannot_reuse_another_local_identifier():
    f=CompositionFlattener(None,{'role':'secondary'},'',mappings_content={})
    f.code_book['at']['at029']=-29
    with pytest.raises(ValueError,match='collision'):f._at_code_to_int('at0029')
