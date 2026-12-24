"""Generated arbitrary nested application values stay lossless under RM shortcuts."""
import json
from pathlib import Path
from hypothesis import given, settings, strategies as st
import pytest
from kehrnel.engine.strategies.openehr.rps_dual.ingest.flattener import CompositionFlattener

BUNDLED=json.loads((Path(__file__).parents[2]/'src/kehrnel/engine/strategies/openehr/rps_dual/bundles/shortcuts/shortcuts.json').read_text())
TOKENS=[*BUNDLED['keys'],*BUNDLED['keys'].values(),*BUNDLED['values'],*BUNDLED['values'].values()]
SCALARS=st.one_of(st.none(),st.booleans(),st.integers(min_value=-100000,max_value=100000),st.text(),st.sampled_from(TOKENS))
VALUES=st.recursive(SCALARS,lambda children:st.one_of(st.lists(children,max_size=5),st.dictionaries(st.sampled_from(['name','value','type','items','id']),children,max_size=5)),max_leaves=30)


def flattener():
    f=CompositionFlattener(None,{},'',mappings_content={})
    f.shortcut_keys=BUNDLED['keys'];f.shortcut_vals=BUNDLED['values'];f._refresh_codec()
    return f


@settings(max_examples=100,deadline=None,derandomize=True)
@given(VALUES)
def test_nested_business_values_roundtrip(value):
    f=flattener();original={'_type':'ELEMENT','value':value,'name':{'value':'OBSERVATION'}}
    assert f._expand_sc_deep(f._apply_sc_deep(original))==original


@pytest.mark.parametrize('original,encoded',BUNDLED['keys'].items())
def test_every_shortcut_key_has_an_unambiguous_or_rejected_application_form(original,encoded):
    if original==encoded:return
    f=flattener();payload={'_type':'ELEMENT',original:'authored',encoded:'separate'}
    with pytest.raises(ValueError,match='conflict|overwrite'):
        f._apply_sc_deep(payload)
