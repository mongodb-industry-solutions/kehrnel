from copy import deepcopy
from datetime import datetime, timezone
import pytest
from bson import BSON, ObjectId
from kehrnel.engine.strategies.openehr.rps_dual.migration import (
    MigrationError, dictionary_tokens, rewrite_document, rewrite_path,
)

TOKENS = {"1", "2", "-1", "-2"}

@pytest.mark.parametrize("source", ["-1.2.1", "-1:2:1", "-1/2/1"])
def test_mixed_existing_encodings_converge(source):
    assert rewrite_path(source, source_separators=[".", ":", "/"], target_separator=":", tokens=TOKENS) == "-1:2:1"

def test_preserves_bson_envelope_clinical_values_and_sibling_identity():
    original = {"_id": ObjectId(), "comp_id": "id::server::3", "time_c": datetime.now(timezone.utc),
                "cn": [{"p": "-1.2.1", "pi": [0, 1], "kp": "content.0.items.1",
                        "data": {"value": "clinical.value:unchanged", "_rps_original_value": "2026-01-02T03:04:05.123456789+02:00"}}]}
    baseline = BSON.encode(original)
    result = rewrite_document(original, nodes_field="cn", tokens=TOKENS)
    assert BSON.encode(original) == baseline
    result["cn"][0]["p"] = original["cn"][0]["p"]
    assert BSON.encode(result) == baseline

def test_root_and_idempotence():
    doc = {"_id": "x", "sn": [{"p": "1"}, {"p": "-1:2:1"}]}
    once = rewrite_document(doc, nodes_field="sn", tokens=TOKENS)
    assert rewrite_document(once, nodes_field="sn", tokens=TOKENS) == once

@pytest.mark.parametrize("path", ["", None, "-1.999.1", "-1..1", "-1.2:1"])
def test_unknown_or_malformed_encoding_stops_migration(path):
    with pytest.raises(MigrationError):
        rewrite_path(path, source_separators=[".", ":"], target_separator=":", tokens=TOKENS)

def test_ambiguous_literal_code_is_not_guessed():
    with pytest.raises(MigrationError):
        rewrite_path("a.b", source_separators=["."], target_separator=":", tokens={"a.b", "a", "b"})

def test_separator_collision_stops_migration():
    with pytest.raises(MigrationError):
        rewrite_path("a:b/c", source_separators=["/"], target_separator=":", tokens={"a:b", "c"})

def test_compact_token_identities_are_preserved():
    assert rewrite_path("D1/B12/A3", source_separators=["/"], target_separator=":", tokens={"D1", "B12", "A3"}) == "D1:B12:A3"

def test_dictionary_counters_are_not_tokens():
    assert dictionary_tokens({"_id":"ar_code", "_max":99, "at":{"at0001":-1}, "openEHR-EHR-CLUSTER":{"example":{"v1":2}}}) == {"-1", "2"}

@pytest.mark.parametrize("convention,expected", [("significant_digits","D1"), ("leading_zeros","A1")])
def test_compact_convention_is_independent_of_delimiter(convention, expected):
    from types import SimpleNamespace
    from kehrnel.engine.strategies.openehr.rps_dual.ingest.flattener import CompositionFlattener
    from kehrnel.engine.strategies.openehr.rps_dual.query.transformers.archetype_resolver import ArchetypeResolver
    for separator in (".", ":", "/"):
        flattener = SimpleNamespace(compact_prefix_convention=convention, path_separator=separator)
        assert CompositionFlattener._encode_at_compact(flattener, "at0001") == expected
        resolver = ArchetypeResolver(None, separator=separator, compact_prefix_convention=convention)
        assert resolver._encode_at_compact_prefix("at0001") == expected


def test_explicit_dictionary_recode_updates_selectors_and_ancestors_only():
    from kehrnel.engine.strategies.openehr.rps_dual.migration import recode_document
    original = {"_id":"original", "sn":[{"p":"-1.3.1", "anc":["1","3"], "pi":[2,0,-1], "kp":["i"],
        "data":{"ani":-1,"ad":{"ai":3},"value":{"magnitude":3,"value":"3.1"}}}]}
    result = recode_document(original, nodes_field="sn", source_separator=".", code_map={"-1":-1,"3":21,"1":1})
    node = result['sn'][0]
    assert node['p'] == '-1:21:1'
    assert node['anc'] == ['1','21']
    assert node['data']['ad']['ai'] == 21
    assert node['data']['value'] == original['sn'][0]['data']['value']
    assert node['pi'] == original['sn'][0]['pi'] and node['kp'] == ['i']
    assert original['sn'][0]['p'] == '-1.3.1'


def test_recode_rejects_collapsed_code_identities():
    from kehrnel.engine.strategies.openehr.rps_dual.migration import recode_document
    with pytest.raises(MigrationError, match="collapse"):
        recode_document({'cn':[{'p':'1.2'}]}, nodes_field='cn', source_separator='.', code_map={'1':3,'2':3})
