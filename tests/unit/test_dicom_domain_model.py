import json
from pathlib import Path

import pytest

from kehrnel.engine.domains.dicom import data_elements, json_model, sop_classes
from kehrnel.engine.strategies.dicom.tiered_store import metadata_profile

HEADER = {
    "00080016": {"vr": "UI", "Value": ["1.2.840.10008.5.1.4.1.1.2"]},
    "00180050": {"vr": "DS", "Value": ["1.25"]},
    "00280010": {"vr": "US", "Value": [512]},
    "00080060": {"vr": "CS", "Value": "CT"},
    "7FE00010": {"vr": "OW", "BulkDataURI": "http://example/pixels"},
    "52009229": {"vr": "SQ", "Value": [
        {"00289110": {"vr": "SQ", "Value": [{"00180050": {"vr": "DS", "Value": ["0.6"]}}]}},
    ]},
}


def test_values_accept_bare_scalar_and_reject_non_objects():
    assert json_model.values(HEADER, "00080060") == ["CT"]
    assert json_model.first(HEADER, "00099999", "none") == "none"
    with pytest.raises(json_model.DicomJsonError):
        json_model.values({"00080060": "CT"}, "00080060")


def test_read_path_follows_sequences_and_skips_bulk_data():
    assert json_model.read_path(HEADER["52009229"], ["*", "00289110", "*", "00180050"]) == [("0.6", "DS")]
    assert json_model.read_path(HEADER["7FE00010"], []) == []
    paths = [path for path, _, _ in json_model.walk(HEADER)]
    assert "/52009229[0]/00289110[0]/00180050" in paths


def test_typed_checks_vr_and_integer_values():
    assert json_model.typed(HEADER["00180050"], "DS", "number") == 1.25
    assert json_model.typed(HEADER["00280010"], "US", "number") == 512
    with pytest.raises(json_model.DicomJsonError):
        json_model.typed(HEADER["00180050"], "IS", "number")
    with pytest.raises(json_model.DicomJsonError):
        json_model.typed({"vr": "IS", "Value": ["1.5"]}, "IS", "number")


def test_uid_syntax():
    assert json_model.is_uid("1.2.840.10008.5.1.4.1.1.2")
    assert not json_model.is_uid("1.2.abc")
    assert not json_model.is_uid("1." + "2" * 64)


@pytest.mark.parametrize("uid,family", [
    ("1.2.840.10008.5.1.4.1.1.2", "CT"),
    ("1.2.840.10008.5.1.4.1.1.88.33", "SR"),
    ("1.2.840.10008.5.1.4.1.1.11.1", "PR"),
    ("1.2.840.10008.5.1.4.1.1.66.4", "SEG"),
    ("1.2.3", "OTHER"),
])
def test_sop_class_family(uid, family):
    assert sop_classes.family(uid) == family


def test_applicability_by_family():
    assert sop_classes.applies(["IMAGE"], "CT")
    assert not sop_classes.applies(["IMAGE"], "SR")
    assert sop_classes.applies(["ALL"], "SR")


def test_domain_elements_hold_only_standard_facts():
    allowed = {"key", "keyword", "tag", "vr", "name", "unit", "type", "appliesTo", "context"}
    for element in data_elements.catalog()["elements"]:
        assert set(element) <= allowed
        assert json_model.TAG_RE.fullmatch(element["tag"])


def test_strategy_profile_plus_domain_elements_reproduce_the_pinned_registry():
    pinned = Path("src/kehrnel/engine/domains/dicom/samples/idc-metadata/1.0.0/metadata_registry.json")
    assert metadata_profile.registry() == json.loads(pinned.read_text())


def test_wildcard_and_da_matching_helpers():
    import re
    from datetime import date, datetime, timezone
    from kehrnel.engine.domains.dicom import matching
    regex = matching.wildcard_regex("chest*ct?")
    assert re.match(regex, "chest abdomen ct1") and not re.match(regex, "chest ct")
    assert re.match(matching.wildcard_regex("a.b"), "a.b") and not re.match(matching.wildcard_regex("a.b"), "axb")
    assert matching.da(date(2026, 3, 1)) == "20260301"
    assert matching.da(datetime(2026, 3, 1, tzinfo=timezone.utc)) == "20260301"
    assert matching.da("20260301") is None
