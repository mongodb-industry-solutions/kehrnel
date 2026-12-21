from copy import deepcopy
from itertools import permutations
from pathlib import Path
import json

import pytest
from bson.binary import Binary
from uuid import uuid4

from kehrnel.analytics import AnalyticsClient
from kehrnel.engine.domains.openehr.analytics import Converter, RuleSet, SourceFields
from kehrnel.engine.domains.openehr.analytics.source import SourceError
from kehrnel.engine.domains.openehr.analytics.store import decide

ROOT = Path(__file__).resolve().parents[3]
AT = "2026-11-18T00:00:00Z"


@pytest.fixture
def converter():
    rules = json.loads((ROOT / "examples/openehr_analytics/config.canonical.json").read_text())["rules"]
    return Converter(RuleSet.compile(rules), source_namespace="synthetic-validation")


@pytest.fixture
def document():
    return json.loads((ROOT / "examples/openehr_analytics/composition.canonical.json").read_text())


@pytest.mark.parametrize("version", [None, 1, "uid::system::3"])
def test_minimal_delete_without_rules_or_decoder(version):
    class Decoder:
        def decode(self, document):
            pytest.fail("Deletes must not decode")
    converter = Converter(RuleSet.compile([]), source_namespace="source",
                          fields=SourceFields(version="version"), decoder=Decoder())
    cid = uuid4()
    result = converter.convert({"_id": Binary.from_uuid(cid), "version": version},
                               accepted_at=AT, deleted=True)
    assert result.composition_id == str(cid)
    assert result.source_version == (0 if version is None else 1 if version == 1 else 3)
    assert result.status == "deleted" and result.rule_revision is None
    assert result.activity is None and result.source_ref is None and result.facts == []


@pytest.mark.parametrize("version", [True, False, "", 0, -1, "uid::sys::x", 1.2])
def test_invalid_delete_version_is_not_unversioned(version, converter):
    with pytest.raises(SourceError):
        converter.convert({"_id": "id", "composition_version": version}, accepted_at=AT, deleted=True)


@pytest.mark.parametrize("old_version", [1, 2, 3])
@pytest.mark.parametrize("new_version", [1, 2, 3])
@pytest.mark.parametrize("old_deleted", [False, True])
@pytest.mark.parametrize("new_deleted", [False, True])
def test_version_delete_order_matrix(converter, document, old_version, new_version, old_deleted, new_deleted):
    def state(version, deleted):
        return converter.convert({**document, "composition_version": version},
                                 accepted_at=AT, deleted=deleted).state()
    if new_version < old_version:
        expected = "stale"
    elif new_version > old_version:
        expected = "write"
    elif new_deleted:
        expected = "unchanged" if old_deleted else "write"
    elif old_deleted:
        expected = "stale"
    else:
        expected = "unchanged"
    assert decide(state(old_version, old_deleted), state(new_version, new_deleted)) == expected


def test_out_of_order_replay_converges(converter, document):
    events = [converter.convert({**document, "composition_version": n}, accepted_at=AT, deleted=d).state()
              for n, d in [(1, False), (2, False), (2, True), (3, False), (3, True)]]
    for order in permutations(events):
        current = None
        for incoming in order:
            if decide(current, incoming) == "write":
                current = incoming
        assert current["source_version"] == 3 and current["status"] == "deleted"


def test_patient_is_excluded_but_clinical_change_is_detected(converter, document):
    before = converter.convert(document, accepted_at=AT)
    moved = converter.convert({**document, "ehr_id": "survivor"}, accepted_at=AT)
    assert before.source_fingerprint == moved.source_fingerprint
    assert before.legacy_fingerprint != moved.legacy_fingerprint
    assert decide(before.state(), moved.state()) == "write"
    changed = converter.convert({**document, "provider_id": "changed"}, accepted_at=AT)
    with pytest.raises(ValueError, match="content changed"):
        decide(before.state(), changed.state())


def test_custom_patient_field_is_excluded(converter, document):
    custom = Converter(converter.rules, source_namespace=converter.namespace,
                       fields=SourceFields(patient_id="patient"))
    document["patient"] = document.pop("ehr_id")
    a = custom.convert(document, accepted_at=AT)
    document["patient"] = "survivor"
    assert a.source_fingerprint == custom.convert(document, accepted_at=AT).source_fingerprint


def test_source_version_precedes_rule_epoch(converter, document):
    current = converter.convert(document, accepted_at=AT).state()
    assert decide({**current, "rule_epoch": 5}, {**current, "source_version": 2}) == "write"
    assert decide({**current, "source_version": 2}, {**current, "rule_epoch": 5}) == "stale"
    assert decide(current, {**current, "rule_epoch": 2}) == "write"


def test_api_from_config_rejects_wrong_database_before_loading_rules():
    from types import SimpleNamespace
    with pytest.raises(ValueError, match="configured analytics database"):
        AnalyticsClient.from_config({"database": "expected"}, SimpleNamespace(name="source"))


def test_new_source_cannot_reuse_an_immutable_rule_epoch(converter, document):
    old = converter.convert(document, accepted_at=AT).state()
    with pytest.raises(ValueError, match='epoch was reused'):
        decide(old, {**old, 'source_version': old['source_version'] + 1,
                     'rule_revision': 'different-contents'})
