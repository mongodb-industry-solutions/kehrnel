"""Published path, value-alternative and repetition rules."""

from copy import deepcopy
from xml.etree import ElementTree as ET
import pytest
from kehrnel.api.domains.openehr.validation import validate_rm
from kehrnel.engine.domains.openehr.simplified import (
    SimplifiedCompositionCodec,
    SimplifiedFormatError,
)
from kehrnel.engine.domains.openehr.simplified.codec import structured_to_flat
from kehrnel.engine.domains.openehr.simplified.datatypes import decode_leaf, encode_leaf
from kehrnel.engine.domains.openehr.simplified.template import Node, NS, alias
from kehrnel.engine.domains.openehr.testing.structured import (
    datatype_cases,
    datatype_payload,
    datatype_template,
    structure_cases,
)
from kehrnel.engine.domains.openehr.testing import data_root


@pytest.mark.parametrize(
    "name,expected",
    [
        ("123 Example", "a123_example"),
        ("Café & blood pressure", "café_blood_pressure"),
        ("血圧", "血圧"),
        ("किताब", "किताब"),
        ("Ⅻ count", "ⅻ_count"),
        ("a\u0301", "a"),
        ("--Name.X--", "--name.x--"),
        ("@@@", "id"),
    ],
)
def test_path_names_use_published_unicode_alphabetic_property(name, expected):
    assert alias(name) == expected


def test_explicit_structured_instance_indices_preserve_order_and_reject_conflicts():
    case = deepcopy(
        next(c for c in structure_cases() if c["id"] == "evaluation-item_table")
    )
    codec = SimplifiedCompositionCodec.from_opt(
        data_root().joinpath("structured", case["template"]).read_text()
    )
    values = case["payload"]["structured_structures"]["values"][0]
    first, second = values.pop("row")
    values.update({"row:1": second, "row:0": first})
    actual = codec.decode(case["payload"])
    assert actual == case["canonical"]
    validate_rm(actual, "Composition")
    values["row"] = [first]
    with pytest.raises(SimplifiedFormatError, match="both array and indexed"):
        codec.decode(case["payload"])
    values.pop("row")
    values["row:01"] = second
    with pytest.raises(SimplifiedFormatError, match="duplicate"):
        codec.decode(case["payload"])


def _choice_node(*types):
    root = ET.fromstring(datatype_template())
    values = []
    for kind in types:
        values.append(
            deepcopy(
                next(
                    n
                    for n in root.iter()
                    if n.findtext("o:rm_type_name", namespaces=NS) == kind
                )
            )
        )
    return Node("ELEMENT", "value", "choice", values=values)


@pytest.mark.parametrize(
    "kind,wire,canonical",
    [
        (
            "DV_COUNT",
            {"|magnitude": 0, "|accuracy": 2.5},
            {"_type": "DV_COUNT", "magnitude": 0, "accuracy": 2.5},
        ),
        (
            "DV_QUANTITY",
            {"|magnitude": 3, "|unit": "kg", "|precision": 2},
            {"_type": "DV_QUANTITY", "magnitude": 3, "units": "kg", "precision": 2},
        ),
        (
            "DV_INTERVAL<DV_COUNT>",
            {"lower": [0], "upper": [3]},
            {
                "_type": "DV_INTERVAL",
                "lower": {"_type": "DV_COUNT", "magnitude": 0},
                "upper": {"_type": "DV_COUNT", "magnitude": 3},
                "lower_unbounded": False,
                "upper_unbounded": False,
                "lower_included": True,
                "upper_included": True,
            },
        ),
    ],
)
def test_metadata_and_intervals_stay_inside_selected_value_branch(
    kind, wire, canonical
):
    from kehrnel.engine.domains.openehr.simplified.datatypes import choice_alias

    node = _choice_node("DV_COUNT", "DV_QUANTITY", "DV_INTERVAL<DV_COUNT>")
    selected = {choice_alias(kind): [wire]}
    assert decode_leaf(node, selected, "choice") == canonical
    encoded = encode_leaf(node, canonical, "choice")
    assert set(encoded) == {choice_alias(kind)}
    assert decode_leaf(node, encoded, "choice") == canonical
    validate_rm(canonical, "UDataValue")


def test_open_coded_value_alternative_uses_other_and_closed_constraint_rejects_it():
    node = _choice_node("DV_TEXT", "DV_CODED_TEXT")
    expected = {"_type": "DV_TEXT", "value": "Unlisted authored meaning"}
    assert (
        decode_leaf(node, {"|other": "Unlisted authored meaning"}, "choice") == expected
    )
    assert encode_leaf(node, expected, "choice") == {
        "|other": "Unlisted authored meaning"
    }
    closed = _choice_node("DV_CODED_TEXT")
    with pytest.raises(SimplifiedFormatError):
        decode_leaf(closed, {"|other": "Unlisted authored meaning"}, "choice")
    with pytest.raises(SimplifiedFormatError):
        decode_leaf(node, {"|other": "text", "|code": "at0010"}, "choice")


def test_proportion_derived_magnitude_is_output_only_and_cannot_change_authored_ratio():
    node = _choice_node("DV_PROPORTION")
    value = {"_type": "DV_PROPORTION", "numerator": 1, "denominator": 3, "type": 0}
    wire = encode_leaf(node, value, "ratio")
    assert wire[""] == 1 / 3
    assert decode_leaf(node, wire, "ratio") == value
    with pytest.raises(SimplifiedFormatError):
        decode_leaf(node, {**wire, "": 0.5}, "ratio")
