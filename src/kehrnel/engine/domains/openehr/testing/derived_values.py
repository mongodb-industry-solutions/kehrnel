"""Independent OPT constraints and authored inputs for derived-value tests."""

from copy import deepcopy
from xml.etree import ElementTree as ET

from .structured import datatype_cases, datatype_template

NS = {"o": "http://schemas.openehr.org/v1"}


def proportion_fixture(integral):
    """Constrain the RM function, without inventing a JSON is_integral field."""
    row = deepcopy(next(c for c in datatype_cases() if c["rmType"] == "DV_PROPORTION"))
    tree = ET.fromstring(datatype_template())
    node = next(
        n
        for n in tree.iter()
        if n.findtext("o:rm_type_name", namespaces=NS) == "DV_PROPORTION"
    )
    node.append(
        ET.fromstring(f"""<attributes xmlns="http://schemas.openehr.org/v1" xmlns:xsi="http://www.w3.org/2001/XMLSchema-instance" xsi:type="C_SINGLE_ATTRIBUTE">
      <rm_attribute_name>is_integral</rm_attribute_name><existence><lower>1</lower><upper>1</upper></existence>
      <children xsi:type="C_PRIMITIVE_OBJECT"><rm_type_name>BOOLEAN</rm_type_name>
        <item xsi:type="C_BOOLEAN"><true_valid>{str(integral).lower()}</true_valid><false_valid>{str(not integral).lower()}</false_valid></item>
      </children></attributes>""")
    )
    return row, ET.tostring(tree, encoding="utf-8")
