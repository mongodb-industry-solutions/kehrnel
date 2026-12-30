"""Compile an OPT into location-scoped Simplified Format paths.

The canonical RM tree is retained; aliases only describe its wire projection.
In particular, terms belong to an archetype *occurrence*, never a global ID.
"""

from __future__ import annotations

from dataclasses import dataclass, field
import re
import regex
from xml.etree import ElementTree as ET

from kehrnel.engine.domains.openehr.templates.semantic_catalog import (
    compile_opt_semantic_catalog_xml,
)

NS = {"o": "http://schemas.openehr.org/v1"}
XSI = "{http://www.w3.org/2001/XMLSchema-instance}type"
ENTRIES = {"OBSERVATION", "EVALUATION", "ACTION", "INSTRUCTION", "ADMIN_ENTRY"}
EVENTS = {"EVENT", "POINT_EVENT", "INTERVAL_EVENT"}
HIDDEN = {"ITEM_TREE", "ITEM_LIST", "ITEM_SINGLE", "ITEM_TABLE", "HISTORY"}
LOCATABLE = (
    ENTRIES
    | EVENTS
    | HIDDEN
    | {"COMPOSITION", "SECTION", "CLUSTER", "ELEMENT", "ACTIVITY"}
)
PRIMITIVES = {
    "STRING",
    "INTEGER",
    "REAL",
    "BOOLEAN",
    "DATE",
    "DATE_TIME",
    "TIME",
    "DURATION",
}


def text(node, path, default=""):
    return node.findtext(path, default, NS).strip()


def alias(name: str) -> str:
    value = (
        re.sub(
            r"_+",
            "_",
            regex.sub(r"[^\p{Alphabetic}0-9_.-]", "_", name),
        )
        .strip("_")
        .lower()
        or "id"
    )
    return "a" + value if value[0].isdigit() else value


def terms_at(node):
    return {
        td.get("code"): {i.get("id"): i.text or "" for i in td.findall("o:items", NS)}
        for td in node.findall("o:term_definitions", NS)
    }


def fixed_name(node):
    for attr in node.findall("o:attributes", NS):
        if text(attr, "o:rm_attribute_name") == "name":
            for inner in attr.findall("o:children/o:attributes", NS):
                if text(inner, "o:rm_attribute_name") == "value":
                    values = inner.findall(".//o:list", NS)
                    if len(values) == 1:
                        return values[0].text
    return None


def bounds(node):
    interval = node.find("o:occurrences", NS)
    if interval is None:
        return 0, 1
    low = int(text(interval, "o:lower", "0"))
    high = (
        None
        if text(interval, "o:upper_unbounded") == "true"
        else int(text(interval, "o:upper", "1"))
    )
    return low, high


@dataclass
class Node:
    rm_type: str
    attribute: str
    alias: str | None
    name: str = ""
    node_id: str = ""
    archetype_id: str = ""
    multiple: bool = False
    minimum: int = 0
    maximum: int | None = 1
    terms: dict = field(default_factory=dict)
    constraints: list = field(default_factory=list)
    children: list["Node"] = field(default_factory=list)
    values: list = field(default_factory=list)
    synthetic: bool = False

    @property
    def leaf(self):
        return (
            self.rm_type == "ELEMENT"
            or self.rm_type.startswith(("DV_", "REFERENCE_RANGE"))
            or self.rm_type
            in PRIMITIVES
            | {
                "CODE_PHRASE",
                "TERM_MAPPING",
                "FEEDER_AUDIT",
                "FEEDER_AUDIT_DETAILS",
                "INSTRUCTION_DETAILS",
                "PARTY_SELF",
                "PARTY_RELATED",
                "PARTY_PROXY",
                "PARTY_IDENTIFIED",
                "OBJECT_REF",
                "PARTICIPATION",
                "LINK",
                "UID",
            }
        )

    def visible_children(self):
        for child in self.children:
            if child.alias is None:
                yield from child.visible_children()
            else:
                yield child


@dataclass
class SimplifiedTemplate:
    template_id: str
    source_digest: str
    rm_version: str
    root: Node
    xml: str

    @classmethod
    def compile(cls, xml: str) -> "SimplifiedTemplate":
        catalog = compile_opt_semantic_catalog_xml(xml)
        root = ET.fromstring(xml)
        definition = root.find("o:definition", NS)
        if definition is None:
            raise ValueError("OPT has no definition")
        compiled = _compile(definition, "", False, {}, 1)
        _assign_aliases(compiled)
        return cls(
            catalog.template.template_id,
            str(catalog.template.source_digest),
            text(root, "o:rm_version", "1.0.4"),
            compiled,
            xml,
        )


def _compile(xml, attribute, multiple, inherited_terms, siblings):
    rm = text(xml, "o:rm_type_name")
    local_terms = terms_at(xml) or inherited_terms
    node_id = text(xml, "o:node_id")
    aid = text(xml, "o:archetype_id/o:value")
    label = (
        fixed_name(xml) or local_terms.get(node_id, {}).get("text") or attribute or rm
    )
    low, high = bounds(xml)
    hidden = rm in HIDDEN or (rm in EVENTS and high == 1 and siblings == 1)
    wire_alias = None if hidden else alias(label) if rm in LOCATABLE else attribute
    n = Node(
        rm,
        attribute,
        wire_alias,
        label,
        node_id,
        aid,
        multiple,
        low,
        high,
        local_terms,
        [xml],
    )
    if rm == "ELEMENT":
        for a in xml.findall("o:attributes", NS):
            if text(a, "o:rm_attribute_name") == "value":
                n.values.extend(a.findall("o:children", NS))
        return n
    if n.leaf:
        n.values = [xml]
        return n
    for a in xml.findall("o:attributes", NS):
        attr = text(a, "o:rm_attribute_name")
        if attr == "name" or (rm in EVENTS and attr == "offset"):
            # EVENT.offset is derived from HISTORY.origin and EVENT.time.
            continue
        children = [
            c
            for c in a.findall("o:children", NS)
            if bounds(c)[1] != 0
            and c.get(XSI) not in {"ARCHETYPE_SLOT", "C_ARCHETYPE_SLOT"}
        ]
        multi = a.get(XSI) == "C_MULTIPLE_ATTRIBUTE"
        for c in children:
            child = _compile(c, attr, multi, local_terms, len(children))
            previous = next(
                (
                    v
                    for v in n.children
                    if not multi
                    and v.attribute == attr
                    and v.rm_type == child.rm_type
                    # ISM_TRANSITION is not LOCATABLE: its OPT node IDs mark
                    # alternatives of one RM attribute, not separate wire fields.
                    and (v.node_id == child.node_id or child.rm_type == "ISM_TRANSITION")
                ),
                None,
            )
            if previous is not None:
                _merge(previous, child)
            else:
                n.children.append(child)
    _add_rm_children(n)
    return n


def _merge(a, b):
    a.constraints.extend(b.constraints)
    a.values.extend(b.values)
    for child in b.children:
        previous = next(
            (
                v
                for v in a.children
                if v.attribute == child.attribute
                and v.rm_type == child.rm_type
                and v.node_id == child.node_id
            ),
            None,
        )
        if previous is None:
            a.children.append(child)
        else:
            _merge(previous, child)


def _add_rm_children(n):
    def add(attr, rm, wire=None, multi=False):
        if not any(c.attribute == attr for c in n.children):
            n.children.append(
                Node(
                    rm,
                    attr,
                    wire or attr,
                    attr,
                    multiple=multi,
                    maximum=None if multi else 1,
                    terms=n.terms,
                    synthetic=True,
                )
            )

    # Hidden wrappers do not own published wire paths. Their synthetic metadata
    # must not steal the visible parent's _uid/_link/_feeder_audit aliases.
    # Canonical-only metadata on a hidden wrapper is retained through |raw.
    if n.rm_type in LOCATABLE and n.alias is not None:
        add("uid", "UID", "_uid")
        add("links", "LINK", "_link", True)
        add("feeder_audit", "FEEDER_AUDIT", "_feeder_audit")
    if n.rm_type == "COMPOSITION":
        for attr, rm in [
            ("language", "CODE_PHRASE"),
            ("territory", "CODE_PHRASE"),
            ("composer", "PARTY_PROXY"),
            ("category", "DV_CODED_TEXT"),
        ]:
            add(attr, rm)
    if n.rm_type in ENTRIES:
        for attr, rm, wire, multi in [
            ("language", "CODE_PHRASE", "language", False),
            ("encoding", "CODE_PHRASE", "encoding", False),
            ("subject", "PARTY_PROXY", "subject", False),
            ("provider", "PARTY_PROXY", "_provider", False),
            ("other_participations", "PARTICIPATION", "_other_participation", True),
            ("workflow_id", "OBJECT_REF", "_work_flow_id", False),
        ]:
            add(attr, rm, wire, multi)
    if n.rm_type in ENTRIES - {"ADMIN_ENTRY"}:
        add("guideline_id", "OBJECT_REF", "_guideline_id")
    if n.rm_type == "ACTION":
        add("instruction_details", "INSTRUCTION_DETAILS", "_instruction_details")
    if n.rm_type == "ISM_TRANSITION":
        add("reason", "DV_TEXT", "_reason", True)
    if n.rm_type == "HISTORY":
        add("origin", "DV_DATE_TIME", "history_origin")
    if n.rm_type in EVENTS | {"ACTION"}:
        add("time", "DV_DATE_TIME")
    if n.rm_type in {"EVENT", "INTERVAL_EVENT"}:
        add("width", "DV_DURATION")
        add("math_function", "DV_CODED_TEXT")
        add("sample_count", "INTEGER", "|sample_count")
    if n.rm_type == "EVENT_CONTEXT":
        for attr, rm, wire, multi in [
            ("start_time", "DV_DATE_TIME", "start_time", False),
            ("setting", "DV_CODED_TEXT", "setting", False),
            ("end_time", "DV_DATE_TIME", "_end_time", False),
            ("location", "STRING", "_location", False),
            (
                "health_care_facility",
                "PARTY_IDENTIFIED",
                "_health_care_facility",
                False,
            ),
            ("participations", "PARTICIPATION", "_participation", True),
        ]:
            add(attr, rm, wire, multi)
    if n.rm_type == "INSTRUCTION":
        add("narrative", "DV_TEXT")
        add("expiry_time", "DV_DATE_TIME", "_expiry_time")
        add("wf_definition", "DV_PARSABLE", "_wf_definition")
    if n.rm_type == "ACTIVITY":
        add("timing", "DV_PARSABLE")
        add("action_archetype_id", "STRING")


def _assign_aliases(node):
    used = set()
    for child in node.visible_children():
        base = child.alias
        count = 0
        while child.alias in used:
            count += 1
            child.alias = f"{base}_{count}"
        used.add(child.alias)
        _assign_aliases(child)
