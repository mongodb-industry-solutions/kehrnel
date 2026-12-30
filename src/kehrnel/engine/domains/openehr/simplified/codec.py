"""Template-aware openEHR FLAT / STRUCTURED composition conversion.

All conversion happens before canonical persistence or strategy projection.
Unknown paths and conflicting representations are errors, never dropped data.
"""

from __future__ import annotations

from copy import deepcopy
from datetime import datetime, timezone
from dateutil.parser import isoparse
from xml.etree import ElementTree as ET
import re

from .template import SimplifiedTemplate, Node, LOCATABLE, ENTRIES, EVENTS
from .datatypes import (
    decode_leaf,
    encode_leaf,
    empty_leaf,
    code_phrase,
    coded,
    dv,
    code_constraints,
    locatable_name,
    OPENEHR_TERMS,
)
from .errors import SimplifiedFormatError
from .terminology import OPENEHR_GROUPS

STRUCTURED = "application/openehr.wt.structured+json"
FLAT = "application/openehr.wt.flat+json"
MAX_ITEMS = 100_000
MAX_DEPTH = 128
MAX_INDEX = 10_000
MAX_TEXT_BYTES = 16 * 1024 * 1024


def _check_size(value):
    stack = [(value, 0)]
    count = 0
    size = 0
    while stack:
        item, depth = stack.pop()
        count += 1
        if count > MAX_ITEMS or depth > MAX_DEPTH:
            raise SimplifiedFormatError("/", "Composition exceeds conversion limits")
        if isinstance(item, dict):
            if any(not isinstance(k, str) for k in item):
                raise SimplifiedFormatError("/", "Object keys must be strings")
            size += sum(len(k.encode("utf-8")) for k in item)
            stack.extend((v, depth + 1) for v in item.values())
        elif isinstance(item, list):
            stack.extend((v, depth + 1) for v in item)
        elif isinstance(item, str):
            size += len(item.encode("utf-8"))
        if size > MAX_TEXT_BYTES:
            raise SimplifiedFormatError(
                "/", "Composition text exceeds conversion limits"
            )


def _empty(value):
    if value is None:
        return True
    if isinstance(value, (dict, list)):
        return all(
            _empty(v) for v in (value.values() if isinstance(value, dict) else value)
        )
    return False


def flat_to_structured(payload):
    """Expand paths, retaining explicit instance positions and scalar attributes."""
    if not isinstance(payload, dict):
        raise SimplifiedFormatError("/", "Expected a JSON object")
    _check_size(payload)
    result = {}
    allocated = 0
    for path, value in payload.items():
        if path.startswith("ctx/"):
            result[path] = deepcopy(value)
            continue
        base, sep, suffix = path.partition("|")
        parts = base.split("/")
        if any(not p for p in parts):
            raise SimplifiedFormatError(path, "Empty path segment")
        current = result
        for pos, part in enumerate(parts):
            match = re.fullmatch(r"([^:]+)(?::(\d+))?", part)
            if not match:
                raise SimplifiedFormatError(path, "Invalid instance index")
            key, index = match.group(1), int(match.group(2) or 0)
            if index > MAX_INDEX:
                raise SimplifiedFormatError(
                    path, "Instance index exceeds conversion limit"
                )
            terminal = pos == len(parts) - 1
            if pos == 0:
                if match.group(2):
                    raise SimplifiedFormatError(path, "Composition root cannot repeat")
                if terminal:
                    raise SimplifiedFormatError(path, "Flat paths must include a field")
                current = current.setdefault(key, {})
                continue
            values = current.setdefault(key, [])
            if not isinstance(values, list):
                raise SimplifiedFormatError(path, "Conflicting path containers")
            allocated += max(0, index + 1 - len(values))
            if allocated > MAX_ITEMS:
                raise SimplifiedFormatError(
                    path, "Expanded composition exceeds conversion limits"
                )
            while len(values) <= index:
                values.append(None)
            existing = values[index]
            if terminal:
                if sep:
                    if existing is None:
                        existing = {}
                    elif not isinstance(existing, dict):
                        existing = {"": existing}
                    prop = "|" + suffix
                    if prop in existing:
                        raise SimplifiedFormatError(path, "Duplicate value attribute")
                    existing[prop] = deepcopy(value)
                    values[index] = existing
                elif isinstance(existing, dict):
                    if "" in existing:
                        raise SimplifiedFormatError(path, "Duplicate scalar value")
                    existing[""] = deepcopy(value)
                elif existing is not None:
                    raise SimplifiedFormatError(path, "Conflicting scalar value")
                else:
                    values[index] = deepcopy(value)
            else:
                if existing is None:
                    existing = {}
                    values[index] = existing
                if not isinstance(existing, dict):
                    if not parts[pos + 1].startswith("_"):
                        raise SimplifiedFormatError(
                            path, "A scalar cannot contain child fields"
                        )
                    existing = {"": existing}
                    values[index] = existing
                current = existing
    return result


def structured_to_flat(payload, template=None):
    result = {}

    def walk(value, path, node=None):
        if isinstance(value, dict):
            children = (
                {c.alias: c for c in node.visible_children()}
                if node and not node.leaf
                else {}
            )
            if not path and template:
                children = {template.root.alias: template.root}
            for key, child in value.items():
                if key == "|raw":
                    result[path + key] = deepcopy(child)
                else:
                    walk(
                        child,
                        path
                        + (
                            ""
                            if key.startswith("|") or not key
                            else "/"
                            if path
                            else ""
                        )
                        + key,
                        children.get(key),
                    )
        elif isinstance(value, list):
            indexed = len(value) > 1 or (node is not None and node.maximum != 1)
            for index, child in enumerate(value):
                walk(child, f"{path}:{index}" if indexed else path, node)
        else:
            result[path] = value

    walk(payload, "")
    return result


class SimplifiedCompositionCodec:
    def __init__(self, template: SimplifiedTemplate):
        self.template = template

    @classmethod
    def from_opt(cls, xml: str):
        return cls(SimplifiedTemplate.compile(xml))

    def decode(
        self,
        payload: dict,
        *,
        format="STRUCTURED",
        default_time: str | None = None,
        validate=True,
        metadata: dict | None = None,
    ):
        _check_size(payload)
        if format.upper() == "FLAT":
            payload = flat_to_structured(payload)
        elif format.upper() != "STRUCTURED":
            raise SimplifiedFormatError("/", "Unsupported composition format")
        if not isinstance(payload, dict):
            raise SimplifiedFormatError("/", "Expected a JSON object")
        ctx = {}
        for key, value in payload.items():
            if key.startswith("ctx/"):
                ctx[key[4:]] = value
        nested = payload.get("ctx", {})
        if not isinstance(nested, dict):
            raise SimplifiedFormatError("ctx", "Context must be an object")
        for key, value in nested.items():
            if key in ctx:
                raise SimplifiedFormatError(
                    "ctx/" + key, "Context is supplied in both nested and flat form"
                )
            ctx[key] = value
        if "template_id" in ctx and ctx.pop("template_id") != self.template.template_id:
            raise SimplifiedFormatError(
                "ctx/template_id",
                "Context template ID conflicts with the registered OPT",
            )
        vendor = {}
        for key in ("tags", "generic_fields"):
            if key in ctx:
                vendor[key] = ctx.pop(key)
        if vendor:
            if metadata is None:
                raise SimplifiedFormatError(
                    "ctx",
                    "Better metadata requires a metadata collector so it is not discarded",
                )
            if "generic_fields" in vendor and not isinstance(
                vendor["generic_fields"], dict
            ):
                raise SimplifiedFormatError("ctx/generic_fields", "Expected an object")
            if "tags" in vendor:
                tags = vendor["tags"]
                if (
                    not isinstance(tags, list)
                    or len(tags) > 256
                    or any(
                        not isinstance(t, dict)
                        or set(t) != {"tag", "value"}
                        or not isinstance(t["tag"], str)
                        or not t["tag"]
                        or not isinstance(t["value"], str)
                        for t in tags
                    )
                ):
                    raise SimplifiedFormatError(
                        "ctx/tags", "Expected at most 256 tag/value string pairs"
                    )
        if metadata is not None:
            metadata.update(
                {
                    "format": format.upper(),
                    "template_source_digest": self.template.source_digest,
                }
            )
            if vendor:
                metadata["context"] = deepcopy(vendor)
        roots = [k for k in payload if k != "ctx" and not k.startswith("ctx/")]
        expected = self.template.root.alias
        if roots != [expected]:
            raise SimplifiedFormatError(
                "/",
                f"Expected root {expected!r} for template {self.template.template_id!r}; found {roots!r}",
                "OPENEHR_TEMPLATE_ROOT_MISMATCH",
            )
        value = payload[expected]
        if isinstance(value, list):
            if len(value) != 1:
                raise SimplifiedFormatError(
                    expected, "Composition root must occur once"
                )
            value = value[0]
        from .context import reference_defaults

        token = reference_defaults.set(ctx)
        try:
            result = self._decode_node(self.template.root, value, expected)
            if result is None:
                raise SimplifiedFormatError(expected, "Composition contains no values")
            self._defaults(result, ctx, default_time)
        finally:
            reference_defaults.reset(token)
        if validate:
            self.validate(result)
        return result

    def _decode_node(self, node, value, path):
        # Check typed leaves before generic container emptiness: an unknown
        # attribute containing null is still an unknown attribute.
        if node.leaf:
            element_metadata = {}
            if node.rm_type == "ELEMENT":
                from .structures import decode_element_metadata

                value, element_metadata = decode_element_metadata(value, path)
                if "null_flavour" in element_metadata:
                    if not empty_leaf(node, value, path):
                        raise SimplifiedFormatError(
                            path, "A null flavour cannot accompany a value"
                        )
                    return {**self._base(node), **element_metadata}
            if empty_leaf(node, value, path):
                if element_metadata:
                    raise SimplifiedFormatError(
                        path, "Element metadata requires a value or null flavour"
                    )
                if node.minimum > 0:
                    raise SimplifiedFormatError(
                        path,
                        "Required template value is empty",
                        "OPENEHR_TEMPLATE_VALIDATION_FAILED",
                    )
                return None
            leaf = decode_leaf(node, value, path)
            return (
                {**self._base(node), "value": leaf, **element_metadata}
                if node.rm_type == "ELEMENT"
                else leaf
            )
        if _empty(value):
            return None
        if not isinstance(value, dict):
            raise SimplifiedFormatError(path, "Expected an object")
        if "|raw" in value:
            if set(value) != {"|raw"} or not isinstance(value["|raw"], dict):
                raise SimplifiedFormatError(
                    path, "|raw must be the sole property containing canonical JSON"
                )
            result = deepcopy(value["|raw"])
            expected = self._base(node)
            if node.rm_type == "EVENT" and result.get("_type") in {
                "POINT_EVENT",
                "INTERVAL_EVENT",
            }:
                expected["_type"] = result["_type"]
            if result.get("_type") != expected["_type"] or (
                node.node_id
                and result.get("archetype_node_id") != expected.get("archetype_node_id")
            ):
                raise SimplifiedFormatError(
                    path, "Raw canonical node does not match this OPT location"
                )
            self._check_canonical_shapes(node, result, path)
            return result
        used = set()
        result = self._decode_children(node, value, path, used)
        unknown = set(value) - used
        if unknown:
            key = sorted(unknown)[0]
            raise SimplifiedFormatError(
                path + "/" + key,
                "Unknown field for this template location",
                "OPENEHR_SIMPLIFIED_UNKNOWN_PATH",
            )
        # Containers populated only by form placeholders have no authored data.
        # Required occurrences still fail registered OPT validation afterwards.
        if (
            not result
            and node.rm_type in {"CLUSTER", "SECTION", "HISTORY"} | EVENTS | ENTRIES
        ):
            return None
        return {**self._base(node), **result}

    def _decode_children(self, node, value, path, used):
        result = {}
        for child in node.children:
            if child.alias is None:
                nested = self._decode_children(child, value, path, used)
                decoded = [{**self._base(child), **nested}] if nested else []
            else:
                name = child.alias
                # Better's existing form payloads also use the RM attribute
                # names without the optional-attribute underscore.
                plain = (
                    child.attribute
                    if node.rm_type == "EVENT_CONTEXT"
                    and child.attribute
                    in {"location", "end_time", "health_care_facility"}
                    else None
                )
                if plain and name != plain and plain in value:
                    if name in value:
                        raise SimplifiedFormatError(
                            path + "/" + plain,
                            "Attribute is supplied using both aliases",
                        )
                    name = plain
                indexed = [
                    (k, re.fullmatch(re.escape(name) + r":(\d+)", k)) for k in value
                ]
                indexed = [(k, int(m[1])) for k, m in indexed if m]
                if name in value and indexed:
                    raise SimplifiedFormatError(
                        path + "/" + name,
                        "Attribute is supplied using both array and indexed forms",
                    )
                if indexed:
                    positions = [i for _, i in indexed]
                    if max(positions) > MAX_INDEX or len(set(positions)) != len(
                        positions
                    ):
                        raise SimplifiedFormatError(
                            path + "/" + name, "Invalid or duplicate instance index"
                        )
                    entries = [None] * (max(positions) + 1)
                    for key, position in indexed:
                        item = value[key]
                        if isinstance(item, list):
                            if len(item) != 1:
                                raise SimplifiedFormatError(
                                    path + "/" + key,
                                    "Indexed field must contain one occurrence",
                                )
                            item = item[0]
                        entries[position] = item
                        used.add(key)
                else:
                    if name not in value:
                        continue
                    used.add(name)
                    entries = value[name]
                    if not isinstance(entries, list):
                        entries = [entries]
                if child.maximum is not None and len(entries) > child.maximum:
                    raise SimplifiedFormatError(
                        path + "/" + name,
                        f"At most {child.maximum} occurrence(s) permitted",
                    )
                decoded = []
                for index, item in enumerate(entries):
                    obj = self._decode_node(child, item, f"{path}/{name}:{index}")
                    if obj is not None:
                        decoded.append(obj)
            if not decoded:
                continue
            if child.multiple:
                result.setdefault(child.attribute, []).extend(decoded)
            elif len(decoded) != 1 or child.attribute in result:
                raise SimplifiedFormatError(
                    path, "Conflicting values for a single RM attribute"
                )
            else:
                result[child.attribute] = decoded[0]
        if node.rm_type == "EVENT" and any(
            key in result for key in ("width", "math_function", "sample_count")
        ):
            # EVENT is abstract. Authored interval metadata selects its concrete
            # subtype; merely exposing optional wire fields does not.
            result["_type"] = "INTERVAL_EVENT"
        # Event.data is mandatory in the RM even when every optional form value
        # is empty. Keep a supplied event/time and the OPT's actual data node;
        # never invent an ELEMENT value or choose between polymorphic structures.
        if node.rm_type in EVENTS and result and "data" not in result:
            containers = [
                child
                for child in node.children
                if child.attribute == "data"
                and child.alias is None
                and child.maximum != 0
                and child.rm_type in {"ITEM_TREE", "ITEM_LIST", "ITEM_TABLE"}
            ]
            if len(containers) == 1:
                result["data"] = self._base(containers[0])
        return result

    def _base(self, node):
        rm = node.rm_type
        if rm == "EVENT":
            rm = (
                "INTERVAL_EVENT"
                if any(
                    c.attribute == "width" and not c.synthetic and c.maximum != 0
                    for c in node.children
                )
                else "POINT_EVENT"
            )
        result = {"_type": rm}
        if node.rm_type in LOCATABLE:
            result["name"] = locatable_name(node)
            if node.node_id or node.archetype_id:
                result["archetype_node_id"] = node.archetype_id or node.node_id
        if node.archetype_id:
            result["archetype_details"] = {
                "archetype_id": {"value": node.archetype_id},
                "rm_version": self.template.rm_version,
            }
        if rm == "COMPOSITION":
            result.setdefault("archetype_details", {})["template_id"] = {
                "value": self.template.template_id
            }
        return result

    def _defaults(self, result, ctx, default_time):
        from .context import extended_context, terminology_default

        context_keys, defaults = extended_context(ctx)
        allowed = {
            "language",
            "territory",
            "composer",
            "composer_name",
            "composer_id",
            "composer_self",
            "id_namespace",
            "id_scheme",
            "time",
            "end_time",
            "history_origin",
            "action_time",
            "location",
            "setting",
            "instruction_narrative",
            "activity_timing",
            "health_care_facility|name",
            "health_care_facility|id",
        }
        for key in (
            "language",
            "territory",
            "id_namespace",
            "id_scheme",
            "location",
            "instruction_narrative",
            "activity_timing",
        ):
            if key in ctx and (not isinstance(ctx[key], str) or not ctx[key]):
                raise SimplifiedFormatError("ctx/" + key, "Expected a nonempty string")
        if "composer_self" in ctx and not isinstance(ctx["composer_self"], bool):
            raise SimplifiedFormatError("ctx/composer_self", "Expected a boolean")
        participation = {}
        for key, value in ctx.items():
            m = re.fullmatch(r"participation_(name|function|mode|id)(?::(\d+))?", key)
            if m:
                index = int(m.group(2) or 0)
                if index > MAX_INDEX:
                    raise SimplifiedFormatError("ctx/" + key, "Index exceeds limit")
                participation.setdefault(index, {})["|" + m.group(1)] = value
            elif key not in allowed and key not in context_keys:
                raise SimplifiedFormatError("ctx/" + key, "Unsupported context field")
        for index, identifiers in defaults["identifiers"].items():
            participation.setdefault(index, {})["_identifier"] = identifiers

        def leaf(rm, value, attr=""):
            return decode_leaf(
                Node(rm, attr, attr, synthetic=True), value, "ctx/" + attr
            )

        timestamp = (
            ctx.get("time")
            or result.get("context", {}).get("start_time", {}).get("value")
            or default_time
            or datetime.now(timezone.utc).isoformat()
        )
        timestamp = leaf("DV_DATE_TIME", timestamp, "time")
        if "language" in ctx:
            result.setdefault("language", code_phrase(ctx["language"], "ISO_639-1"))
        if "territory" in ctx:
            result.setdefault("territory", code_phrase(ctx["territory"], "ISO_3166-1"))
        party = {}
        if "composer_name" in ctx:
            party["|name"] = ctx["composer_name"]
        if "composer_id" in ctx:
            party["|id"] = ctx["composer_id"]
        if ctx.get("composer_self") is True:
            party["|self"] = True
        if "composer" in ctx:
            if party:
                raise SimplifiedFormatError(
                    "ctx/composer", "Composer defaults are supplied in two forms"
                )
            party = (
                ctx["composer"]
                if isinstance(ctx["composer"], dict)
                else {"|name": ctx["composer"]}
            )

        def with_ids(p):
            p = dict(p)
            if "|id" in p:
                if "id_namespace" in ctx:
                    p["|id_namespace"] = ctx["id_namespace"]
                if "id_scheme" in ctx:
                    p["|id_scheme"] = ctx["id_scheme"]
            return p

        if party:
            result.setdefault(
                "composer", leaf("PARTY_PROXY", with_ids(party), "composer")
            )
        for required in ("language", "territory", "composer"):
            if required not in result:
                raise SimplifiedFormatError(
                    "ctx/" + required,
                    f"{required} is required, explicitly or through context",
                )
        category = next(
            (c for c in self.template.root.children if c.attribute == "category"), None
        )
        codes = (
            code_constraints(category.values[0])[0]
            if category and category.values
            else []
        )
        code = codes[0] if len(codes) == 1 else "433"
        result.setdefault("category", coded(code, OPENEHR_TERMS.get(code, code)))
        parts = [
            leaf("PARTICIPATION", with_ids(p), "participation")
            for _, p in sorted(participation.items())
        ]
        if (
            result["category"]["defining_code"]["code_string"] == "433"
            or "context" in result
        ):
            context = result.setdefault("context", {"_type": "EVENT_CONTEXT"})
            context.setdefault("start_time", deepcopy(timestamp))
            setting = terminology_default(
                "setting", ctx.get("setting", "238"), "ctx/setting"
            )
            context.setdefault("setting", setting)
            if parts:
                context.setdefault("participations", deepcopy(parts))
            if "location" in ctx:
                context.setdefault("location", ctx["location"])
            if "end_time" in ctx:
                context.setdefault(
                    "end_time", leaf("DV_DATE_TIME", ctx["end_time"], "end_time")
                )
            facility = {
                "|" + k.split("|", 1)[1]: v
                for k, v in ctx.items()
                if k.startswith("health_care_facility|")
            }
            if facility:
                context.setdefault(
                    "health_care_facility",
                    leaf(
                        "PARTY_IDENTIFIED", with_ids(facility), "health_care_facility"
                    ),
                )

        from kehrnel.engine.domains.openehr.event_offsets import (
            minimum_offset,
            add_offset,
        )
        from .template import NS

        event_defaults = {}

        def collect(node, value):
            if not isinstance(value, dict):
                return
            if node.rm_type in EVENTS:
                try:
                    minimum = minimum_offset(node, NS)
                except ValueError as exc:
                    raise SimplifiedFormatError(
                        node.node_id, str(exc), "OPENEHR_TEMPLATE_VALIDATION_FAILED"
                    ) from exc
                if minimum:
                    event_defaults.setdefault(id(value), set()).add(minimum)
            for child in node.children:
                items = value.get(child.attribute)
                if items is None:
                    continue
                items = items if isinstance(items, list) else [items]
                peers = [
                    c
                    for c in node.children
                    if c.attribute == child.attribute
                    and (c.archetype_id or c.node_id)
                    == (child.archetype_id or child.node_id)
                ]
                for item in items:
                    if child.rm_type in LOCATABLE and child.node_id:
                        if not isinstance(item, dict) or item.get(
                            "archetype_node_id"
                        ) != (child.archetype_id or child.node_id):
                            continue
                        if (
                            len(peers) > 1
                            and item.get("name", {}).get("value") != child.name
                        ):
                            continue
                    collect(child, item)

        collect(self.template.root, result)

        def visit(obj, history_time=None):
            if isinstance(obj, list):
                for x in obj:
                    visit(x, history_time)
            elif isinstance(obj, dict):
                rm = obj.get("_type")
                if rm == "HISTORY":
                    times = [
                        e.get("time", {}).get("value")
                        for e in obj.get("events", [])
                        if e.get("time", {}).get("value")
                    ]
                    default = (
                        ctx.get("history_origin")
                        or ctx.get("time")
                        or (
                            min(
                                times,
                                key=lambda t: (
                                    isoparse(t).replace(tzinfo=timezone.utc)
                                    if isoparse(t).tzinfo is None
                                    else isoparse(t)
                                ),
                            )
                            if times
                            else timestamp["value"]
                        )
                    )
                    obj.setdefault(
                        "origin", leaf("DV_DATE_TIME", default, "history_origin")
                    )
                    history_time = obj["origin"]
                if rm in ENTRIES:
                    for key in ("workflow_id", "provider"):
                        if key in defaults:
                            obj.setdefault(key, deepcopy(defaults[key]))
                    obj.setdefault("language", deepcopy(result["language"]))
                    obj.setdefault(
                        "encoding", code_phrase("UTF-8", "IANA_character-sets")
                    )
                    obj.setdefault("subject", {"_type": "PARTY_SELF"})
                    if parts:
                        obj.setdefault("other_participations", deepcopy(parts))
                if rm in LOCATABLE and "links" in defaults:
                    obj.setdefault("links", deepcopy(defaults["links"]))
                if rm == "ACTION" and "current_state" in defaults:
                    obj.setdefault(
                        "ism_transition", {"_type": "ISM_TRANSITION"}
                    ).setdefault("current_state", deepcopy(defaults["current_state"]))
                if rm in {"POINT_EVENT", "INTERVAL_EVENT", "ACTION"}:
                    value = (
                        leaf("DV_DATE_TIME", ctx["action_time"], "action_time")
                        if rm == "ACTION" and "action_time" in ctx
                        else history_time
                        if history_time is not None and rm in EVENTS
                        else timestamp
                    )
                    if "time" not in obj and rm in EVENTS:
                        minima = event_defaults.get(id(obj), set())
                        if len(minima) > 1:
                            raise SimplifiedFormatError(
                                "time",
                                "Ambiguous event offset; supply an explicit time",
                            )
                        if minima:
                            try:
                                value = dv(
                                    "DV_DATE_TIME",
                                    add_offset(value["value"], next(iter(minima))),
                                )
                            except (ValueError, OverflowError) as exc:
                                raise SimplifiedFormatError(
                                    "time",
                                    "Cannot derive event time from the declared offset",
                                ) from exc
                    obj.setdefault("time", deepcopy(value))
                if rm == "INSTRUCTION" and "instruction_narrative" in ctx:
                    obj.setdefault(
                        "narrative", dv("DV_TEXT", ctx["instruction_narrative"])
                    )
                if rm == "ACTIVITY":
                    obj.setdefault("action_archetype_id", "/.*/")
                    if "activity_timing" in ctx:
                        obj.setdefault(
                            "timing",
                            {
                                "_type": "DV_PARSABLE",
                                "value": ctx["activity_timing"],
                                "formalism": "timing",
                            },
                        )
                for value in list(obj.values()):
                    visit(value, history_time)

        visit(result)

    def _check_canonical_shapes(self, node, value, path):
        """Check raw subtrees with the same datatype rules as simplified leaves."""
        from kehrnel.engine.domains.openehr.templates.validator import _RM_ISA

        if node.leaf:
            leaf = (
                value.get("value")
                if node.rm_type == "ELEMENT" and isinstance(value, dict)
                else value
            )
            if leaf is None and isinstance(value, dict) and "null_flavour" in value:
                return
            if isinstance(leaf, dict):
                try:
                    decode_leaf(node, {"|raw": leaf}, path)
                except (AttributeError, TypeError, KeyError) as exc:
                    raise SimplifiedFormatError(
                        path, "Malformed canonical datatype"
                    ) from exc
            elif node.rm_type not in {"STRING", "BOOLEAN", "INTEGER", "REAL"}:
                raise SimplifiedFormatError(
                    path, "Expected a canonical datatype object"
                )
            return
        expected_type = node.rm_type.split("<", 1)[0]
        allowed_types = _RM_ISA.get(expected_type, {expected_type})
        actual_type = (
            value.get("_type", expected_type) if isinstance(value, dict) else None
        )
        if not isinstance(actual_type, str) or actual_type not in allowed_types:
            raise SimplifiedFormatError(
                path, "Canonical node type does not match the OPT"
            )
        for child in node.children:
            if child.attribute not in value:
                continue
            raw = value[child.attribute]
            if child.multiple:
                if not isinstance(raw, list):
                    raise SimplifiedFormatError(
                        path + "/" + child.attribute, "Expected an array"
                    )
                entries = raw
            else:
                if isinstance(raw, list):
                    raise SimplifiedFormatError(
                        path + "/" + child.attribute, "Expected a single value"
                    )
                entries = [raw]
            peers = [
                c
                for c in node.children
                if c.attribute == child.attribute
                and (c.archetype_id or c.node_id)
                == (child.archetype_id or child.node_id)
            ]
            for index, entry in enumerate(entries):
                if (
                    child.rm_type in LOCATABLE
                    and child.node_id
                    and isinstance(entry, dict)
                ):
                    if entry.get("archetype_node_id") != (
                        child.archetype_id or child.node_id
                    ):
                        continue
                    if (
                        len(peers) > 1
                        and entry.get("name", {}).get("value") != child.name
                    ):
                        continue
                self._check_canonical_shapes(
                    child, entry, f"{path}/{child.attribute}:{index}"
                )

    def _check_composition_identity(self, canonical):
        if not isinstance(canonical, dict) or canonical.get("_type") != "COMPOSITION":
            raise SimplifiedFormatError("/", "Expected a canonical COMPOSITION")
        details = canonical.get("archetype_details")
        template_id = details.get("template_id") if isinstance(details, dict) else None
        if (
            not isinstance(template_id, dict)
            or template_id.get("value") != self.template.template_id
        ):
            raise SimplifiedFormatError(
                "/archetype_details/template_id",
                "Canonical composition belongs to another template",
            )

    def validate(self, canonical):
        self._check_composition_identity(canonical)
        from kehrnel.engine.domains.openehr.templates.parser import TemplateParser
        from kehrnel.engine.domains.openehr.templates.validator import kehrnelValidator

        self._check_canonical_shapes(self.template.root, canonical, "/")
        from kehrnel.engine.domains.openehr.rm_contract import invariant_issues

        issue = next(invariant_issues(canonical), None)
        if issue:
            raise SimplifiedFormatError(
                issue["path"], issue["message"], "OPENEHR_RM_VALIDATION_FAILED"
            )
        parser = TemplateParser.__new__(TemplateParser)
        parser.opt_path = None
        parser.tree = ET.ElementTree(ET.fromstring(self.template.xml))
        issues = kehrnelValidator(parser).validate(canonical)
        errors = [
            i
            for i in issues
            if str(getattr(i.severity, "value", i.severity)).lower() == "error"
        ]
        if errors:
            issue = errors[0]
            raise SimplifiedFormatError(
                issue.path, issue.message, "OPENEHR_TEMPLATE_VALIDATION_FAILED"
            )

    def encode(self, canonical, *, format="STRUCTURED", metadata=None, validate=True):
        """Serialize a composition without changing its stored clinical values.

        Direct conversion and write-response preflight validate by default.
        Retrieval may set validate=False: reading an existing version must not
        retroactively enforce current RM/OPT admission rules. Resource limits,
        template identity/provenance and lossless mapping checks still apply.
        """
        _check_size(canonical)
        self._check_composition_identity(canonical)
        if (
            metadata
            and metadata.get("template_source_digest")
            and metadata["template_source_digest"] != self.template.source_digest
        ):
            raise SimplifiedFormatError(
                "/source_metadata/template_source_digest",
                "OPT differs from the one used to normalize this version",
            )
        if validate:
            self.validate(canonical)
        result = {
            self.template.root.alias: self._encode_node(
                self.template.root, canonical, self.template.root.alias
            )
        }
        if metadata and metadata.get("context"):
            result["ctx"] = deepcopy(metadata["context"])
        if format.upper() == "FLAT":
            result = structured_to_flat(result, self.template)
            # Vendor context remains an opaque context value, not clinical paths.
            if metadata and metadata.get("context"):
                result = {k: v for k, v in result.items() if not k.startswith("ctx/")}
                result.update(
                    {"ctx/" + k: deepcopy(v) for k, v in metadata["context"].items()}
                )
            return result
        if format.upper() != "STRUCTURED":
            raise SimplifiedFormatError("/", "Unsupported composition format")
        return result

    def _encode_node(self, node, value, path):
        if node.leaf:
            if node.rm_type == "ELEMENT":
                from .structures import ELEMENT_METADATA, encode_element_metadata

                known_meta = {item[0] for item in ELEMENT_METADATA.values()}
                if set(value) - {
                    "_type",
                    "name",
                    "archetype_node_id",
                    "value",
                } - known_meta or value.get("name") != locatable_name(node):
                    raise SimplifiedFormatError(
                        path,
                        "ELEMENT metadata requires canonical representation",
                        "OPENEHR_SIMPLIFIED_UNSUPPORTED",
                    )
                output = (
                    encode_leaf(node, value["value"], path) if "value" in value else {}
                )
                extra = encode_element_metadata(value, path)
                if extra:
                    output = output if isinstance(output, dict) else {"": output}
                    output.update(extra)
                return output
            return encode_leaf(node, value, path)
        output = {}
        known = set(self._base(node))
        covered = {}
        for child in node.children:
            values = value.get(child.attribute)
            if values is None:
                continue
            items = values if isinstance(values, list) else [values]
            matching = []
            peers = [
                c
                for c in node.children
                if c.attribute == child.attribute
                and (c.archetype_id or c.node_id)
                == (child.archetype_id or child.node_id)
            ]
            for index, item in enumerate(items):
                if child.rm_type in LOCATABLE and child.node_id:
                    if not isinstance(item, dict) or item.get("archetype_node_id") != (
                        child.archetype_id or child.node_id
                    ):
                        continue
                    if (
                        len(peers) > 1
                        and item.get("name", {}).get("value") != child.name
                    ):
                        continue
                matching.append((index, item))
            if not matching:
                continue
            known.add(child.attribute)
            covered.setdefault(child.attribute, set()).update(i for i, _ in matching)
            encoded = [
                self._encode_node(
                    child, item, path + "/" + (child.alias or child.attribute)
                )
                for _, item in matching
            ]
            if child.alias is None:
                if len(encoded) != 1 or "|raw" in encoded[0]:
                    return {"|raw": deepcopy(value)}
                if set(output) & set(encoded[0]):
                    raise SimplifiedFormatError(path, "Template aliases are ambiguous")
                output.update(encoded[0])
            else:
                output[child.alias] = (
                    encoded[0] if child.alias.startswith("|") else encoded
                )
        if set(value) - known:
            return {"|raw": deepcopy(value)}
        for attr, indices in covered.items():
            if isinstance(value[attr], list) and len(indices) != len(value[attr]):
                return {"|raw": deepcopy(value)}
        base = self._base(node)
        if node.rm_type == "EVENT":
            encoded_type = base["_type"]
            if any(
                child.attribute in {"width", "math_function", "sample_count"}
                and child.alias in output
                for child in node.children
            ):
                encoded_type = "INTERVAL_EVENT"
            # A stored legacy event can disagree with its interval metadata.
            # Preserve it as raw JSON rather than silently changing its subtype.
            if value.get("_type") != encoded_type:
                return {"|raw": deepcopy(value)}
            base["_type"] = encoded_type
        if any(value.get(k) != v for k, v in base.items()):
            return {"|raw": deepcopy(value)}
        return output
