"""Context defaults from Simplified Formats section 6, parsed without side effects."""

import re

from .errors import SimplifiedFormatError
from .expanded_values import nested
from .terminology import OPENEHR_GROUPS


def terminology_default(group, value, path):
    from .datatypes import coded

    code = str(value)
    terms = OPENEHR_GROUPS[group]
    if code not in terms:
        found = [c for c, label in terms.items() if label == value]
        if len(found) != 1:
            raise SimplifiedFormatError(path, "Unknown openEHR terminology value")
        code = found[0]
    return coded(code, terms[code])


def extended_context(ctx):
    accepted = set()
    result = {}
    workflow = {}
    provider = {}
    links = {}
    identifiers = {}
    compact = {}
    for key, value in ctx.items():
        if key.startswith("work_flow_id|"):
            attr = key.split("|", 1)[1]
            if attr not in {"id", "id_scheme", "scheme", "namespace", "type"}:
                continue
            workflow["|" + attr] = value
            accepted.add(key)
        elif key in {"provider_name", "provider_id"}:
            provider["|" + key.removeprefix("provider_")] = value
            accepted.add(key)
        elif key == "action_ism_transition_current_state":
            result["current_state"] = terminology_default(
                "instruction states", value, "ctx/" + key
            )
            accepted.add(key)
        else:
            link = re.fullmatch(r"link(?::(\d+))?\|(type|meaning|target)", key)
            ids = re.fullmatch(
                r"participation_identifiers(?::(\d+))?(?:\|(issuer|assigner|id|type):(\d+))?",
                key,
            )
            if link:
                index = int(link[1] or 0)
                if index > 10000:
                    raise SimplifiedFormatError("ctx/" + key, "Index exceeds limit")
                links.setdefault(index, {})["|" + link[2]] = value
                accepted.add(key)
            elif ids:
                person = int(ids[1] or 0)
                if person > 10000:
                    raise SimplifiedFormatError("ctx/" + key, "Index exceeds limit")
                accepted.add(key)
                if ids[2]:
                    index = int(ids[3])
                    if index > 10000:
                        raise SimplifiedFormatError("ctx/" + key, "Index exceeds limit")
                    identifiers.setdefault(person, {}).setdefault(index, {})[
                        "|" + ids[2]
                    ] = value
                else:
                    if not isinstance(value, str) or not value:
                        raise SimplifiedFormatError(
                            "ctx/" + key, "Expected compact identifier string"
                        )
                    entries = []
                    for entry in value.split(";"):
                        parts = entry.split("::")
                        if len(parts) != 4 or not parts[2]:
                            raise SimplifiedFormatError(
                                "ctx/" + key, "Expected issuer::assigner::id::type"
                            )
                        entries.append(
                            {
                                "|" + k: v
                                for k, v in zip(
                                    ("issuer", "assigner", "id", "type"), parts
                                )
                                if v
                            }
                        )
                    compact[person] = entries
    if set(compact) & set(identifiers):
        raise SimplifiedFormatError(
            "ctx/participation_identifiers", "Identifiers are supplied in both forms"
        )
    result["identifiers"] = {
        **compact,
        **{
            person: [entry for _, entry in sorted(items.items())]
            for person, items in identifiers.items()
        },
    }
    if workflow:
        if (
            "|scheme" not in workflow
            and "|id_scheme" not in workflow
            and "id_scheme" in ctx
        ):
            workflow["|id_scheme"] = ctx["id_scheme"]
        workflow.setdefault("|namespace", ctx.get("id_namespace", "local"))
        result["workflow_id"] = nested("OBJECT_REF", workflow, "ctx/work_flow_id")
    if provider:
        if "|id" in provider:
            for name in ("id_namespace", "id_scheme"):
                if name in ctx:
                    provider["|" + name] = ctx[name]
        result["provider"] = nested("PARTY_IDENTIFIED", provider, "ctx/provider")
    if links:
        result["links"] = [
            nested("LINK", value, "ctx/link:" + str(i))
            for i, value in sorted(links.items())
        ]
    return accepted, result


# Request-local defaults also apply inside explicit body references. ContextVar
# avoids mutable codec/template state when cached codecs serve concurrent calls.
from contextvars import ContextVar

reference_defaults = ContextVar("openehr_simplified_reference_defaults", default=None)


def reference_properties(properties, *, object_ref=False):
    values = dict(properties)
    defaults = reference_defaults.get() or {}
    if "id" in values:
        if "id_scheme" in defaults and "scheme" not in values:
            values.setdefault("id_scheme", defaults["id_scheme"])
        key = "namespace" if object_ref else "id_namespace"
        if "id_namespace" in defaults:
            values.setdefault(key, defaults["id_namespace"])
    return values
