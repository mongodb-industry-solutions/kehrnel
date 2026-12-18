"""Adapt release-neutral enricher output to the active FHIR schema.

Enrichers are written against the R5 datatype model. FHIR R4 has no
``CodeableReference`` datatype and differs in several cardinalities, so values
such as ``{"concept": {...}}`` must be unwrapped to the CodeableConcept /
Reference that R4 expects. Without this pass the conformance guard removes the
value, silently dropping data (sometimes required data) from R4 resources.
"""

from __future__ import annotations

from typing import Any

from .parser import FieldDef
from .registry import SchemaRegistry

_CODEABLE_REFERENCE_KEYS = frozenset({"concept", "reference", "id", "extension"})

# R5 code values whose R4 equivalent differs. Applied only when the generated
# value is outside the active schema's enum (e.g. Encounter.status
# ``completed`` -> ``finished``); status elements are 1..1 in FHIR even though
# the HL7 JSON schema cannot express that, so dropping them is not acceptable.
_R4_CODE_EQUIVALENTS: dict[str, tuple[str, ...]] = {
    "completed": ("finished", "final"),
    "discharged": ("finished",),
    "on-hold": ("onleave", "suspended"),
    "discontinued": ("cancelled", "stopped"),
    "not-done": ("rejected", "cancelled"),
    "registered": ("preliminary",),
    "partial": ("preliminary",),
    "corrected": ("amended",),
    "appended": ("amended",),
    "cancelled": ("entered-in-error",),
    "deprecated": ("entered-in-error",),
    "unknown": ("preliminary", "inactive"),
}


def _is_codeable_reference(value: Any) -> bool:
    return (
        isinstance(value, dict)
        and bool(value)
        and set(value) <= _CODEABLE_REFERENCE_KEYS
        and ("concept" in value or isinstance(value.get("reference"), dict))
    )


def _unwrap(value: dict[str, Any], target: str | None) -> Any:
    if target == "CodeableConcept":
        return value.get("concept")
    if target == "Reference" and isinstance(value.get("reference"), dict):
        return value["reference"]
    return value


def _coerce_coding(item: Any, target: str | None) -> Any:
    if not isinstance(item, dict):
        return item
    if target == "Coding" and isinstance(item.get("coding"), list):
        return item["coding"][0] if item["coding"] else None
    if target == "CodeableConcept" and "code" in item and "coding" not in item:
        return {"coding": [item]}
    return item


def _coerce_enum(value: Any, enum: list[str] | None, required: bool) -> Any:
    if not enum or not isinstance(value, str) or value in enum:
        return value
    for candidate in _R4_CODE_EQUIVALENTS.get(value, ()):
        if candidate in enum:
            return candidate
    return enum[0] if required else value


def _choice_target(
    fields: dict[str, FieldDef], key: str, value: Any
) -> tuple[str, Any] | None:
    """Map an R5 CodeableReference element onto an R4 ``[x]`` choice element."""
    sample = value[0] if isinstance(value, list) and value else value
    if not _is_codeable_reference(sample):
        return None
    for suffix, arm in (("CodeableConcept", "concept"), ("Reference", "reference")):
        name = f"{key}{suffix}"
        if name in fields and sample.get(arm):
            return name, sample[arm]
    return None


class ReleaseAdapter:
    def __init__(self, registry: SchemaRegistry) -> None:
        self._registry = registry
        self._definitions = registry.parser()._defs or {}
        self.enabled = "CodeableReference" not in self._definitions

    def adapt(self, resource: dict[str, Any]) -> dict[str, Any]:
        if self.enabled and resource.get("resourceType") in self._definitions:
            self._walk(resource, str(resource["resourceType"]))
        return resource

    def _walk(self, node: dict[str, Any], def_name: str) -> None:
        try:
            fields = self._registry.definition(def_name).fields
        except KeyError:
            return
        for key in list(node):
            if key.startswith("_") or key == "resourceType":
                continue
            field = fields.get(key)
            if field is None:
                mapped = _choice_target(fields, key, node[key])
                if mapped is not None:
                    node.pop(key)
                    node[mapped[0]] = mapped[1]
                continue
            if field.is_primitive or field.ref in (None, "code"):
                prop = (self._definitions.get(def_name) or {}).get("properties", {})
                node[key] = _coerce_enum(
                    node[key], (prop.get(key) or {}).get("enum"), key == "status"
                )
                continue
            converted = self._convert(node[key], field)
            if converted is None:
                node.pop(key)
            else:
                node[key] = converted

    def _convert(self, value: Any, field: FieldDef) -> Any:
        items = value if isinstance(value, list) else [value]
        out = []
        for item in items:
            if _is_codeable_reference(item):
                item = _unwrap(item, field.ref)
            item = _coerce_coding(item, field.ref)
            if isinstance(item, dict) and field.ref and "_" in field.ref:
                self._walk(item, field.ref)
            if item is not None:
                out.append(item)
        if not out:
            return None
        if field.is_array:
            return out
        return out[0]


def adapt_to_release(
    resource: dict[str, Any], registry: SchemaRegistry
) -> dict[str, Any]:
    return ReleaseAdapter(registry).adapt(resource)
