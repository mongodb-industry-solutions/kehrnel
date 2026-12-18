"""Enrichers for resource types that exist only in FHIR R4.

``DeviceUseStatement``, ``DocumentManifest``, ``Media`` and ``RequestGroup`` were
removed or renamed in R5 (DeviceUsage, List/DocumentReference, DocumentReference,
RequestOrchestration). They are MQL-shipped for R4 only, so without an enricher the
schema engine fills their required ``code`` elements with random tokens.
"""

from __future__ import annotations

import random
from typing import Any

from ...codes import concept_from_section
from ...resolvers.reference import ReferenceStore
from ..special_types import SpecialTypeGenerator


def _subject(r: dict[str, Any], store: ReferenceStore, rng: random.Random) -> None:
    if store.has("Patient"):
        r["subject"] = store.get_reference("Patient", rng)


def enrich_DeviceUseStatement(
    r: dict[str, Any],
    t: SpecialTypeGenerator,
    store: ReferenceStore,
    rng: random.Random,
) -> dict[str, Any]:
    r["status"] = rng.choice(["active", "completed", "intended", "stopped", "on-hold"])
    _subject(r, store, rng)
    if store.has("Device"):
        r["device"] = store.get_reference("Device", rng)
    r["recordedOn"] = t.p.gen_dateTime(min_year=2023, max_year=2024)
    for key in list(r):
        if key.startswith("timing"):
            r.pop(key, None)
    r["timingDateTime"] = t.p.gen_dateTime(min_year=2022, max_year=2024)
    return r


def enrich_DocumentManifest(
    r: dict[str, Any],
    t: SpecialTypeGenerator,
    store: ReferenceStore,
    rng: random.Random,
) -> dict[str, Any]:
    r["status"] = rng.choice(["current", "superseded"])
    r["type"] = concept_from_section("loinc_composition_types", rng, t)
    _subject(r, store, rng)
    r["created"] = t.p.gen_dateTime(min_year=2023, max_year=2024)
    if store.has("Practitioner"):
        r["author"] = [store.get_reference("Practitioner", rng)]
    if store.has("DocumentReference"):
        r["content"] = [store.get_reference("DocumentReference", rng)]
    r["description"] = "Clinical document set"
    return r


def enrich_Media(
    r: dict[str, Any],
    t: SpecialTypeGenerator,
    store: ReferenceStore,
    rng: random.Random,
) -> dict[str, Any]:
    r["status"] = rng.choice(["completed", "in-progress", "preparation"])
    r["type"] = t.gen_CodeableConcept(
        system="http://terminology.hl7.org/CodeSystem/media-type",
        code="image",
        display="Image",
    )
    _subject(r, store, rng)
    if store.has("Encounter"):
        r["encounter"] = store.get_reference("Encounter", rng)
    if store.has("Practitioner"):
        r["operator"] = store.get_reference("Practitioner", rng)
    for key in list(r):
        if key.startswith("created"):
            r.pop(key, None)
    r["createdDateTime"] = t.p.gen_dateTime(min_year=2023, max_year=2024)
    r["content"] = t.gen_Attachment(content_type="image/jpeg")
    return r


def enrich_RequestGroup(
    r: dict[str, Any],
    t: SpecialTypeGenerator,
    store: ReferenceStore,
    rng: random.Random,
) -> dict[str, Any]:
    r["status"] = rng.choice(["draft", "active", "completed", "on-hold"])
    r["intent"] = rng.choice(["proposal", "plan", "order"])
    r["priority"] = rng.choice(["routine", "urgent"])
    _subject(r, store, rng)
    if store.has("Encounter"):
        r["encounter"] = store.get_reference("Encounter", rng)
    if store.has("Practitioner"):
        r["author"] = store.get_reference("Practitioner", rng)
    r["authoredOn"] = t.p.gen_dateTime(min_year=2023, max_year=2024)
    r["code"] = concept_from_section("snomed_procedures", rng, t)
    return r


ENRICHERS: dict[str, Any] = {
    "DeviceUseStatement": enrich_DeviceUseStatement,
    "DocumentManifest": enrich_DocumentManifest,
    "Media": enrich_Media,
    "RequestGroup": enrich_RequestGroup,
}
