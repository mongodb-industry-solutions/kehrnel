"""dicom.tiered_store's selection of DICOM data elements for study summaries.

The registry the metadata runtime consumes is the domain element definitions
merged with this strategy's selection (category, default, limits, policy).
"""
from __future__ import annotations

import json
from functools import lru_cache
from pathlib import Path

from kehrnel.engine.domains.dicom import data_elements

PATH = Path(__file__).with_name("metadata_profile.json")
FIELD_ORDER = ("key", "keyword", "tag", "vr", "type", "category", "appliesTo", "context", "default", "name", "unit", "reason")


@lru_cache(maxsize=1)
def _profile() -> dict:
    return json.loads(PATH.read_text(encoding="utf-8"))


def registry() -> dict:
    """Merged registry: one entry per selected field, standard facts plus selection."""
    profile, elements = _profile(), data_elements.catalog()
    known = {element["key"]: element for element in elements["elements"]}
    fields = []
    for selection in profile["fields"]:
        merged = {**known[selection["key"]], **selection}
        fields.append({key: merged[key] for key in FIELD_ORDER if key in merged})
    return {
        "version": profile["version"],
        "dictionary": elements["dictionary"],
        "fields": fields,
        "unresolvedKeywords": elements["unresolvedKeywords"],
        "semanticExtractors": profile["semanticExtractors"],
        "limits": profile["limits"],
        "policy": profile["policy"],
    }
