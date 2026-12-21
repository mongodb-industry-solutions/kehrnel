"""DICOM data element definitions used by Kehrnel (storage-independent)."""
from __future__ import annotations

import copy
import json
from functools import lru_cache
from pathlib import Path

PATH = Path(__file__).with_name("data_elements.json")


@lru_cache(maxsize=1)
def _load() -> dict:
    return json.loads(PATH.read_text(encoding="utf-8"))


def catalog() -> dict:
    """Version, dictionary source and every element definition."""
    return copy.deepcopy(_load())


def by_key() -> dict[str, dict]:
    return {element["key"]: copy.deepcopy(element) for element in _load()["elements"]}
