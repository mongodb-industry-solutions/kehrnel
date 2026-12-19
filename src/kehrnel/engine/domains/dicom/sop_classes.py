"""Storage SOP Class UIDs (PS3.4 Annex B) grouped into imaging families.

Applicability of a data element is decided by SOP Class, not by the Modality
label alone: an SR, segmentation or presentation state can carry any modality.
"""
from __future__ import annotations

STORAGE_CLASS_ROOT = "1.2.840.10008.5.1.4.1.1."

# Suffix after STORAGE_CLASS_ROOT → family.
CLASS_FAMILIES = {
    "2": "CT", "2.1": "CT",
    "4": "MR", "4.1": "MR", "4.4": "MR",
    "128": "PT", "130": "PT",
    "1.2": "MG", "1.2.1": "MG", "13.1.3": "MG",
    "6.1": "US", "3.1": "US", "6.2": "US",
    "77.1.6": "SM",
    "66.4": "SEG", "66.7": "SEG",
    "91.1": "ANN",
    "481.2": "RTDOSE", "481.3": "RTSTRUCT", "481.5": "RTPLAN",
    "20": "NM",
    "67": "RWV",
    "30": "PARAMETRIC",
    "66.1": "REG",
    "1.1": "DX", "1.1.1": "DX",
    "1": "CR",
    "12.1": "XA",
    "7": "SC", "7.1": "SC", "7.2": "SC", "7.3": "SC", "7.4": "SC",
}
# Prefixes (after the root) that cover a whole group of classes.
PREFIX_FAMILIES = {"88.": "SR", "11.": "PR"}

IMAGE_FAMILIES = frozenset(
    {"CT", "MR", "PT", "MG", "US", "SM", "NM", "DX", "CR", "SC", "XA", "PARAMETRIC", "RTDOSE", "SEG"}
)


def family(sop_class_uid: str) -> str:
    """Imaging family for a Storage SOP Class UID, or ``OTHER``."""
    suffix = (sop_class_uid or "").removeprefix(STORAGE_CLASS_ROOT)
    for prefix, name in PREFIX_FAMILIES.items():
        if suffix.startswith(prefix):
            return name
    return CLASS_FAMILIES.get(suffix, "OTHER")


def applies(applies_to: list[str], family_name: str) -> bool:
    """Whether a data element declared for ``applies_to`` applies to a family.

    ``ALL`` matches every class; ``IMAGE`` matches the image families.
    """
    return (
        "ALL" in applies_to
        or family_name in applies_to
        or ("IMAGE" in applies_to and family_name in IMAGE_FAMILIES)
    )
