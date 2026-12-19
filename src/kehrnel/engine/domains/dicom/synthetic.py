"""Synthetic DICOM JSON headers, per modality, following the main storage IODs.

Values are plausible, deterministic (derived from the UIDs) and clearly
synthetic: no pixels, SYNTHETIC patient and institution names. The goal is
realistic metadata shapes for ingestion, rules and DICOMweb tests: the right
SOP Class, the attributes each modality usually carries, multi-valued and
sequence attributes, and variation across series.
"""
from __future__ import annotations

import hashlib
from datetime import date

from .sop_classes import STORAGE_CLASS_ROOT

SOP_CLASSES = {
    "CT": STORAGE_CLASS_ROOT + "2",
    "MR": STORAGE_CLASS_ROOT + "4",
    "PT": STORAGE_CLASS_ROOT + "128",
    "MG": STORAGE_CLASS_ROOT + "1.2",
    "US": STORAGE_CLASS_ROOT + "6.1",
    "CR": STORAGE_CLASS_ROOT + "1",
    "DX": STORAGE_CLASS_ROOT + "1.1",
    "OT": STORAGE_CLASS_ROOT + "7",
    "SR": STORAGE_CLASS_ROOT + "88.22",
}
MODALITIES = tuple(SOP_CLASSES)
DCM = "DCM"


def _pick(seed: str, options):
    return options[int(hashlib.sha256(seed.encode()).hexdigest(), 16) % len(options)]


def _a(vr, *values):
    return {"vr": vr, "Value": list(values)}


def _code(value, meaning, scheme=DCM):
    return {"00080100": _a("SH", value), "00080102": _a("SH", scheme), "00080104": _a("LO", meaning)}


def _image(number: int, rows: int, columns: int, spacing: float, bits: int = 16) -> dict:
    return {
        "00280010": _a("US", rows), "00280011": _a("US", columns), "00280002": _a("US", 1),
        "00280004": _a("CS", "MONOCHROME2"), "00280100": _a("US", bits), "00280101": _a("US", 12 if bits == 16 else 8),
        "00280030": _a("DS", f"{spacing:g}", f"{spacing:g}"),
    }


def _ct(series_uid, number):
    kernel = _pick(series_uid + "k", ["STANDARD", "LUNG", "BONE", "SOFT"])
    thickness = _pick(series_uid + "t", [0.625, 1.25, 2.5, 5.0])
    body = _pick(series_uid + "b", ["CHEST", "ABDOMEN", "HEAD", "PELVIS"])
    header = {
        "00180015": _a("CS", body), "00180060": _a("DS", _pick(series_uid + "v", ["100", "120", "140"])),
        "00181210": _a("SH", kernel), "00181150": _a("IS", "500"), "00181151": _a("IS", "180"),
        "00189345": _a("FD", round(4.0 + (number % 7) * 0.35, 2)),  # CTDIvol
        "00200032": _a("DS", "-180", "-180", f"{-(number - 1) * thickness:g}"),
        "00200037": _a("DS", "1", "0", "0", "0", "1", "0"),
        "00201041": _a("DS", f"{-(number - 1) * thickness:g}"),
        "00281050": _a("DS", "40"), "00281051": _a("DS", "400"),
        **_image(number, 512, 512, 0.7),
    }
    if _pick(series_uid + "c", [True, False]):
        header["00180010"] = _a("LO", "SYNTHETIC IODINATED CONTRAST")
    return header


def _mr(series_uid, number):
    weighting = _pick(series_uid + "w", [("T1", "500", "15"), ("T2", "4000", "100"), ("FLAIR", "9000", "120")])
    return {
        "00180015": _a("CS", _pick(series_uid + "b", ["BRAIN", "KNEE", "SPINE", "PROSTATE"])),
        "00180087": _a("DS", _pick(series_uid + "f", ["1.5", "3"])),
        "00180080": _a("DS", weighting[1]), "00180081": _a("DS", weighting[2]),
        "00181314": _a("DS", _pick(series_uid + "a", ["15", "90", "150"])),
        "00180024": _a("SH", f"SYN_{weighting[0]}"), "00180020": _a("CS", _pick(series_uid + "s", ["SE", "GR", "IR"])),
        "00180023": _a("CS", "2D"), "00200032": _a("DS", "-120", "-120", f"{(number - 1) * 4:g}"),
        **_image(number, 256, 256, 0.9),
    }


def _pt(series_uid, number):
    return {
        "00540016": _a("SQ", {
            "00180031": _a("LO", "Fluorodeoxyglucose"),
            "00181074": _a("DS", "370000000"), "00181075": _a("DS", "6586.2"),
            "00540300": _a("SQ", _code("C-B1031", "Fluorodeoxyglucose F^18^", "SRT")),
        }),
        "00541001": _a("CS", "BQML"), "00541002": _a("CS", "EMISSION"), "00541102": _a("CS", "START"),
        "00180050": _a("DS", "3.27"), **_image(number, 192, 192, 4.0),
    }


def _mg(series_uid, number):
    view = _pick(series_uid + f"v{number}", ["CC", "MLO"])
    side = _pick(series_uid + f"l{number}", ["L", "R"])
    return {
        "00200062": _a("CS", side), "00185101": _a("CS", view), "00180015": _a("CS", "BREAST"),
        "001811A0": _a("DS", str(40 + number % 25)), "001811A2": _a("DS", str(80 + number % 60)),
        "00180060": _a("DS", "29"), "00187050": _a("CS", "RHODIUM"),
        "00540220": _a("SQ", _code("R-10242" if view == "CC" else "R-10226",
                                   "cranio-caudal" if view == "CC" else "medio-lateral oblique", "SRT")),
        **_image(number, 3328, 2560, 0.07),
    }


def _us(series_uid, number):
    return {
        "00180015": _a("CS", _pick(series_uid + "b", ["ABDOMEN", "THYROID", "HEART"])),
        "00186011": _a("SQ", {"00186012": _a("US", 1), "00186014": _a("US", 1), "00186024": _a("US", 3),
                              "0018602C": _a("FD", 0.02), "0018602E": _a("FD", 0.02)}),
        "00280002": _a("US", 3), "00280004": _a("CS", "RGB"),
        "00280010": _a("US", 600), "00280011": _a("US", 800), "00280100": _a("US", 8),
    }


def _projection(series_uid, number):
    return {
        "00180015": _a("CS", _pick(series_uid + "b", ["CHEST", "HAND", "KNEE"])),
        "00185101": _a("CS", _pick(series_uid + "v", ["PA", "AP", "LL"])),
        "00180060": _a("DS", "110"), "00181150": _a("IS", "20"),
        **_image(number, 2048, 2048, 0.15),
    }


def _sr(series_uid, number):
    measurement = round(8 + (number % 9) * 1.5, 1)
    return {
        "0040A040": _a("CS", "CONTAINER"),
        "0040A043": _a("SQ", _code("126000", "Imaging Measurement Report")),
        "0040A491": _a("CS", "COMPLETE"), "0040A493": _a("CS", "UNVERIFIED"),
        "0040A730": _a("SQ", {
            "0040A010": _a("CS", "CONTAINS"), "0040A040": _a("CS", "NUM"),
            "0040A043": _a("SQ", _code("410668003", "Length", "SCT")),
            "0040A300": _a("SQ", {"0040A30A": _a("DS", f"{measurement:g}"),
                                  "004008EA": _a("SQ", _code("mm", "millimeter", "UCUM"))}),
        }),
    }


BUILDERS = {"CT": _ct, "MR": _mr, "PT": _pt, "MG": _mg, "US": _us, "CR": _projection, "DX": _projection,
            "OT": lambda series_uid, number: _image(number, 512, 512, 1.0, 8), "SR": _sr}


def header(*, modality: str, study_uid: str, series_uid: str, sop_uid: str, number: int, series_number: int,
           patient_id: str, study_day: date, series_description: str, manufacturer: str = "SYNTHETIC_MANUFACTURER",
           slice_thickness: str | None = None) -> dict:
    """One synthetic instance header in DICOM JSON."""
    if modality not in SOP_CLASSES:
        raise ValueError(f"Unsupported synthetic modality {modality}.")
    da = study_day.strftime("%Y%m%d")
    result = {
        "00080016": _a("UI", SOP_CLASSES[modality]), "00080018": _a("UI", sop_uid),
        "00080020": _a("DA", da), "00080021": _a("DA", da), "00080030": _a("TM", "090000"),
        "00080060": _a("CS", modality), "00080070": _a("LO", manufacturer),
        "00081090": _a("LO", f"SYNTHETIC {modality} MODEL"), "00080080": _a("LO", "SYNTHETIC INSTITUTION"),
        "0008103E": _a("LO", series_description),
        "00100010": _a("PN", {"Alphabetic": "SYNTHETIC^PATIENT"}), "00100020": _a("LO", patient_id),
        "00100040": _a("CS", _pick(patient_id, ["F", "M"])),
        "0020000D": _a("UI", study_uid), "0020000E": _a("UI", series_uid),
        "00200011": _a("IS", str(series_number)), "00200013": _a("IS", str(number)),
        **BUILDERS[modality](series_uid, number),
    }
    if slice_thickness is not None:
        result["00180050"] = _a("DS", slice_thickness)
    return dict(sorted(result.items()))
