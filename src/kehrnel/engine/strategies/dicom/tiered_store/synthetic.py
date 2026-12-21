from __future__ import annotations

from datetime import date, datetime, timedelta, timezone

from kehrnel.engine.domains.dicom import synthetic as headers

from .common import fail

# Bounded, realistic slice thickness values in millimetres (DS strings).
SLICE_THICKNESS = ("0.5", "1", "1.5", "2", "2.5", "3")


def generate(payload):
    count = payload.get("instances", 12)
    if type(count) is not int or not 1 <= count <= 100:
        fail("DICOM_SYNTHETIC_BOUND_EXCEEDED", "Generate between 1 and 100 instances per demo series.")
    series_count = payload.get("seriesPerStudy", 1)
    if type(series_count) is not int or not 1 <= series_count <= 32:
        fail("DICOM_SYNTHETIC_BOUND_EXCEEDED", "Generate between 1 and 32 series per study.")
    modalities = payload.get("modalities", ["MG", "CT"])
    if (not isinstance(modalities, list) or not 1 <= len(modalities) <= len(headers.MODALITIES)
            or any(x not in headers.MODALITIES for x in modalities)):
        fail("DICOM_SYNTHETIC_INVALID", "Provide supported modality codes: " + ", ".join(headers.MODALITIES) + ".")
    try:
        start = date.fromisoformat(payload.get("day", "2026-01-01"))
    except (ValueError, TypeError):
        fail("DICOM_DATE_INVALID", "The synthetic day must be a valid ISO calendar date.")
    # One study per modality, alternating between two centers that share the
    # same local patient ID. Instance numbers deliberately include 1, 2 and 10.
    studies, instances = [], []
    for center_index, modality in enumerate(modalities, 1):
        center = ("DEMO_A", "DEMO_B")[(center_index - 1) % 2]
        study_uid = "2.25." + str(1000 + center_index)
        series_docs = []
        study_day = start if "day" in payload else start + timedelta(days=center_index - 1)
        studies.append({"_id": study_uid, "dm": center, "pi": "SYNTHETIC_PATIENT_1",
                        "pn": "SYNTHETIC^DEMO", "an": "SYNTHETIC_SHARED_ACCESSION",
                        "de": f"SYNTHETIC {modality} STUDY",
                        "dt": datetime.combine(study_day, datetime.min.time(), tzinfo=timezone.utc),
                        "se": series_docs})
        for series_index in range(series_count):
            series_uid = "2.25." + str(2000 + center_index) + ("." + str(series_index) if series_index else "")
            series_docs.append({"si": series_uid, "ci": center, "sn": str(series_index + 1), "mo": modality,
                                "ni": count, "de": "Synthetic imaging metadata; no pixels"})
            for number in range(1, count + 1):
                sop_uid = "2.25." + str(center_index * 100000 + series_index * 1000 + number)
                header = headers.header(
                    modality=modality, study_uid=study_uid, series_uid=series_uid, sop_uid=sop_uid,
                    number=number, series_number=series_index + 1, patient_id="SYNTHETIC_PATIENT_1",
                    study_day=study_day, series_description="Synthetic imaging metadata; no pixels",
                    slice_thickness=SLICE_THICKNESS[(number - 1) % len(SLICE_THICKNESS)])
                instances.append({"_id": sop_uid, "header": header, "sz": 0})
    return {"ok": True, "synthetic": True, "containsPixels": False,
            "generatorVersion": "2.0.0", "studies": studies, "instances": instances}
