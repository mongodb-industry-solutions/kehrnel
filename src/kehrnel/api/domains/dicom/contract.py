"""Read-only DICOMweb profile (PS3.18): operation catalog, limits and OpenAPI.

One catalog drives routing, the capabilities document and the OpenAPI 3.1
specification, so they cannot drift apart.
"""
from __future__ import annotations

from copy import deepcopy

BASE = "/api/domains/dicom/dicomweb"

LIMITS = {
    "qidoLimit": 100,
    "uidListLimit": 100,
    "qidoDefaultLimit": 25,
    "qidoMaxOffset": 10_000,
    "metadataInstances": 100,
    "binaryInstances": 100,
    "responseBytes": 16 * 1024 * 1024,
    "frameCount": 100,
}

# QIDO matching keys: keyword → (tag, VR, description).
QUERY_FIELDS = {
    "PatientID": ("00100020", "LO", "Patient identifier; exact match within the authorized centers."),
    "StudyDate": ("00080020", "DA", "YYYYMMDD or an inclusive range YYYYMMDD-YYYYMMDD; either end may be open."),
    "Modality": ("00080060", "CS", "Exact modality, for example CT, MR or MG."),
    "ModalitiesInStudy": ("00080061", "CS", "Study-level modality; a study matches when any series has it."),
    "StudyInstanceUID": ("0020000D", "UI", "Exact Study Instance UID, or a backslash-separated list of up to 100 UIDs."),
    "SeriesInstanceUID": ("0020000E", "UI", "Exact Series Instance UID, or a backslash-separated list of up to 100 UIDs."),
    "SOPInstanceUID": ("00080018", "UI", "Exact SOP Instance UID, or a backslash-separated list of up to 100 UIDs."),
    "SOPClassUID": ("00080016", "UI", "Exact SOP Class UID, or a backslash-separated list of up to 100 UIDs."),
    "StudyDescription": ("00081030", "LO", "Case-insensitive; DICOM wildcards * and ? are supported."),
    "SeriesDescription": ("0008103E", "LO", "Case-insensitive; DICOM wildcards * and ? are supported."),
    "InstanceNumber": ("00200013", "IS", "Exact integer instance number."),
}

LEVEL_FIELDS = {
    "studies": ["PatientID", "StudyDate", "Modality", "ModalitiesInStudy", "StudyInstanceUID", "StudyDescription"],
    "series": ["PatientID", "StudyDate", "Modality", "StudyInstanceUID", "SeriesInstanceUID", "SeriesDescription"],
    "instances": ["PatientID", "StudyDate", "Modality", "StudyInstanceUID", "SeriesInstanceUID",
                  "SOPInstanceUID", "SOPClassUID", "InstanceNumber"],
}

# Result attributes per level: record key → (tag, VR).
RESULT_ATTRIBUTES = {
    "studies": {
        "studyUid": ("0020000D", "UI"), "patientId": ("00100020", "LO"), "studyDate": ("00080020", "DA"),
        "studyDescription": ("00081030", "LO"), "modalities": ("00080061", "CS"),
        "seriesCount": ("00201206", "IS"), "instanceCount": ("00201208", "IS"),
    },
    "series": {
        "studyUid": ("0020000D", "UI"), "seriesUid": ("0020000E", "UI"), "patientId": ("00100020", "LO"),
        "studyDate": ("00080020", "DA"), "modality": ("00080060", "CS"), "seriesDescription": ("0008103E", "LO"),
        "seriesNumber": ("00200011", "IS"), "instanceCount": ("00201209", "IS"),
    },
    "instances": {
        "studyUid": ("0020000D", "UI"), "seriesUid": ("0020000E", "UI"), "sopUid": ("00080018", "UI"),
        "sopClassUid": ("00080016", "UI"), "instanceNumber": ("00200013", "IS"), "modality": ("00080060", "CS"),
        "patientId": ("00100020", "LO"), "studyDate": ("00080020", "DA"),
    },
}

DICOM_JSON = "application/dicom+json"
STUDY = "/studies/{study}"
SERIES = STUDY + "/series/{series}"
INSTANCE = SERIES + "/instances/{instance}"


def _op(op_id, group, title, path, description, level=None, media=DICOM_JSON):
    return {"id": op_id, "group": group, "title": title, "method": "GET", "path": path,
            "description": description, "level": level,
            "queryFields": LEVEL_FIELDS.get(level, []) if group == "QIDO-RS" else [], "media": media}


OPERATIONS = [
    _op("searchStudies", "QIDO-RS", "Search studies", "/studies", "Studies in the authorized centers.", "studies"),
    _op("searchSeries", "QIDO-RS", "Search series", "/series", "Series across studies.", "series"),
    _op("searchInstances", "QIDO-RS", "Search instances", "/instances", "Accepted instances in InstanceNumber order.", "instances"),
    _op("searchStudySeries", "QIDO-RS", "Series of a study", STUDY + "/series", "Series of one study.", "series"),
    _op("searchStudyInstances", "QIDO-RS", "Instances of a study", STUDY + "/instances", "Instances of one study.", "instances"),
    _op("searchSeriesInstances", "QIDO-RS", "Instances of a series", SERIES + "/instances", "Instances of one series.", "instances"),
    _op("studyMetadata", "WADO-RS metadata", "Study metadata", STUDY + "/metadata", "Retained DICOM JSON headers of a study."),
    _op("seriesMetadata", "WADO-RS metadata", "Series metadata", SERIES + "/metadata", "Retained DICOM JSON headers of a series."),
    _op("instanceMetadata", "WADO-RS metadata", "Instance metadata", INSTANCE + "/metadata", "Retained DICOM JSON header of one instance."),
    _op("studyObjects", "WADO-RS objects", "Study objects", STUDY, "Original DICOM objects of a study, when retained.",
        media='multipart/related; type="application/dicom"'),
    _op("seriesObjects", "WADO-RS objects", "Series objects", SERIES, "Original DICOM objects of a series, when retained.",
        media='multipart/related; type="application/dicom"'),
    _op("instanceObject", "WADO-RS objects", "Instance object", INSTANCE, "The original DICOM object, when retained.",
        media='multipart/related; type="application/dicom"'),
    _op("frames", "WADO-RS frames", "Frames", INSTANCE + "/frames/{frames}",
        "One-based frame numbers, e.g. 1 or 1,3. Byte-aligned uncompressed monochrome or RGB pixel data.",
        media='multipart/related; type="application/octet-stream"'),
    _op("capabilities", "Service description", "Capabilities", "/capabilities", "Supported operations and limits.",
        media="application/json"),
    _op("openapi", "Service description", "OpenAPI", "/openapi.json", "OpenAPI 3.1 description of this profile.",
        media="application/json"),
]

DISABLED = [{"service": "STOW-RS", "status": 405,
             "reason": "Storage goes through the strategy's ingestion workflow; DICOMweb writes are not accepted."}]
PLANNED = ["Compressed frame extraction", "Rendered resources", "Thumbnail resources", "Bulk data URIs"]


def catalog() -> list[dict]:
    return deepcopy(OPERATIONS)


def capabilities(strategy_id: str | None = None) -> dict:
    return {
        "service": "Kehrnel DICOMweb", "basePath": BASE, "mode": "read-only", "standard": "DICOM PS3.18",
        "strategy": strategy_id, "operations": catalog(), "limits": dict(LIMITS), "disabled": deepcopy(DISABLED),
        "planned": list(PLANNED), "openapi": BASE + "/openapi.json",
        "conformanceNotes": [
            "Matching is exact except StudyDate ranges and description wildcards.",
            "Descriptions match case-insensitively on a normalized form.",
            "Object and frame retrieval require a retained original DICOM object; metadata-only catalogs answer 404.",
            "Every response is bounded; narrower hierarchy paths are required for large scopes.",
        ],
    }


def openapi() -> dict:
    error = {"description": "Error with an actionable message.",
             "content": {"application/json": {"schema": {"type": "object", "properties": {"error": {"type": "string"}}}}}}
    paths = {}
    for op in OPERATIONS:
        parameters = [{"name": name, "in": "path", "required": True, "schema": {"type": "string"},
                       "description": "One-based comma-separated frame numbers." if name == "frames" else "DICOM UID."}
                      for name in ("study", "series", "instance", "frames") if "{" + name + "}" in op["path"]]
        for keyword in op["queryFields"]:
            tag, _, text = QUERY_FIELDS[keyword]
            parameters.append({"name": keyword, "in": "query", "required": False, "schema": {"type": "string"},
                               "description": f"{text} The numeric tag {tag} is accepted as an alias."})
        if op["group"] == "QIDO-RS":
            parameters += [
                {"name": "limit", "in": "query", "schema": {"type": "integer", "minimum": 1, "maximum": LIMITS["qidoLimit"]}},
                {"name": "offset", "in": "query", "schema": {"type": "integer", "minimum": 0, "maximum": LIMITS["qidoMaxOffset"]}},
                {"name": "includefield", "in": "query", "schema": {"type": "string"},
                 "description": "Keyword or tag list. 'all' returns the retained header at instance level and every catalog attribute at study and series level."},
            ]
        media = op["media"].split(";")[0]
        paths.setdefault(BASE + op["path"], {})["get"] = {
            "operationId": op["id"], "tags": [op["group"]], "summary": op["title"], "description": op["description"],
            "parameters": parameters,
            "responses": {"200": {"description": "Success", "content": {media: {}}}, "400": error, "404": error,
                          "406": error, "413": error},
        }
    paths.setdefault(BASE + "/studies", {})["post"] = {
        "operationId": "storeInstances", "tags": ["STOW-RS"], "summary": "Store instances (disabled)",
        "responses": {"405": error},
    }
    return {"openapi": "3.1.0",
            "info": {"title": "Kehrnel DICOMweb (read-only profile)", "version": "1.0.0"},
            "paths": paths, "x-limits": dict(LIMITS), "x-planned-extensions": list(PLANNED)}
