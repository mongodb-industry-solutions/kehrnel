"""QIDO-RS request parsing and DICOM JSON result building (PS3.18 §10.6)."""
from __future__ import annotations

import re
from functools import lru_cache
from datetime import date

from kehrnel.engine.domains.dicom import data_elements, json_model

from .contract import LEVEL_FIELDS, LIMITS, QUERY_FIELDS, RESULT_ATTRIBUTES

DATE_RE = re.compile(r"(?:[0-9]{8}|[0-9]{8}-[0-9]{8}|[0-9]{8}-|-[0-9]{8})")


class DicomWebError(ValueError):
    def __init__(self, status: int, message: str):
        super().__init__(message)
        self.status = status


def _iso(value: str) -> str:
    try:
        return date(int(value[:4]), int(value[4:6]), int(value[6:8])).isoformat()
    except ValueError as exc:
        raise DicomWebError(400, "StudyDate must be a valid YYYYMMDD date or range.") from exc


def _uid(name: str, value: str) -> str:
    if not json_model.is_uid(value):
        raise DicomWebError(400, f"{name} must be a valid DICOM UID of at most 64 characters.")
    return value


def _uid_list(name: str, value: str):
    """One UID, or a backslash-separated UID list (PS3.4 C.2.2.2.2)."""
    uids = list(dict.fromkeys(_uid(name, part) for part in value.split("\\")))
    if len(uids) > LIMITS["uidListLimit"]:
        raise DicomWebError(400, f"{name} accepts at most {LIMITS['uidListLimit']} UIDs.")
    return uids[0] if len(uids) == 1 else uids


@lru_cache(maxsize=1)
def _keyword_tags() -> dict[str, str]:
    tags = {element["keyword"]: element["tag"] for element in data_elements.catalog()["elements"]
            if element.get("keyword")}
    for keyword, (tag, _, _) in QUERY_FIELDS.items():
        tags.setdefault(keyword, tag)
    return tags


try:
    from pydicom.datadict import tag_for_keyword as _pydicom_tag
except ImportError:  # pydicom is optional; fall back to the strategy catalog only.
    _pydicom_tag = None


def keyword_tag(value: str) -> str:
    """Resolve an includefield entry (keyword or 8-hex tag) to a tag."""
    if re.fullmatch(r"[0-9A-Fa-f]{8}", value):
        return value.upper()
    if value in _keyword_tags():
        return _keyword_tags()[value]
    tag = _pydicom_tag(value) if _pydicom_tag else None
    if isinstance(tag, int):
        return f"{tag:08X}"
    raise DicomWebError(400, f"Unknown DICOM attribute in includefield: {value}.")


def parse(level: str, query: dict[str, list[str]], path: dict[str, str]) -> dict:
    """Turn QIDO query parameters plus hierarchy path UIDs into a strategy search payload."""
    allowed = LEVEL_FIELDS[level]
    aliases = {QUERY_FIELDS[name][0]: name for name in allowed}
    controls = {"limit", "offset", "includefield", "fuzzymatching"}
    unknown = set(query) - controls - set(allowed) - set(aliases)
    if unknown:
        raise DicomWebError(400, "Unsupported QIDO parameters: " + ", ".join(sorted(unknown))
                            + ". Supported here: " + ", ".join(allowed) + ".")
    values: dict[str, str] = {}
    for key, given in query.items():
        if key in controls:
            continue
        if len(given) != 1:
            raise DicomWebError(400, f"Use one value for {key}.")
        name = aliases.get(key, key)
        if name in values and values[name] != given[0]:
            raise DicomWebError(400, f"Conflicting keyword and tag values for {name}.")
        values[name] = given[0]
    if query.get("fuzzymatching", ["false"])[0].lower() == "true":
        raise DicomWebError(400, "Fuzzy matching is not supported.")

    try:
        limit = int((query.get("limit") or [LIMITS["qidoDefaultLimit"]])[0])
        offset = int((query.get("offset") or [0])[0])
    except ValueError as exc:
        raise DicomWebError(400, "limit and offset must be integers.") from exc
    if not 1 <= limit <= LIMITS["qidoLimit"] or not 0 <= offset <= LIMITS["qidoMaxOffset"]:
        raise DicomWebError(400, f"Use limit 1..{LIMITS['qidoLimit']} and offset 0..{LIMITS['qidoMaxOffset']}.")

    criteria: dict = {}
    for key, name, field in (("study", "StudyInstanceUID", "studyUid"), ("series", "SeriesInstanceUID", "seriesUid")):
        from_path, from_query = path.get(key), values.get(name)
        if from_query:
            criteria[field] = _uid_list(name, from_query)
        if from_path:
            listed = criteria.get(field)
            if listed is not None and from_path not in (listed if isinstance(listed, list) else [listed]):
                raise DicomWebError(400, f"{name} must agree with the resource path.")
            criteria[field] = _uid(name, from_path)
    for name, key in (("SOPInstanceUID", "sopUid"), ("SOPClassUID", "sopClassUid")):
        if values.get(name):
            criteria[key] = _uid_list(name, values[name])
    if values.get("PatientID"):
        criteria["patientId"] = values["PatientID"]
    modality = values.get("Modality") or values.get("ModalitiesInStudy")
    if modality:
        criteria["modality"] = modality
    for name, key in (("StudyDescription", "studyDescription"), ("SeriesDescription", "seriesDescription")):
        if values.get(name):
            criteria[key] = values[name]
    if values.get("InstanceNumber") is not None:
        try:
            criteria["instanceNumber"] = int(values["InstanceNumber"])
        except ValueError as exc:
            raise DicomWebError(400, "InstanceNumber must be an integer.") from exc
    when = values.get("StudyDate")
    if when:
        if not DATE_RE.fullmatch(when):
            raise DicomWebError(400, "StudyDate uses YYYYMMDD or a range YYYYMMDD-YYYYMMDD.")
        start, _, end = when.partition("-") if "-" in when else (when, "", when)
        if start:
            criteria["dateFrom"] = _iso(start)
        if end:
            criteria["dateTo"] = _iso(end)
        if start and end and criteria["dateFrom"] > criteria["dateTo"]:
            raise DicomWebError(400, "StudyDate range start is after its end.")

    includes = [part for item in query.get("includefield", []) for part in item.split(",") if part]
    if "all" in includes and includes != ["all"]:
        raise DicomWebError(400, "includefield=all cannot be combined with other attributes.")
    include_tags = [] if includes == ["all"] else [keyword_tag(item) for item in includes]
    summary_tags = {tag for tag, _ in RESULT_ATTRIBUTES[level].values()}
    # At study and series level, "all" means every attribute the catalog holds
    # for that level; at instance level it is the retained header.
    needs_headers = (includes == ["all"] and level == "instances") or bool(set(include_tags) - summary_tags)
    if needs_headers and level != "instances":
        raise DicomWebError(400, "These attributes need instance headers; query at instance level or use WADO-RS metadata.")
    return {
        "payload": {"level": level, "criteria": criteria, "limit": limit, "offset": offset,
                    **({"includeHeaders": True} if needs_headers else {})},
        "includeAll": includes == ["all"], "includeTags": include_tags,
    }


def attribute(vr: str, value) -> dict:
    return {"vr": vr, "Value": value if isinstance(value, list) else [value]}


def dataset(level: str, record: dict, include_all: bool = False, include_tags: list[str] | None = None) -> dict:
    """DICOM JSON result for one strategy record."""
    header = record.get("header") or {}
    if include_all and level == "instances":
        return header
    result = {}
    for key, (tag, vr) in RESULT_ATTRIBUTES[level].items():
        value = record.get(key)
        if value in (None, "", []):
            continue
        result[tag] = attribute(vr, value)
    for tag in include_tags or []:
        if tag in header and tag not in result:
            result[tag] = header[tag]
    return dict(sorted(result.items()))
