"""Lossless openEHR wire values over BSON's UTC millisecond date representation."""

from datetime import date, datetime, time, timezone
import re
from dateutil.parser import isoparse

ORIGINAL = "_rps_original_value"
INSTANT = re.compile(
    r"^\d{4}-?\d{2}-?\d{2}T\d{2}:?\d{2}(?::?\d{2}(?:[.,]\d+)?)?(?:Z|[+-]\d{2}(?::?\d{2})?)$"
)
DATE = re.compile(r"^\d{4}-?\d{2}-?\d{2}$")
INSTANT_ATTRIBUTES = {
    "start_time",
    "end_time",
    "origin",
    "time",
    "expiry_time",
    "time_committed",
    "time_created",
}


def milliseconds(value):
    utc = (
        value.replace(tzinfo=timezone.utc)
        if value.tzinfo is None
        else value.astimezone(timezone.utc)
    )
    return utc.replace(microsecond=utc.microsecond // 1000 * 1000)


def to_bson(value, *, attribute=None):
    """Coerce complete temporal RM values, never arbitrary date-looking text.

    Complete DV_DATE values use UTC midnight as a calendar-date storage anchor;
    the original string retains the type's date-only meaning. Partial dates,
    local date-times without an offset, DV_TIME and DV_DURATION stay lexical.
    """
    if isinstance(value, datetime):
        return milliseconds(value)
    if isinstance(value, list):
        return [to_bson(item, attribute=attribute) for item in value]
    if not isinstance(value, dict):
        return value
    result = {key: to_bson(item, attribute=key) for key, item in value.items()}
    kind = value.get("_type")
    raw = value.get("value")
    if kind is None and attribute in INSTANT_ATTRIBUTES:
        kind = "DV_DATE_TIME"
    pattern = INSTANT if kind == "DV_DATE_TIME" else DATE if kind == "DV_DATE" else None
    if pattern is not None and isinstance(raw, str) and pattern.fullmatch(raw):
        parsed = isoparse(raw)
        result["value"] = milliseconds(parsed)
        result[ORIGINAL] = raw
    return result


def from_bson(value):
    if isinstance(value, list):
        return [from_bson(item) for item in value]
    if not isinstance(value, dict):
        return value
    result = {key: from_bson(item) for key, item in value.items() if key != ORIGINAL}
    if ORIGINAL in value and isinstance(value.get("value"), datetime):
        result["value"] = value[ORIGINAL]
    elif isinstance(value.get("value"), datetime):
        kind = value.get("_type")
        if kind == "DV_DATE":
            result["value"] = value["value"].date().isoformat()
        elif kind == "DV_DATE_TIME":
            result["value"] = (
                milliseconds(value["value"])
                .isoformat(timespec="milliseconds")
                .replace("+00:00", "Z")
            )
    return result


def has_storage_marker(value):
    if isinstance(value, dict):
        return ORIGINAL in value or any(has_storage_marker(v) for v in value.values())
    return isinstance(value, list) and any(has_storage_marker(v) for v in value)


def valid_temporal_value(kind, value):
    """Validate ISO temporal values without filling unspecified components."""
    if not isinstance(value, str):
        return False
    try:
        if kind == "DV_DATE":
            match = re.fullmatch(r"(\d{4})(?:-?(\d{2})(?:-?(\d{2}))?)?", value)
            if not match:
                return False
            date(int(match[1]), int(match[2] or 1), int(match[3] or 1))
        elif kind == "DV_DATE_TIME":
            if "T" not in value:
                return valid_temporal_value("DV_DATE", value)
            day, clock = value.split("T", 1)
            if not DATE.fullmatch(day) or not clock:
                return False
            isoparse(value)
        elif kind == "DV_TIME":
            time.fromisoformat(value)
        elif kind == "DV_DURATION":
            return (
                re.fullmatch(
                    r"-?P(?=\d|T\d)(?:\d+(?:[.,]\d+)?Y)?(?:\d+(?:[.,]\d+)?M)?(?:\d+(?:[.,]\d+)?W)?(?:\d+(?:[.,]\d+)?D)?(?:T(?=\d)(?:\d+(?:[.,]\d+)?H)?(?:\d+(?:[.,]\d+)?M)?(?:\d+(?:[.,]\d+)?S)?)?",
                    value,
                )
                is not None
            )
        return True
    except (ValueError, OverflowError):
        return False
