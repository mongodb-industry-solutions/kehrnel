"""DICOM attribute matching and value formats (PS3.4 C.2.2.2, PS3.5 6.2).

Storage-neutral: strategies turn these into their own query language.
"""
from __future__ import annotations

import re
from datetime import date, datetime


def wildcard_regex(pattern: str) -> str:
    """Anchored regular expression for DICOM wildcard matching.

    ``*`` matches any sequence of characters (including none) and ``?`` exactly
    one character; every other character is literal.
    """
    return "^" + re.escape(pattern).replace(r"\*", ".*").replace(r"\?", ".") + "$"


def da(value: date | datetime | None) -> str | None:
    """Format a date as a DICOM DA value (``YYYYMMDD``)."""
    return value.strftime("%Y%m%d") if isinstance(value, (date, datetime)) else None
