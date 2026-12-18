"""Stable creating-system identity shared by openEHR resources and audits."""

import os
import re


def system_id() -> str:
    value = os.getenv("KEHRNEL_OPENEHR_SYSTEM_ID", "my-openehr-server").strip()
    if not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9._-]{0,254}", value):
        raise ValueError(
            "KEHRNEL_OPENEHR_SYSTEM_ID must be a non-empty system identifier without UID delimiters"
        )
    return value
