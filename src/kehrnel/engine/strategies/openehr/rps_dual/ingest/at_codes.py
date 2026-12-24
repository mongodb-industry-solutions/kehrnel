"""Shared deterministic local-identifier encoding; dictionary entries take precedence."""
import re

LOCAL_ID = re.compile(r"at[0-9]+(?:\.[0-9]+)*\Z", re.I)


def encode_compact(selector: str, convention: str = "leading_zeros", separator: str = ":") -> str:
    selector = selector.lower()
    if not LOCAL_ID.fullmatch(selector):
        raise ValueError(f"Invalid openEHR local identifier: {selector!r}")
    if convention == "significant_digits" or (convention == "legacy" and separator == "/"):
        significant = selector[2:].lstrip("0") or "0"
        prefix = {1: "D", 2: "C", 3: "B"}.get(len(significant), "A")
        return prefix + significant
    for prefix, encoded in (("at000", "A"), ("at00", "B"), ("at0", "C")):
        if selector.startswith(prefix):
            return encoded + selector[len(prefix):]
    return selector
