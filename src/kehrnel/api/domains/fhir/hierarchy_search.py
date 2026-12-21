"""FHIR ``:below`` / ``:above`` on SNOMED CT codes, via terminology routing.

``Condition?code:below=http://snomed.info/sct|73211009`` asks for every
Condition coded with *Diabetes mellitus* or any of its descendants. FHIR
resources keep their original codes; the hierarchy question is answered by the
environment's SNOMED CT terminology strategy (``<< code`` for ``:below``,
``>> code`` for ``:above``), and the search is rewritten to an ordinary token
OR over the resolved codes before it is compiled to MongoDB.

Fails closed: no SNOMED CT strategy -> 503 TERMINOLOGY_UNAVAILABLE; more
concepts than the ceiling -> 400 (never a silently truncated code set);
``:below`` / ``:above`` on a non-SNOMED token value -> 400.
"""
from __future__ import annotations

from typing import Any
from urllib.parse import parse_qsl, quote

from kehrnel.engine.core.errors import KehrnelError

from .terminology_cohort import _expand_terminology

SNOMED_SYSTEM = "http://snomed.info/sct"
MAX_HIERARCHY_CODES = 1000
_MODIFIERS = {"below": "<<", "above": ">>"}


def _split(fhir_search: str) -> tuple[str, str]:
    path, _, query = fhir_search.partition("?")
    return path, query


async def expand_hierarchy_modifiers(runtime: Any, env_id: str, fhir_search: str | None) -> tuple[str | None, list[dict[str, Any]]]:
    """Return the rewritten search URL and a description of each expansion."""
    if not fhir_search or ("below=" not in fhir_search and "above=" not in fhir_search):
        return fhir_search, []
    path, query = _split(fhir_search)
    pairs = parse_qsl(query, keep_blank_values=True)
    rewritten: list[tuple[str, str]] = []
    expansions: list[dict[str, Any]] = []
    for key, value in pairs:
        name, _, modifier = key.partition(":")
        if modifier not in _MODIFIERS or SNOMED_SYSTEM not in value:
            rewritten.append((key, value))
            continue
        codes: list[str] = []
        for item in value.split(","):
            system, sep, code = item.partition("|")
            if not sep or system != SNOMED_SYSTEM or not code.strip():
                raise KehrnelError(
                    code="FHIR_MODIFIER_UNSUPPORTED",
                    status=400,
                    message=f":{modifier} is supported for SNOMED CT codes ({SNOMED_SYSTEM}|<code>); got {item!r}",
                )
            expression = f"{_MODIFIERS[modifier]} {code.strip()}"
            try:
                result = await _expand_terminology(runtime, env_id, {"expression": expression, "maxCodes": MAX_HIERARCHY_CODES + 1})
            except KehrnelError as exc:
                if exc.code == "TERMINOLOGY_EMPTY_EXPANSION":
                    raise KehrnelError(
                        code="TERMINOLOGY_EMPTY_EXPANSION",
                        status=422,
                        message=(
                            f"SNOMED CT concept {code.strip()} is not in the release configured for this environment, "
                            "or the release is not loaded; check the SNOMED CT release under Strategy Studio → Terminology."
                        ),
                    ) from exc
                raise
            if len(result["codes"]) > MAX_HIERARCHY_CODES:
                raise KehrnelError(
                    code="FHIR_HIERARCHY_TOO_BROAD",
                    status=400,
                    message=(
                        f"{name}:{modifier}={item} expands to more than {MAX_HIERARCHY_CODES} SNOMED CT concepts; "
                        "use a more specific concept or a terminology cohort"
                    ),
                )
            codes.extend(result["codes"])
            expansions.append({
                "parameter": name,
                "modifier": modifier,
                "code": code.strip(),
                "expression": expression,
                "concepts": len(result["codes"]),
                "releaseId": result.get("releaseId"),
            })
        unique = list(dict.fromkeys(codes))
        rewritten.append((name, ",".join(f"{SNOMED_SYSTEM}|{c}" for c in unique)))
    new_query = "&".join(f"{quote(k, safe=':_.-')}={quote(v, safe='|,:/._-')}" for k, v in rewritten)
    return (f"{path}?{new_query}" if new_query else path), expansions
