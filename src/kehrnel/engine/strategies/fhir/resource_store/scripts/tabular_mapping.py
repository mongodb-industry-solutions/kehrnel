"""Declarative CSV / HL7 v2 / C-CDA → FHIR mapping (``fhir_map_tabular``).

Sources are flattened to rows first (CSV: one row per line; HL7 v2: one row per
message with ``PID-5-1``-style keys; C-CDA/XML: one row per document with
``recordTarget/patientRole/patient/name/family``-style keys), then the same
declarative templates below apply.

A mapping spec turns every input row into zero or more FHIR resources::

    {
      "resources": [
        {
          "resourceType": "Patient",
          "id": "{mrn}",
          "when": "mrn",                       # optional: skip the row if this column is empty
          "fields": {
            "gender": "{sex|lower}",
            "birthDate": "{dob|date}",
            "name.0.family": "{last_name}",
            "name.0.given.0": "{first_name}"
          }
        }
      ]
    }

Field keys are dotted paths (numeric segments index arrays). Values are literals or
templates: ``{column}`` or ``{column|filter|filter}`` with filters ``lower``, ``upper``,
``trim``, ``number``, ``int``, ``date`` (ISO ``YYYY-MM-DD``), ``bool`` and ``gender``
(HL7 v2 / CSV codes such as ``F``, ``M``, ``U`` → FHIR administrative-gender). A template that
is exactly one placeholder keeps the filtered type (number/bool); empty values drop the
field. The generated resources go through the same validation and persistence contract
as every import (``fhir_import_resources``); nothing bypasses it.
"""

from __future__ import annotations

import csv
import io
import re
from datetime import datetime
from typing import Any

from kehrnel.engine.core.errors import KehrnelError
from kehrnel.engine.core.types import StrategyContext
from kehrnel.engine.strategies.fhir.resource_store.scripts import import_resources

MAX_ROWS = 5000
MAX_RESOURCES = 20000
MAX_TEMPLATES = 20
_PLACEHOLDER = re.compile(r"\{([^{}|]+)((?:\|[a-z]+)*)\}")
_RESOURCE_TYPE = re.compile(r"^[A-Z][A-Za-z0-9]{0,63}$")
_GENDER_CODES = {
    "m": "male", "male": "male", "1": "male",
    "f": "female", "female": "female", "2": "female",
    "o": "other", "other": "other", "a": "other", "x": "other",
    "u": "unknown", "unknown": "unknown", "n": "unknown", "0": "unknown", "9": "unknown",
}
_DATE_FORMATS = ("%Y-%m-%d", "%d/%m/%Y", "%m/%d/%Y", "%Y/%m/%d", "%d-%m-%Y", "%Y%m%d")


def _invalid(message: str, **details: Any) -> KehrnelError:
    return KehrnelError(code="FHIR_MAPPING_INVALID", status=400, message=message, details=details or None)


def _apply_filter(value: Any, name: str) -> Any:
    if value is None or value == "":
        return None
    text = str(value)
    if name == "lower":
        return text.lower()
    if name == "upper":
        return text.upper()
    if name == "trim":
        return text.strip()
    if name in {"number", "int"}:
        try:
            number = float(text.replace(",", ""))
        except ValueError as exc:
            raise ValueError(f"'{text}' is not a number") from exc
        return int(number) if name == "int" or number.is_integer() else number
    if name == "gender":
        # FHIR administrative-gender codes from common source conventions (HL7 v2 PID-8, CSV).
        code = _GENDER_CODES.get(text.strip().lower())
        if code is None:
            raise ValueError(f"'{text}' is not a recognised administrative gender")
        return code
    if name == "bool":
        return text.strip().lower() in {"1", "true", "yes", "y"}
    if name == "date":
        for fmt in _DATE_FORMATS:
            try:
                return datetime.strptime(text.strip(), fmt).date().isoformat()
            except ValueError:
                continue
        raise ValueError(f"'{text}' is not a recognised date")
    raise ValueError(f"unknown filter '{name}'")


def _render(template: Any, row: dict[str, Any]) -> Any:
    if not isinstance(template, str):
        return template
    whole = _PLACEHOLDER.fullmatch(template.strip())
    if whole:
        value: Any = row.get(whole.group(1).strip())
        for name in [part for part in whole.group(2).split("|") if part]:
            value = _apply_filter(value, name)
        return None if value in (None, "") else value

    def substitute(match: re.Match[str]) -> str:
        value: Any = row.get(match.group(1).strip())
        for name in [part for part in match.group(2).split("|") if part]:
            value = _apply_filter(value, name)
        return "" if value is None else str(value)

    rendered = _PLACEHOLDER.sub(substitute, template)
    return rendered if rendered.strip() else None


def _set_path(target: dict[str, Any], path: str, value: Any) -> None:
    parts = path.split(".")
    node: Any = target
    for index, part in enumerate(parts):
        last = index == len(parts) - 1
        following = None if last else parts[index + 1]
        container_factory = (lambda: []) if following is not None and following.isdigit() else (lambda: {})
        if part.isdigit():
            position = int(part)
            if not isinstance(node, list):
                raise ValueError(f"path '{path}' indexes a non-array")
            while len(node) <= position:
                node.append(None)
            if last:
                node[position] = value
            else:
                if node[position] is None:
                    node[position] = container_factory()
                node = node[position]
        else:
            if not isinstance(node, dict):
                raise ValueError(f"path '{path}' addresses a field on a non-object")
            if last:
                node[part] = value
            else:
                node = node.setdefault(part, container_factory())


def _compact(value: Any) -> Any:
    if isinstance(value, dict):
        out = {key: _compact(item) for key, item in value.items()}
        return {key: item for key, item in out.items() if item not in (None, {}, [])}
    if isinstance(value, list):
        out = [_compact(item) for item in value]
        return [item for item in out if item not in (None, {}, [])]
    return value


MAX_SOURCE_BYTES = 10 * 1024 * 1024


def _hl7v2_rows(text: str, row_per: str | None = None) -> list[dict[str, Any]]:
    """One row per HL7 v2 message; keys ``SEG-f`` and ``SEG-f-c`` (first segment occurrence).

    ``MSH-1`` is the field separator and ``MSH-2`` the encoding characters, following
    HL7 field numbering. Repetitions keep their first value. With ``row_per="OBX"``
    every occurrence of that segment becomes its own row carrying the message-level
    fields (e.g. one Observation per OBX in an ORU^R01).
    """
    messages: list[list[str]] = []
    for line in re.split(r"\r\n|\r|\n", text):
        if not line.strip():
            continue
        if line.startswith("MSH") or not messages:
            messages.append([])
        messages[-1].append(line)
    rows: list[dict[str, Any]] = []
    repeat = str(row_per or "").strip().upper() or None
    for segments in messages:
        header = segments[0]
        if not header.startswith("MSH") or len(header) < 8:
            raise _invalid("Every HL7 v2 message must start with an MSH segment")
        field_sep, component_sep, repeat_sep = header[3], header[4], header[5]
        row: dict[str, Any] = {}
        occurrences: list[dict[str, Any]] = []
        for segment in segments:
            parts = segment.split(field_sep)
            name = parts[0]
            if repeat and name == repeat:
                occurrence: dict[str, Any] = {}
                for index, value in enumerate(parts[1:], start=1):
                    value = value.split(repeat_sep)[0]
                    if value == "":
                        continue
                    occurrence[f"{name}-{index}"] = value
                    components = value.split(component_sep)
                    if len(components) > 1:
                        for c_index, component in enumerate(components, start=1):
                            if component:
                                occurrence[f"{name}-{index}-{c_index}"] = component
                occurrences.append(occurrence)
                continue
            if any(key.startswith(f"{name}-") for key in row):
                continue
            fields = parts[1:]
            if name == "MSH":
                fields = [field_sep, *parts[1:]]
            for index, value in enumerate(fields, start=1):
                value = value.split(repeat_sep)[0] if name != "MSH" or index > 2 else value
                if value == "":
                    continue
                row[f"{name}-{index}"] = value
                if name == "MSH" and index <= 2:
                    continue
                components = value.split(component_sep)
                if len(components) > 1:
                    for c_index, component in enumerate(components, start=1):
                        if component:
                            row[f"{name}-{index}-{c_index}"] = component
        if repeat:
            rows.extend({**row, **occurrence, f"{repeat}-occurrence": str(n)} for n, occurrence in enumerate(occurrences, start=1))
        else:
            rows.append(row)
    return rows


def _xml_rows(text: str) -> list[dict[str, Any]]:
    """Flatten a C-CDA / XML document into one row: ``a/b/c`` text and ``a/b@attr`` keys.

    Namespaces are dropped; for repeated elements the first occurrence wins, so a
    mapping addresses the primary value (e.g. ``recordTarget/patientRole/patient/name/family``).
    """
    import xml.etree.ElementTree as ET

    if "<!DOCTYPE" in text or "<!ENTITY" in text:
        raise _invalid("XML with DOCTYPE or ENTITY declarations is not accepted")
    try:
        root = ET.fromstring(text)
    except ET.ParseError as exc:
        raise _invalid(f"Invalid XML: {exc}") from exc
    row: dict[str, Any] = {}

    def local(tag: str) -> str:
        return tag.split("}", 1)[-1]

    def walk(element: Any, path: str) -> None:
        for attr, value in element.attrib.items():
            row.setdefault(f"{path}@{local(attr)}", value)
        if element.text and element.text.strip():
            row.setdefault(path, element.text.strip())
        for child in element:
            walk(child, f"{path}/{local(child.tag)}" if path else local(child.tag))

    for child in root:
        walk(child, local(child.tag))
    for attr, value in root.attrib.items():
        row.setdefault(f"@{local(attr)}", value)
    return [row]


def detect_format(payload: dict[str, Any]) -> str:
    explicit = str(payload.get("format") or "").strip().lower()
    if explicit:
        return explicit
    if payload.get("rows") is not None:
        return "rows"
    if isinstance(payload.get("hl7v2"), str):
        return "hl7v2"
    if isinstance(payload.get("xml"), str):
        return "ccda"
    text = str(payload.get("csv") or payload.get("text") or "").lstrip("\ufeff").lstrip()
    if text.startswith("MSH"):
        return "hl7v2"
    if text.startswith("<"):
        return "ccda"
    return "csv"


def parse_rows(payload: dict[str, Any]) -> list[dict[str, Any]]:
    source_format = detect_format(payload)
    text = payload.get("hl7v2") or payload.get("xml") or payload.get("text") or payload.get("csv")
    if isinstance(text, str) and len(text.encode("utf-8")) > MAX_SOURCE_BYTES:
        raise KehrnelError(code="FHIR_MAPPING_TOO_LARGE", status=413, message="Source text exceeds 10 MB")
    if source_format == "hl7v2":
        rows = _hl7v2_rows(str(text or ""), payload.get("row_per"))
        if not rows:
            raise _invalid("The input contains no HL7 v2 messages")
        if len(rows) > MAX_ROWS:
            raise KehrnelError(code="FHIR_MAPPING_TOO_LARGE", status=413, message=f"At most {MAX_ROWS} messages per request", details={"rows": len(rows)})
        return rows
    if source_format in {"ccda", "xml"}:
        return _xml_rows(str(text or ""))
    if source_format == "csv" and payload.get("csv") is None and isinstance(payload.get("text"), str):
        payload = {**payload, "csv": payload["text"]}
    if payload.get("rows") is not None:
        rows = payload["rows"]
        if not isinstance(rows, list) or not all(isinstance(row, dict) for row in rows):
            raise _invalid("rows must be an array of objects")
    elif isinstance(payload.get("csv"), str):
        delimiter = str(payload.get("delimiter") or ",")
        if len(delimiter) != 1:
            raise _invalid("delimiter must be a single character")
        rows = list(csv.DictReader(io.StringIO(payload["csv"].lstrip("\ufeff")), delimiter=delimiter))
    else:
        raise _invalid("Provide csv (text) or rows (array of objects)")
    if not rows:
        raise _invalid("The input contains no data rows")
    if len(rows) > MAX_ROWS:
        raise KehrnelError(code="FHIR_MAPPING_TOO_LARGE", status=413, message=f"At most {MAX_ROWS} rows per request", details={"rows": len(rows)})
    return [{str(k).strip(): (v.strip() if isinstance(v, str) else v) for k, v in row.items() if k is not None} for row in rows]


def map_rows(rows: list[dict[str, Any]], mapping: dict[str, Any]) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    templates = (mapping or {}).get("resources")
    if not isinstance(templates, list) or not templates:
        raise _invalid("mapping.resources must be a non-empty array")
    if len(templates) > MAX_TEMPLATES:
        raise _invalid(f"At most {MAX_TEMPLATES} resource templates per mapping")
    for template in templates:
        if not isinstance(template, dict) or not _RESOURCE_TYPE.match(str(template.get("resourceType") or "")):
            raise _invalid("Every resource template needs a valid resourceType")
        if not template.get("id"):
            raise _invalid(f"{template.get('resourceType')}: an id template is required so re-runs upsert instead of duplicating")
        if not isinstance(template.get("fields") or {}, dict):
            raise _invalid(f"{template.get('resourceType')}: fields must be an object")

    resources: list[dict[str, Any]] = []
    findings: list[dict[str, Any]] = []
    for row_number, row in enumerate(rows, start=1):
        for template in templates:
            when = template.get("when")
            if when and not str(row.get(str(when)) or "").strip():
                continue
            try:
                resource: dict[str, Any] = {"resourceType": template["resourceType"]}
                resource_id = _render(str(template["id"]), row)
                if not resource_id:
                    raise ValueError("id rendered empty")
                resource["id"] = re.sub(r"[^A-Za-z0-9\-.]", "-", str(resource_id))[:64]
                for path, value_template in (template.get("fields") or {}).items():
                    value = _render(value_template, row)
                    if value is not None:
                        _set_path(resource, str(path), value)
                resources.append(_compact(resource))
            except ValueError as exc:
                findings.append({
                    "row": row_number,
                    "resourceType": template["resourceType"],
                    "severity": "error",
                    "code": "FHIR_MAPPING_ROW_INVALID",
                    "message": str(exc),
                })
        if len(resources) > MAX_RESOURCES:
            raise KehrnelError(code="FHIR_MAPPING_TOO_LARGE", status=413, message=f"Mapping would produce more than {MAX_RESOURCES} resources")
    return resources, findings


async def fhir_map_tabular(ctx: StrategyContext, payload: dict[str, Any], *, progress_cb=None, should_cancel=None) -> dict[str, Any]:
    """Map tabular rows to FHIR; validate always, persist only when ``persist`` is true."""
    payload = dict(payload or {})
    rows = parse_rows(payload)
    if payload.get("identify_only"):
        # Mapping Studio "Identify" step: detected format and addressable fields.
        columns = sorted({key for row in rows for key in row})
        return {
            "ok": True,
            "source_format": detect_format(payload),
            "rows": len(rows),
            "columns": columns[:500],
            "sample_row": {key: rows[0].get(key) for key in columns[:200]} if rows else {},
        }
    resources, findings = map_rows(rows, payload.get("mapping") or {})
    persist = bool(payload.get("persist", False))
    report: dict[str, Any] = {"validation": {"valid": 0, "invalid": 0}, "committed": False}
    if resources:
        report = await import_resources.fhir_import_resources(
            ctx,
            {
                "resources": resources,
                "validation_level": str(payload.get("validation_level") or "base"),
                "mode": "upsert",
                "dry_run": not persist or bool(findings),
            },
            progress_cb=progress_cb,
            should_cancel=should_cancel,
            provenance={"source": "import", "operation": "fhir_map_tabular"},
        )
    by_type: dict[str, int] = {}
    for resource in resources:
        by_type[resource["resourceType"]] = by_type.get(resource["resourceType"], 0) + 1
    sample_limit = max(1, min(50, int(payload.get("sample_limit") or 10)))
    return {
        "ok": not findings and int((report.get("validation") or {}).get("invalid") or 0) == 0,
        "source_format": detect_format(payload),
        "rows": len(rows),
        "columns": sorted({key for row in rows for key in row}),
        "resources": len(resources),
        "by_resource_type": dict(sorted(by_type.items())),
        "mapping_findings": findings[:200],
        "validation": report.get("validation"),
        "committed": bool(report.get("committed")),
        "write": report.get("write"),
        "persist_requested": persist,
        "sample_resources": resources[:sample_limit],
    }
