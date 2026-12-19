"""Add missing compartment-linking reference search parameters to the resource configs.

A compartment search (``Encounter/123/Observation``) resolves through the linking
parameters listed in the CompartmentDefinition (``encounter`` for Observation). When
a resource config does not define such a parameter, the compartment search fails
("Could not generate any query fragments"). This script adds, for every missing
reference linking parameter:

* ``search_parameters.<param>``: ``_search.<camel>Id`` (referenceType id) and the raw
  ``<path>.reference`` (referenceType full);
* ``denormalization.<param>``: a ReferenceExtractor that projects ``<camel>Id``.

Paths come from the HL7 SearchParameter definitions (R5 package; for R4 only paths that
exist in the R4 JSON schema are used). Array cardinality comes from the JSON schema.
Existing parameters are never modified.

    python scripts/add_compartment_link_params.py --release r5 [--dry-run]
    python scripts/add_compartment_link_params.py --release r4 [--dry-run]
    python scripts/add_compartment_link_params.py --release r4-us-core [--dry-run]   (overlay files replace r4 files)
"""
from __future__ import annotations

import argparse
import json
import re
import sys
from pathlib import Path

import yaml

ROOT = Path(__file__).resolve().parents[1]
CONFIGS = ROOT / "src" / "fhir_search_to_mql" / "configs"
DEFINITIONS = ROOT / "src" / "fhir_search_to_mql" / "compartments" / "definitions"
SEARCH_PACKAGE = ROOT / "schema" / "hl7.fhir.r5.search" / "package"
SCHEMAS = {"r5": ROOT / "schema" / "fhir.schema.v5.json", "r4": ROOT / "schema" / "fhir.schema.v4.json", "r4-us-core": ROOT / "schema" / "fhir.schema.v4.json"}
MARKER = "# Added by scripts/add_compartment_link_params.py (compartment linking parameter)"
# R4 SearchParameter expressions for linking parameters whose element was renamed in R5
# (the R4 search package is not vendored; these follow the R4 specification).
R4_PATHS = {
    ("ChargeItem", "encounter"): "context",
    ("MedicationAdministration", "encounter"): "context",
    ("MedicationDispense", "encounter"): "context",
    ("MedicationStatement", "encounter"): "context",
    ("Encounter", "practitioner"): "participant.individual",
    ("Person", "patient"): "link.target",
    ("Person", "practitioner"): "link.target",
    ("Person", "relatedperson"): "link.target",
    ("Task", "patient"): "for",
    ("ResearchSubject", "subject"): "individual",
    ("ClinicalImpression", "performer"): "assessor",
    ("CarePlan", "performer"): "activity.detail.performer",
    ("DeviceRequest", "device"): "codeReference",
    ("MolecularSequence", "subject"): "patient",
}


def camel(code: str) -> str:
    head, *rest = re.split(r"[-_]", code)
    return head + "".join(part[:1].upper() + part[1:] for part in rest)


def search_parameter_index() -> dict[tuple[str, str], dict]:
    index: dict[tuple[str, str], dict] = {}
    for path in SEARCH_PACKAGE.glob("SearchParameter-*.json"):
        sp = json.loads(path.read_text(encoding="utf-8"))
        for base in sp.get("base") or []:
            index.setdefault((base, sp.get("code")), sp)
    return index


def expression_paths(expression: str, resource: str) -> list[str]:
    """Element paths (without the resource prefix) for ``resource`` in a FHIRPath union."""
    paths = []
    for part in (expression or "").split("|"):
        part = part.strip().strip("()")
        if not part.startswith(f"{resource}."):
            continue
        part = re.sub(r"\.where\([^)]*\)", "", part)
        part = re.sub(r"\.(ofType|as)\([^)]*\)", "", part)
        part = re.sub(r"\s+as\s+\w+", "", part)
        if re.search(r"[()\[\]]", part):
            continue  # not a plain element path
        paths.append(part[len(resource) + 1 :])
    return paths


def schema_source_path(schema: dict, resource: str, path: str) -> str | None:
    """``performer[*].actor`` style path, or None when the path does not exist."""
    defs = schema.get("definitions") or {}
    current = defs.get(resource)
    out = []
    for segment in path.split("."):
        prop = ((current or {}).get("properties") or {}).get(segment)
        if prop is None:
            return None
        is_array = prop.get("type") == "array"
        ref = (prop.get("items") if is_array else prop).get("$ref", "")
        out.append(f"{segment}[*]" if is_array else segment)
        current = defs.get(ref.rsplit("/", 1)[-1]) if ref else None
    return ".".join(out)


def is_reference(schema: dict, resource: str, element: str) -> bool:
    prop = ((schema.get("definitions") or {}).get(resource, {}).get("properties") or {}).get(element) or {}
    ref = (prop.get("items") if prop.get("type") == "array" else prop).get("$ref", "")
    return ref.endswith("/Reference")


def linking_parameters() -> dict[str, set[str]]:
    links: dict[str, set[str]] = {}
    for definition in DEFINITIONS.glob("*.json"):
        data = json.loads(definition.read_text(encoding="utf-8"))
        for res in data.get("resource") or []:
            params = [p for p in res.get("param") or [] if p and p != "{def}"]
            links.setdefault(res.get("code"), set()).update(params)
    return links


def yaml_block(lines: list[str]) -> str:
    return "\n".join(lines) + "\n"


def patch_config(path: Path, resource: str, additions: list[tuple[str, str, str]], dry_run: bool) -> int:
    text = path.read_text(encoding="utf-8")
    nl = "\r\n" if "\r\n" in text else "\n"
    text = text.replace("\r\n", "\n")
    search_lines, denorm_lines = [], []
    for code, field, source in additions:
        array = "[*]" in source
        search_lines += [
            f"  {code}:", f"    {MARKER}", "    type: reference",
            f'    description: "{code} reference (compartment link)"', "    fields:",
            f'      - field: "_search.{field}Id"', "        referenceType: id",
            f'      - field: "{source.replace("[*]", "")}.reference"', "        referenceType: full", "",
        ]
        denorm_lines += [
            f"  {code}:", f"    {MARKER}", f"    source: {source.split('.')[0].replace('[*]', '')}",
            "    target: _search", "    extractor: ReferenceExtractor", "    field_mappings:",
            f"      - source_path: {source}.reference", f"        target_field: {field}Id",
            f"        datatype: {'array[string]' if array else 'string'}", "        extractType: id", "",
        ]
    if "\ndenormalization:" not in text:
        return 0
    # search parameters go right before the denormalization section
    text = text.replace("\ndenormalization:", "\n" + yaml_block(search_lines) + "\ndenormalization:", 1)
    # denormalization entries go right after the denormalization header
    text = text.replace("\ndenormalization:\n", "\ndenormalization:\n" + yaml_block(denorm_lines), 1)
    parsed = yaml.safe_load(text)
    for code, _, _ in additions:
        assert code in parsed["search_parameters"] and code in parsed["denormalization"], (resource, code)
    if not dry_run:
        path.write_text(text.replace("\n", nl), encoding="utf-8", newline="")
    return len(additions)


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--release", choices=["r4", "r4-us-core", "r5"], required=True)
    parser.add_argument("--dry-run", action="store_true")
    args = parser.parse_args()
    schema = json.loads(SCHEMAS[args.release].read_text(encoding="utf-8"))
    index = search_parameter_index()
    added, skipped = 0, []
    for resource, params in sorted(linking_parameters().items()):
        config_path = CONFIGS / args.release / f"{resource}.yaml"
        if not config_path.exists():
            continue
        config = yaml.safe_load(config_path.read_text(encoding="utf-8")) or {}
        existing = set((config.get("search_parameters") or {}).keys())
        existing_denorm = set((config.get("denormalization") or {}).keys())
        additions = []
        for code in sorted(params - existing):
            sp = index.get((resource, code))
            if code in existing_denorm or (sp and sp.get("type") != "reference"):
                skipped.append(f"{resource}.{code}: {'denormalization exists' if code in existing_denorm else sp.get('type')}")
                continue
            candidates = expression_paths(sp.get("expression"), resource) if sp else []
            if args.release.startswith("r4") and (resource, code) in R4_PATHS:
                candidates = [R4_PATHS[(resource, code)]]
            sources = [s for s in (schema_source_path(schema, resource, p) for p in candidates) if s]
            if not sources:
                # No (usable) SearchParameter for this release: fall back to the element of
                # the same name when the schema types it as a Reference.
                element = camel(code)
                source = schema_source_path(schema, resource, element)
                if source and is_reference(schema, resource, element):
                    sources = [source]
            if len(sources) != 1:
                skipped.append(f"{resource}.{code}: {len(sources)} usable paths")
                continue
            additions.append((code, camel(code), sources[0]))
        if additions:
            added += patch_config(config_path, resource, additions, args.dry_run)
            print(f"{resource}: {', '.join(code for code, _, _ in additions)}")
    print(f"{'would add' if args.dry_run else 'added'} {added} parameters; skipped {len(skipped)}")
    for item in skipped:
        print("  skipped", item)
    return 0


if __name__ == "__main__":
    sys.exit(main())
