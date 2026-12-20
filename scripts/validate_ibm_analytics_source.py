"""Bounded, read-only IBM source audit; reports contain no composition payloads."""

import argparse
import json
import sys
from pathlib import Path
from collections import Counter, defaultdict
from datetime import datetime, timezone
from uuid import UUID
from lxml import etree
from kehrnel.engine.domains.openehr.analytics.connections import (
    read_environment,
    connect,
    create_converter,
)
from kehrnel.engine.domains.openehr.analytics.converter import Converter

parser = argparse.ArgumentParser(description=__doc__)
parser.add_argument("--env", type=Path, default=Path(".env.analytics.local"))
parser.add_argument(
    "--config",
    type=Path,
    default=Path("examples/openehr_analytics/config.hdl-reference.json"),
)
parser.add_argument(
    "--opt-index",
    type=Path,
    required=True,
    help="Local OPT index.json with name/file entries",
)
parser.add_argument("--report", type=Path, required=True)
args = parser.parse_args()
out = args.report
if out.resolve() in (
    args.env.resolve(),
    args.config.resolve(),
    args.opt_index.resolve(),
):
    parser.error("The report must not overwrite an input file")
folder = args.opt_index.parent
ns = {"o": "http://schemas.openehr.org/v1"}
constraints = {}
for item in json.loads(args.opt_index.read_text()):
    root = etree.fromstring(
        (folder / item["file"]).read_bytes(),
        etree.XMLParser(resolve_entities=False, no_network=True),
    )
    ids = defaultdict(set)

    def walkxml(node, owner=None):
        owner = node.findtext("o:archetype_id/o:value", namespaces=ns) or owner
        nid = node.findtext("o:node_id", namespaces=ns)
        if owner and nid:
            ids[owner].add(nid)
        for child in node.findall("o:attributes/o:children", ns):
            walkxml(child, owner)

    walkxml(root.find("o:definition", ns))
    constraints[item["name"]] = ids

report = {
    "sampling": "32 UUID index windows of 32 records, then oldest/newest 12 per template (bounded template index seeks, up to 200 additional template-name seeks)",
    "templates": {},
    "counts": Counter(),
    "entry_types": Counter(),
    "value_types": Counter(),
    "opt": Counter(),
    "errors": Counter(),
    "error_templates": defaultdict(Counter),
    "missing_rule_templates": Counter(),
}
seen = set()
templates = set()
decoder = None


def scalar_preservation(expected, actual):
    if isinstance(expected, dict):
        if not isinstance(actual, dict):
            return False
        return all(
            k in actual and scalar_preservation(v, actual[k])
            for k, v in expected.items()
        )
    if isinstance(expected, list):
        if not isinstance(actual, list) or len(actual) < len(expected):
            return False
        return all(
            v is None or scalar_preservation(v, actual[i])
            for i, v in enumerate(expected)
        )
    return type(expected) == type(actual) and expected == actual


def visit(value):
    if isinstance(value, dict):
        rm = value.get("_type")
        if rm in ("OBSERVATION", "EVALUATION", "ACTION", "INSTRUCTION", "ADMIN_ENTRY"):
            report["entry_types"][rm] += 1
        if isinstance(rm, str) and rm.startswith("DV_"):
            report["value_types"][rm] += 1
        for v in value.values():
            visit(v)
    elif isinstance(value, list):
        for v in value:
            visit(v)


def audit(doc):
    if doc["_id"] in seen:
        return
    seen.add(doc["_id"])
    name = doc.get("template", "")
    templates.add(name)
    stats = report["templates"].setdefault(name, Counter())
    stats["compositions"] += 1
    report["counts"]["compositions"] += 1
    nodes = doc.get("cn", [])
    stats["nodes"] += len(nodes)
    report["counts"]["nodes"] += len(nodes)
    report["counts"]["max_nodes"] = max(report["counts"]["max_nodes"], len(nodes))
    before = converter.fingerprint(doc)
    try:
        canonical = decoder.decode(doc)
        report["counts"]["decoded"] += 1
        # Independently navigate emitted-node addresses through the resulting canonical tree.
        stack = []
        addresses = set()
        repeated = Counter(n["p"] for n in nodes)
        if any(n > 1 for n in repeated.values()):
            report["counts"]["compositions_with_repeated_paths"] += 1
        for node in nodes:
            parts = node["p"].split("/")
            depth = len(parts)
            while len(stack) >= depth:
                stack.pop()
            address = tuple(stack[-1]) if stack else ()
            address += tuple(decoder.keys.get(k, k) for k in node.get("kp", []))
            if node.get("li", -1) >= 0:
                address += (node["li"],)
            if depth == 1:
                address = ()
            if address in addresses:
                raise AssertionError("duplicate_attachment_address")
            addresses.add(address)
            stack.append(address)
            actual = canonical
            for key in address:
                actual = actual[key]
            expected = decoder.expand(node["data"])
            if not scalar_preservation(expected, actual):
                raise AssertionError("payload_not_preserved")
            expected_id = decoder.selector(parts[0])
            if actual.get("archetype_node_id") != expected_id:
                report["counts"]["path_payload_id_disagreements"] += 1
                stats["path_payload_id_disagreements"] += 1
            report["counts"]["payloads_preserved"] += 1
            if name in constraints and parts[0][0] in "ABCD":
                owner = None
                for ancestor in reversed(stack[:-1]):
                    parent = canonical
                    for k in ancestor:
                        parent = parent[k]
                    candidate = parent.get("archetype_node_id", "")
                    if candidate.startswith("openEHR-"):
                        owner = candidate
                        break
                allowed = constraints[name].get(owner, set())
                if allowed:
                    report["opt"][
                        (
                            "matches"
                            if actual.get("archetype_node_id") in allowed
                            else "mismatches"
                        )
                    ] += 1
                else:
                    report["opt"]["owning_archetype_absent"] += 1
        visit(canonical)
        # Existing RPS writer provides an additional encode/decode round-trip check on a bounded subset.
        if stats["roundtrip_attempts"] < 3:
            stats["roundtrip_attempts"] += 1
            report["counts"]["rps_roundtrip_attempts"] += 1
            from kehrnel.engine.strategies.openehr.rps_dual.ingest.flattener import (
                CompositionFlattener,
            )
            from kehrnel.engine.domains.openehr.analytics.decoder import (
                IBMDecoder,
                IBMFields,
            )
            from copy import deepcopy

            flat = CompositionFlattener(
                None,
                {
                    "paths": {"separator": ":"},
                    "composition_fields": {"path_instance": "li"},
                    "collections": {"search": {"enabled": False}},
                },
                "",
                mappings_content={"templates": []},
            )
            emitted = []
            flat._walk(
                deepcopy(canonical), (), (), emitted, kp_chain=[], list_index=None
            )
            back = IBMDecoder(flat.code_book, {}, IBMFields(value_prefix="")).decode(
                {"cn": emitted}
            )
            if canonical != back:
                stats["rps_roundtrip_differences"] += 1
                report["counts"]["rps_roundtrip_differences"] += 1
            else:
                stats["roundtrips"] += 1
                report["counts"]["rps_roundtrips"] += 1
        result = converter.convert(doc, accepted_at="2026-11-18T16:00:00Z")
        report["counts"][result.status] += 1
        report["counts"]["facts"] += len(result.facts)
        if result.status == "needs_rules":
            report["missing_rule_templates"][name] += 1
        if result.status == "projected" and not result.facts:
            stats["projected_without_facts"] += 1
        if stats["canonical_parity"] < 3:
            raw = {**doc, "canonicalJSON": canonical}
            reference = Converter(
                converter.rules,
                source_namespace=converter.namespace,
                fields=converter.fields,
            ).convert(raw, accepted_at="2026-11-18T16:00:00Z")
            for a, b in zip(result.facts, reference.facts, strict=True):
                if (
                    a["clinical"] != b["clinical"]
                    or a["_id"] != b["_id"]
                    or a["context"] != b["context"]
                ):
                    raise AssertionError("canonical_projection_difference")
            stats["canonical_parity"] += 1
            report["counts"]["canonical_projection_parity"] += 1
        if converter.fingerprint(doc) != before:
            raise AssertionError("input_mutated")
        stats["passed"] += 1
    except Exception as e:
        # Never log patient payloads, identifiers or raw exception messages.
        error = type(e).__name__
        if isinstance(e, AssertionError):
            error += ":" + str(e)
        else:
            from kehrnel.engine.domains.openehr.analytics.source import SourceError

            if isinstance(e, SourceError):
                msg = str(e)
                allowed = (
                    "Legacy local-index",
                    "Duplicate path",
                    "Missing parent",
                    "Unresolved archetype",
                    "Unresolved value",
                    "Key path",
                    "Conflicting source archetype identities",
                    "Conflicting",
                    "Source envelope",
                    "Required interpretation",
                    "A field",
                    "related clinical subject",
                    "List attachment",
                    "Sparse instance",
                    "A repeated",
                    "Multiple composition",
                    "Decoded root",
                    "Unapproved unit",
                    "Clinical time is missing",
                    "Newborn grain",
                    "Binding crosses",
                    "Clinical subject identity",
                    "configured clinical event",
                    "Invalid typed",
                    "Invalid numeric",
                    "Unexpected value type",
                    "Fact boundary",
                    "Binding crosses a repeat",
                )
                error += ":" + next((s for s in allowed if s in msg), "other")
        report["errors"][error] += 1
        report["error_templates"][name][error] += 1


def save():
    report["decoder_revision"] = decoder.revision
    report["rules_revision"] = converter.rules.revision
    report["observed_at"] = datetime.now(timezone.utc).isoformat()
    report["source_writes"] = 0
    report["target_writes"] = 0
    report["template_enumeration_limit"] = 200
    report["template_enumeration_complete"] = enumeration_complete
    report["matching_OPT_templates"] = sorted(
        set(report["templates"]) & set(constraints)
    )
    out.write_text(json.dumps(report, indent=2, sort_keys=True))


client = None
enumeration_complete = False
try:
    env = read_environment(args.env)
    client, _, source, _ = connect(env, target=False)
    config = json.loads(args.config.read_text())
    if config["source"].get("profile") != "ctti_ibm_legacy_v1":
        raise ValueError("This audit targets the CTTI legacy profile")
    converter = create_converter(env, source, config["rules"], config["source"])
    decoder = converter.decoder
    for i in range(32):
        query = {"_id": {"$gte": UUID(int=(2**128 * i // 32))}}
        for doc in (
            source.find(query).hint("_id_").sort("_id", 1).limit(32).max_time_ms(15000)
        ):
            audit(doc)
        if i % 8 == 7:
            save()
            print(
                json.dumps(
                    {
                        "phase": "uuid_windows",
                        "done": i + 1,
                        "compositions": report["counts"]["compositions"],
                        "decoded": report["counts"]["decoded"],
                        "rejected": sum(report["errors"].values()),
                    }
                ),
                flush=True,
            )
    # Enumerate distinct template names with one covered range seek per name.
    previous = None
    enumeration_complete = False
    for i in range(200):
        query = (
            {"template": {"$gt": previous}}
            if previous is not None
            else {"template": {"$gte": ""}}
        )
        row = next(
            source.find(query, {"_id": 0, "template": 1})
            .hint("template_1_creation_date_-1")
            .sort([("template", 1), ("creation_date", -1)])
            .limit(1)
            .max_time_ms(15000),
            None,
        )
        if row is None:
            enumeration_complete = True
            break
        previous = row["template"]
        templates.add(previous)
    report["counts"]["template_names_discovered"] = len(templates)
    for i, name in enumerate(sorted(templates)):
        for order in (-1, 1):
            for doc in (
                source.find({"template": name})
                .hint("template_1_creation_date_-1")
                .sort("creation_date", order)
                .limit(12)
                .max_time_ms(15000)
            ):
                audit(doc)
        if i % 5 == 4:
            save()
            print(
                json.dumps(
                    {
                        "phase": "template_windows",
                        "done": i + 1,
                        "compositions": report["counts"]["compositions"],
                        "decoded": report["counts"]["decoded"],
                        "rejected": sum(report["errors"].values()),
                    }
                ),
                flush=True,
            )
    save()
    print(
        json.dumps(
            {
                "report": str(out),
                "counts": report["counts"],
                "errors": report["errors"],
                "opt": report["opt"],
                "entry_types": report["entry_types"],
            }
        ),
        flush=True,
    )
except Exception as exc:
    print(json.dumps({"audit_failed": type(exc).__name__}), file=sys.stderr)
    raise SystemExit(2) from None
finally:
    if client is not None:
        client.close()
