#!/usr/bin/env python3
"""Package the maintained guides and four pack contracts for offline MCP clients."""
import argparse
import hashlib
import json
import re
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
WEB = ROOT / "docs/website/docs"
TARGET = ROOT / "src/kehrnel/api/mcp/documentation_bundle.json"
STRATEGIES = {
    "openehr.rps_dual": ("openehr/rps_dual", "openehr/rps-dual"),
    "openehr.analytics": ("openehr/analytics", "openehr/analytics"),
    "snomedct.mongodb": ("snomedct/mongodb", "snomedct/mongodb"),
    "fhir.resource_store": ("fhir/resource_store/specification", "fhir/resource-store"),
}

def build():
    sources = {}
    for name in ("intro.md", "strategies/overview.md", "strategies/status-and-roadmap.md"):
        sources[WEB / name] = None
    for folder in ("getting-started", "cli", "runtime", "mcp", "deployment", "api"):
        for path in (WEB / folder).rglob("*.md"):
            # Endpoint detail pages are included only for the four strategy families.
            if folder == "api" and any(part in str(path.relative_to(WEB)) for part in ("dicom", "fhir-preview")):
                continue
            sources[path] = None
    for strategy, (_, folder) in STRATEGIES.items():
        for path in (WEB / "strategies" / folder).rglob("*.md"):
            sources[path] = strategy
    for path in (ROOT / "docs").glob("openehr-analytics*.md"):
        sources[path] = "openehr.analytics"
    for path in (ROOT / "docs").glob("strategy-acceptance*.md"):
        sources[path] = None  # conformance suites and operation packs apply across strategies
    documents = []
    for path, strategy in sorted(sources.items()):
        text = path.read_text()
        title = re.search(r"^# (.+)$", text, re.M)
        relative = path.relative_to(ROOT).as_posix()
        slug = path.relative_to(WEB).with_suffix('').as_posix() if path.is_relative_to(WEB) else 'source/' + path.stem
        documents.append({"uri": "kehrnel://documentation/" + slug, "title": title.group(1) if title else path.stem,
                          "source": relative, "strategyId": strategy, "digest": hashlib.sha256(text.encode()).hexdigest(), "text": text})
    contracts = {}
    for strategy, (folder, _) in STRATEGIES.items():
        pack = ROOT / "src/kehrnel/engine/strategies" / folder
        contracts[strategy] = {name: json.loads((pack / (name + ".json")).read_text()) for name in ("manifest", "schema", "defaults", "spec")}
    data = {"documents": documents, "contracts": contracts}
    data["digest"] = hashlib.sha256(json.dumps(data, sort_keys=True).encode()).hexdigest()
    return json.dumps(data, ensure_ascii=False, indent=1) + "\n"

def generate(check=False):
    expected = build()
    if check:
        if not TARGET.exists() or TARGET.read_text() != expected:
            raise SystemExit("MCP documentation bundle is stale: run python scripts/generate_mcp_documentation.py")
    else:
        TARGET.write_text(expected)
    return json.loads(expected)

if __name__ == "__main__":
    parser = argparse.ArgumentParser(); parser.add_argument("--check", action="store_true")
    args = parser.parse_args(); bundle = generate(args.check)
    print(f"MCP documentation: {len(bundle['documents'])} guides, {len(bundle['contracts'])} strategies; bundle {bundle['digest'][:12]}.")
