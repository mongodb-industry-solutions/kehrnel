#!/usr/bin/env python3
"""Build the distributable offline handbook with only Python's standard library.

The source uses a deliberately small Markdown subset: headings, paragraphs, lists,
tables and fenced code. HTML is escaped. No network request or patient data read.
"""
from pathlib import Path
import argparse
import base64
import hashlib
import html
import io
import json
import re
import zipfile

ROOT = Path(__file__).resolve().parents[1]
SOURCE = ROOT / "docs/handbooks/openehr-analytics-integration.md"
OUTPUT = SOURCE.with_suffix(".html")
EXAMPLES = ROOT / "examples/openehr_analytics"


def sha(data):
    return hashlib.sha256(data).hexdigest()


def inline(value):
    snippets = []
    def code(match):
        snippets.append("<code>" + html.escape(match[1]) + "</code>")
        return f"\x00{len(snippets)-1}\x00"
    value = re.sub(r"`([^`]+)`", code, value)
    value = html.escape(value)
    value = re.sub(r"\*\*(.+?)\*\*", r"<strong>\1</strong>", value)
    return re.sub(r"\x00(\d+)\x00", lambda m: snippets[int(m[1])], value)


def render(source):
    lines = source.splitlines()
    result, navigation = [], []
    i, section = 0, False
    while i < len(lines):
        line = lines[i]
        if not line.strip() or line.startswith("# ") or line == "Healthcare Data Lab · Kehrnel · Python integration":
            i += 1
            continue
        if line.startswith("## "):
            if section: result.append("</section>")
            title = line[3:]
            number, label = title.split(" — ", 1)
            anchor = "chapter-" + number
            navigation.append((anchor, number, label))
            result.append(f'<section id="{anchor}" class="chapter" tabindex="-1"><div class="section-kicker">CHAPTER {number}</div><h2>{html.escape(label)}</h2>')
            section = True
            i += 1
        elif line.startswith("```"):
            lang, block = line[3:], []
            i += 1
            while i < len(lines) and not lines[i].startswith("```"):
                block.append(lines[i]); i += 1
            if i == len(lines): raise ValueError("Unclosed code block")
            code = html.escape("\n".join(block))
            result.append(f'<div class="code-block"><div class="code-toolbar"><span>{html.escape(lang or "text")}</span><button class="copy" type="button" aria-label="Copy code example">Copy</button></div><pre><code>{code}</code></pre></div>')
            i += 1
        elif line.startswith("| "):
            rows = []
            while i < len(lines) and lines[i].startswith("|"):
                cells = [c.strip() for c in lines[i].strip().strip("|").split("|")]
                if not all(re.fullmatch(r"[:\- ]+", c) for c in cells): rows.append(cells)
                i += 1
            head = "".join("<th scope=\"col\">" + inline(c) + "</th>" for c in rows[0])
            body = "".join("<tr>" + "".join("<td>" + inline(c) + "</td>" for c in row) + "</tr>" for row in rows[1:])
            result.append(f'<div class="table-scroll" tabindex="0" role="region" aria-label="Reference table"><table><thead><tr>{head}</tr></thead><tbody>{body}</tbody></table></div>')
        elif re.match(r"(?:- |\d+\. )", line):
            ordered = bool(re.match(r"\d+\. ", line))
            tag = "ol" if ordered else "ul"
            items = []
            while i < len(lines) and re.match(r"(?:- |\d+\. )", lines[i]):
                items.append("<li>" + inline(re.sub(r"^(?:- |\d+\. )", "", lines[i])) + "</li>")
                i += 1
            result.append(f'<{tag}>' + "".join(items) + f'</{tag}>')
        else:
            parts = []
            while i < len(lines) and lines[i].strip() and not re.match(r"^(?:## |```|\| |\d+\. |- )", lines[i]):
                parts.append(lines[i]); i += 1
            result.append("<p>" + inline(" ".join(parts)) + "</p>")
    if section: result.append("</section>")
    return "\n".join(result), navigation


def kit():
    files = {name: (EXAMPLES / name).read_bytes() for name in (
        "integration_walkthrough.py", "python_worker.py", "config.canonical.json", "composition.canonical.json", "approved_configuration.py", "deployment.example.json")}
    manifest_path = ROOT / "src/kehrnel/engine/strategies/openehr/analytics/manifest.json"
    pack = json.loads(manifest_path.read_text())
    files["operation-schemas.json"] = (json.dumps({"strategy": pack["id"], "version": pack["version"], "ops": pack["ops"]}, indent=2) + "\n").encode()
    files["README.md"] = b'''# openEHR analytics integration examples

Synthetic fixtures only. No credentials, real patient records or wheel included.
Install the delivered, tested kehrnel-core wheel with its mongo extra, then run:

    python integration_walkthrough.py

This performs no database I/O and checks paired values, unit conversion, retries,
prospective/historical rules, field removal, TTL and rejection of unsupported formulas.
Keep config.canonical.json and composition.canonical.json beside the script.

python_worker.py provides Python functions for batch and single-composition processing.
It requires approved pinned rules, source access, a prepared destination and secrets
resolved on each worker. It uses the existing Kehrnel converter and transaction writer.
The HTML handbook explains the full operating and API contract.

operation-schemas.json captures the installed strategy inputs at handbook build time.
Verify the actual runtime's manifest and the delivered wheel digest before integration.
CHECKSUMS.json identifies kit files and the library sources used for this snapshot;
it is an integrity aid, not a signed production release or a copy of those sources.
'''
    modules = ["converter.py", "projection.py", "rules.py", "authoring.py", "store.py", "jobs.py", "stream.py", "connections.py", "decoder.py", "profiles.py"]
    hashes = {name: sha((ROOT / "src/kehrnel/engine/domains/openehr/analytics" / name).read_bytes()) for name in modules}
    checksum = {"review_date": "2026-11-20", "strategy": pack["id"], "source_snapshot": hashes,
                "manifest_sha256": sha(manifest_path.read_bytes()), "handbook_source_sha256": sha(SOURCE.read_bytes()),
                "files": {name: sha(data) for name, data in files.items()}, "synthetic": True}
    files["CHECKSUMS.json"] = (json.dumps(checksum, indent=2) + "\n").encode()
    output = io.BytesIO()
    with zipfile.ZipFile(output, "w", zipfile.ZIP_DEFLATED) as archive:
        for name, data in sorted(files.items()):
            entry = zipfile.ZipInfo(name, (2026, 11, 20, 0, 0, 0))
            entry.compress_type = zipfile.ZIP_DEFLATED
            entry.external_attr = 0o644 << 16
            archive.writestr(entry, data)
    return output.getvalue(), checksum


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--check", action="store_true", help="Verify deterministic outputs without writing")
    args = parser.parse_args()
    body, navigation = render(SOURCE.read_text())
    payload, checksums = kit()
    template = (ROOT / "scripts/handbook_assets/analytics-template.html").read_text()
    nav = "".join(f'<a href="#{anchor}"><span>{number}</span>{html.escape(label)}</a>' for anchor, number, label in navigation)
    page = template.replace("@@NAV@@", nav).replace("@@BODY@@", body).replace("@@ZIP@@", base64.b64encode(payload).decode()).replace("@@DIGEST@@", checksums["handbook_source_sha256"][:16])
    if re.search(r"Accenture|/Users/|mongodb\+srv://[^<]|hdlk_", page, re.I):
        raise ValueError("Unexpected organization name, local path or credential-like content")
    for path, data in ((OUTPUT, page.encode()), (OUTPUT.with_name("openehr-analytics-example-kit.zip"), payload)):
        if args.check:
            if not path.exists() or path.read_bytes() != data: raise SystemExit("Regenerate " + str(path.relative_to(ROOT)))
        else:
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_bytes(data)
        print(f'{path.relative_to(ROOT)}: {len(data):,} bytes')
    print(f'{len(navigation)} chapters; offline assets embedded; source {checksums["handbook_source_sha256"][:16]}')


if __name__ == "__main__":
    main()
