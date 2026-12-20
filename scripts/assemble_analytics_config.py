#!/usr/bin/env python3
"""Assemble a self-contained strategy config from an executable proposal index.

This is offline packaging, not rule approval, activation or a MongoDB write.
"""

import argparse
from copy import deepcopy
import json
from pathlib import Path

from kehrnel.engine.domains.openehr.analytics.default_mapping import finalize_proposal
from kehrnel.engine.domains.openehr.analytics.rules import RuleSet


def assemble(base, proposals):
    index = json.loads((proposals / "index.json").read_text())
    rules, names = [], set()
    for item in index:
        name = item["template"]
        if name in names:
            raise ValueError(
                "An executable index must select one definition per template"
            )
        names.add(name)
        file = (proposals / item["file"]).resolve()
        if not file.is_relative_to(proposals.resolve()):
            raise ValueError("Proposal files must belong to the supplied directory")
        rule = finalize_proposal(json.loads(file.read_text()))
        if rule["catalog"]["templates"][0]["template_name"] != name:
            raise ValueError("Proposal template does not match the executable index")
        # Storage identity is reconstructed by RuleRevision; activation JSON uses revision.
        rule.pop("_id", None)
        rules.append(rule)
    if not rules:
        raise ValueError("The executable proposal index has no rules")
    RuleSet.compile(rules)
    config = deepcopy(base)
    config["rules"] = rules
    from jsonschema import Draft202012Validator

    schema = (
        Path(__file__).resolve().parents[1]
        / "src/kehrnel/engine/strategies/openehr/analytics/schema.json"
    )
    Draft202012Validator(json.loads(schema.read_text())).validate(config)
    return config


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--base",
        required=True,
        type=Path,
        help="Source/deployment settings; its example rules are replaced",
    )
    parser.add_argument(
        "--proposals",
        required=True,
        type=Path,
        help="Directory containing the executable index.json",
    )
    parser.add_argument(
        "--source-namespace", help="Explicit namespace for a different logical source"
    )
    parser.add_argument(
        "--output",
        required=True,
        type=Path,
        help="New file; never overwrites a configuration",
    )
    args = parser.parse_args()
    try:
        config = assemble(json.loads(args.base.read_text()), args.proposals)
        if args.source_namespace is not None:
            if not args.source_namespace.strip():
                raise ValueError("Source namespace must not be empty")
            config["source_namespace"] = args.source_namespace
        with args.output.open("x") as output:
            output.write(json.dumps(config, indent=2, ensure_ascii=False) + "\n")
    except (ValueError, FileExistsError) as exc:
        parser.error(str(exc))
    print(
        json.dumps(
            {
                "output": str(args.output),
                "templates": len(config["rules"]),
                "database_writes": False,
                "activated": False,
            }
        )
    )


if __name__ == "__main__":
    main()
