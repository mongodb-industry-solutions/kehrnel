# Kehrnel documentation

The published guide covers **openEHR RPS Dual, openEHR Analytics, SNOMED CT and
FHIR Resource Store**. Start at [the guide introduction](website/docs/intro.md).

- [Runtime context, data stores and releases](website/docs/runtime/context-and-stores.md)
- [API, CLI and MCP coverage](website/docs/runtime/interfaces.md)
- [MCP tools and permissions](website/docs/mcp/overview.md)
- [Strategy catalog](website/docs/strategies/overview.md)
- [Analytics integration](openehr-analytics-integration.md)
- [Analytics serving](openehr-analytics-serving.md)
- [Analytics rules](openehr-analytics-rule-reference.md)
- [Strategy acceptance: conformance and performance evidence](strategy-acceptance.md) and its [release 1 design](strategy-acceptance-release-1-design.md)

Run `python scripts/generate_strategy_reference.py --check` to detect drift from
the four pack manifests, schemas and defaults. Build the guide with
`npm run build` in `docs/website`; the API serves that build at `/guide/`.

Other historical source documents remain in this folder but are outside the
current published strategy documentation scope.

MCP packages these maintained guides and all four strategy contracts for offline discovery.
Regenerate with `python scripts/generate_mcp_documentation.py`; validate with `--check`.
