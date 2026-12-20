import importlib.util
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]

def test_four_strategy_contract_pages_match_packs():
    spec = importlib.util.spec_from_file_location("references", ROOT / "scripts/generate_strategy_reference.py")
    module = importlib.util.module_from_spec(spec); spec.loader.exec_module(module)
    assert set(module.STRATEGIES) == {"openehr.rps_dual", "openehr.analytics", "snomedct.mongodb", "fhir.resource_store"}
    assert module.generate(check=True) == []

def test_navigation_is_platform_first_and_includes_only_requested_strategy_books():
    config = (ROOT / "docs/website/docusaurus.config.js").read_text()
    home = (ROOT / "docs/website/src/pages/index.js").read_text()
    sidebar = (ROOT / "docs/website/sidebars.js").read_text()
    assert "label: 'Demo'" not in config and "'/demo'" not in home
    assert "label: 'MCP'" in config
    for folder in ["strategies/openehr/rps-dual", "strategies/openehr/analytics", "strategies/snomedct/mongodb", "strategies/fhir/resource-store"]:
        assert folder in sidebar
    for folder in ["strategies/dicom", "strategies/contextobjects", "strategies/fhir/analytics-views", "strategies/fhir/patient-record"]:
        assert folder not in sidebar
