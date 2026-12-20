# Kehrnel MCP

The maintained protocol, tools, scope and permission reference is
[the published MCP guide](website/docs/mcp/overview.md). The adapter is stateless;
it exposes metadata and reviewed reads by default, and delegates explicitly
enabled native operation/API tools to the same authenticated HTTP handlers.
HDL-issued agent connections remain read-only. Packaged documentation tools/resources
and complete contracts for the four strategies are available before activation.

Offline validation:

```bash
PYTHONPATH=src python -m pytest tests/unit/test_mcp_metadata.py tests/unit/test_mcp_execution.py tests/unit/test_cli_interface_scope.py
```
