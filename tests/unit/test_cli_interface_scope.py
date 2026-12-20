import json
from typer.testing import CliRunner
import kehrnel.cli.unified as cli

runner = CliRunner()

def test_scoped_run_forwards_exact_slot_store(monkeypatch):
    seen = {}
    def http(method, url, key, **kwargs):
        seen.update(kwargs)
        return 200, b'{"ok":true}', "application/json"
    monkeypatch.setattr(cli, "_http_raw", http)
    monkeypatch.setenv("KEHRNEL_CLI_PLAIN", "1")
    result = runner.invoke(cli.app, ["run", "analytics_query", "--env", "tenant", "--slot", "openehr:analytics", "--data-store", "store-2", "--runtime-url", "http://localhost:8080"])
    assert result.exit_code == 0, result.output
    assert seen["headers"]["x-kehrnel-strategy"] == "openehr:analytics"
    assert seen["headers"]["x-kehrnel-data-store"] == "store-2"
    assert json.loads(seen["body"])["domain"] == "openehr:analytics"

def test_generic_api_uses_scope_and_rejects_other_environment(monkeypatch):
    seen = {}
    def http(method, url, key, **kwargs):
        seen.update(kwargs)
        return 200, b'{"ok":true}', "application/json"
    monkeypatch.setattr(cli, "_http_raw", http)
    args = ["api", "request", "GET", "/environments/tenant/activations", "--env", "tenant", "--slot", "openehr:rps", "--data-store", "store-1", "--runtime-url", "http://localhost:8080"]
    assert runner.invoke(cli.app, args).exit_code == 0
    assert seen["headers"]["x-kehrnel-env"] == "tenant"
    args[3] = "/environments/other/activations"
    assert runner.invoke(cli.app, args).exit_code != 0

def test_stdio_bridge_preserves_one_json_message_per_line(monkeypatch):
    seen = {}
    def http(method, url, key, **kwargs):
        seen.update(kwargs)
        return 200, b'{"jsonrpc":"2.0","id":1,"result":{"tools":[]}}', "application/json"
    monkeypatch.setattr(cli, "_http_raw", http)
    result = runner.invoke(cli.app, ["mcp", "serve", "--env", "tenant", "--read-only", "--runtime-url", "http://localhost:8080"], input='{"jsonrpc":"2.0","id":1,"method":"tools/list"}\n')
    assert result.exit_code == 0, result.output
    assert len(result.stdout.splitlines()) == 1
    assert json.loads(result.stdout)["result"]["tools"] == []
    assert seen["headers"]["x-hdl-access"] == "read-only"
    assert seen["timeout"] > 120


def test_stdio_parse_errors_are_single_protocol_lines_and_notifications_are_silent(monkeypatch):
    monkeypatch.setattr(cli, "_http_raw", lambda *args, **kwargs: (202, b"", "application/json"))
    result = runner.invoke(cli.app, ["mcp", "serve", "--env", "tenant", "--runtime-url", "http://localhost:8080"], input='invalid\n{"jsonrpc":"2.0","method":"notifications/initialized"}\n')
    assert result.exit_code == 0, result.output
    assert len(result.stdout.splitlines()) == 1
    assert json.loads(result.stdout)["error"]["code"] == -32700
