# Read-only MCP metadata

`POST /mcp` implements stateless Streamable HTTP with MCP `2025-06-18`.
Use the existing `X-API-Key` and `x-kehrnel-env` headers. Environment scopes are
checked on every request. HDL forwards its OAuth or agent-token sessions through
this endpoint using the environment's server-side Kehrnel credential.

The explicit tool allowlist contains `kehrnel_list_activations` (up to 20 slots)
and `kehrnel_describe_strategy` (one active slot, up to 100 operation names).
Results cite the activated strategy version and manifest digest. They omit
configuration values, database names, connection bindings and patient records.
Operation names in descriptions are documentation; they do not grant tool access.
Queries and writes are not exposed. Data-store identifiers and purposes are
metadata; inspecting them does not select or mutate a store or its release pin.

No session ID is issued. A supplied session ID receives 404 so the client can
initialize again. `GET` is unsupported; `DELETE` without a session returns 204.
Request bodies are limited to 16 KiB and tool outputs to 64 KiB. Tool arguments
use closed JSON schemas; unknown methods, tools, parameters, cross-environment
requests and untrusted browser origins fail closed. The existing application
API-key authentication and rate limits also apply.

Validate offline with `python -m pytest tests/unit/test_mcp_metadata.py`.
Local stdio and governed data-query tools are not implemented by this adapter.
