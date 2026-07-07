#!/usr/bin/env bash
# ck-claude — launch Claude Code through the ai-proxy with a per-launch instance token.
#
# The ai-proxy compacts Claude Code's requests transparently. For magic-context's
# ctx_* MCP tools to resolve THIS launch's conversation (MCP calls carry no
# conversation identity of their own), every launch needs a stable token that rides
# both the MCP shim's environment and the provider requests. This wrapper mints one
# UUID per launch and exposes it two ways:
#
#   - CK_INSTANCE_TOKEN (env): inherited by the subc-mcp shim, which Claude Code spawns
#     as a child process. The shim presents it at route-bind so magic-context's on_bind
#     captures it.
#   - x-ck-instance (header, via ANTHROPIC_CUSTOM_HEADERS): Claude Code attaches it to
#     every /v1/messages request. The proxy reads it to map the token to this
#     conversation, and STRIPS it before forwarding upstream (it never reaches
#     Anthropic).
#
# The token is opaque: the proxy validates it only for store-key safety, never parses
# it as a UUID, so this minting scheme can change without a proxy change.
#
# Usage:  ck-claude [any claude args...]
# Env:
#   AIPROXY_LISTEN   proxy listen spec (default 127.0.0.1:8377), used to point
#                    ANTHROPIC_BASE_URL at the proxy.
set -euo pipefail

# Mint a per-launch token. Prefer uuidgen; fall back to /proc-independent randomness.
if command -v uuidgen >/dev/null 2>&1; then
  instance_token="$(uuidgen | tr '[:upper:]' '[:lower:]')"
else
  # RFC-4122-ish v4 from urandom (lowercase hex with dashes).
  instance_token="$(
    od -An -tx1 -N16 /dev/urandom \
      | tr -d ' \n' \
      | sed -E 's/(.{8})(.{4})(.{4})(.{4})(.{12})/\1-\2-\3-\4-\5/'
  )"
fi

# Point Claude Code at the proxy's loopback listener.
listen="${AIPROXY_LISTEN:-127.0.0.1:8377}"
# A bare port means loopback.
case "$listen" in
  *:*) base_host="$listen" ;;
  *)   base_host="127.0.0.1:$listen" ;;
esac

export CK_INSTANCE_TOKEN="$instance_token"
export ANTHROPIC_BASE_URL="http://${base_host}"

# Disable Claude Code's native auto-compaction. The proxy holds the compaction
# boundary (magic-context rewrites the request in flight); if Claude Code also
# compacts on its own it fights that virtual boundary and rewrites the array
# in place under the same session id — a non-prefix change the proxy would have
# to absorb as a lineage switch. DISABLE_AUTO_COMPACT is the gate the 2.1.187
# binary reads in its auto-compaction enable check (leaves manual /compact alone).
export DISABLE_AUTO_COMPACT=1

# Merge our header into any existing ANTHROPIC_CUSTOM_HEADERS (newline-separated).
instance_header="x-ck-instance: ${instance_token}"
if [ -n "${ANTHROPIC_CUSTOM_HEADERS:-}" ]; then
  export ANTHROPIC_CUSTOM_HEADERS="${ANTHROPIC_CUSTOM_HEADERS}
${instance_header}"
else
  export ANTHROPIC_CUSTOM_HEADERS="${instance_header}"
fi

exec claude "$@"
