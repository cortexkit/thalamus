#!/usr/bin/env bash
# ck-claude — launch Claude Code through the thalamus gateway with a per-launch token.
#
# The gateway manages Claude Code's conversation context transparently. For
# magic-context's ctx_* MCP tools to resolve THIS launch's conversation (MCP calls
# carry no conversation identity of their own), every launch needs a stable token that
# rides both the MCP shim's environment and the provider requests. This wrapper mints
# one UUID per launch and exposes it two ways:
#
#   - CK_INSTANCE_TOKEN (env): inherited by the subc-mcp shim, which Claude Code spawns
#     as a child process. The shim presents it at route-bind so magic-context's on_bind
#     captures it.
#   - x-ck-instance (header, via ANTHROPIC_CUSTOM_HEADERS): Claude Code attaches it to
#     every /v1/messages request. The gateway reads it to map the token to this
#     conversation, and STRIPS it before relaying upstream (it never reaches
#     Anthropic).
#
# The token is opaque: the gateway validates it only for store-key safety, never parses
# it as a UUID, so this minting scheme can change without a gateway change.
#
# Usage:  ck-claude [any claude args...]
# Env:
#   AIPROXY_LISTEN   gateway listen spec (default 127.0.0.1:8378 — the prod canonical
#                    port), used to point ANTHROPIC_BASE_URL at the gateway. Dev rigs
#                    pin a nonstandard port EXPLICITLY (e.g. 8377); the default points
#                    at prod so a bare invocation never silently routes to a rig.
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
listen="${AIPROXY_LISTEN:-127.0.0.1:8378}"
# A bare port means loopback.
case "$listen" in
  *:*) base_host="$listen" ;;
  *)   base_host="127.0.0.1:$listen" ;;
esac

export CK_INSTANCE_TOKEN="$instance_token"
export ANTHROPIC_BASE_URL="http://${base_host}"

# Native compaction is left ENABLED, deliberately.
#
# It used to be disabled here. The gateway holds a compaction boundary of its own, and a
# native compaction rewrites the harness's array in place under a stable session id --
# a non-prefix change the gateway could not follow, so it was shut off at the source.
#
# That is no longer true, and leaving it off costs more than it saves. The gateway now
# recognises a summary request and passes it through untouched, then treats the replaced
# history as descending from the conversation it came from, so the new conversation
# inherits the old one's compartments instead of starting empty.
#
# What disabling it actually caused: the harness keeps its OWN full copy of the
# conversation and decides from that copy whether a turn will fit. Shrinking the request
# on the wire does nothing for that copy, so a long session walked into its own ceiling
# and refused to send at all -- a wall no amount of reclaim can move, and one that gets
# WIDER the better the folding works, since the wire looks healthy throughout.

# Merge our header into any existing ANTHROPIC_CUSTOM_HEADERS (newline-separated).
instance_header="x-ck-instance: ${instance_token}"
if [ -n "${ANTHROPIC_CUSTOM_HEADERS:-}" ]; then
  export ANTHROPIC_CUSTOM_HEADERS="${ANTHROPIC_CUSTOM_HEADERS}
${instance_header}"
else
  export ANTHROPIC_CUSTOM_HEADERS="${instance_header}"
fi

exec claude "$@"
