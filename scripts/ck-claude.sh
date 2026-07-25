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

# Disable ALL native Claude Code compaction. The proxy holds the compaction
# boundary (magic-context rewrites the request in flight); any native compaction —
# automatic OR a user-typed manual /compact — rewrites the array in place under a
# stable session id, a non-prefix change that fights the virtual boundary. Manual
# /compact is the SAME hazard class as auto, so we disable both: an MC-driven
# session should have no native rewrite path at all. DISABLE_COMPACT is the broad
# gate in the 2.1.187 binary (covers manual + auto); DISABLE_AUTO_COMPACT would
# leave manual /compact live, which we do not want here.
#
# CK_CAPTURE_NATIVE_COMPACTION deliberately reopens both, for one purpose: capturing
# what a native compaction request looks like on the wire. Recognising that request is
# a prerequisite for ever handling it, and it cannot be specified from a description --
# the gateway has to match real bytes, and mistaking an ordinary request for a
# compaction one would answer a person's actual question with a canned summary. No such
# request has ever reached this gateway, precisely because of the export below, so
# capture mode is the only way those bytes come into existence.
#
# It is a separate opt-in rather than a way to unset the export, so enabling it is
# always deliberate: a stray value already sitting in an inherited environment cannot
# reach it, and every ordinary launch behaves exactly as before.
if [ -n "${CK_CAPTURE_NATIVE_COMPACTION:-}" ]; then
  # Capture mode against the canonical port would let the first native compaction in
  # this system's history land on real conversations, rewriting their history in place
  # while the gateway is serving a boundary for them. The script already knows both
  # values, so it refuses the combination outright rather than documenting it.
  case "$base_host" in
    *:8378)
      echo "ck-claude: refusing to capture native compaction against the canonical port ${base_host}." >&2
      echo "           Native compaction rewrites a live conversation's history in place." >&2
      echo "           Point AIPROXY_LISTEN at a development port before enabling capture mode." >&2
      exit 64
      ;;
  esac
  echo "ck-claude: NATIVE COMPACTION ENABLED for capture; routing to ${base_host}." >&2
  echo "           This session's history will be rewritten in place when it compacts." >&2
  echo "           Unset CK_CAPTURE_NATIVE_COMPACTION to restore normal operation." >&2
else
  export DISABLE_COMPACT=1
fi

# Merge our header into any existing ANTHROPIC_CUSTOM_HEADERS (newline-separated).
instance_header="x-ck-instance: ${instance_token}"
if [ -n "${ANTHROPIC_CUSTOM_HEADERS:-}" ]; then
  export ANTHROPIC_CUSTOM_HEADERS="${ANTHROPIC_CUSTOM_HEADERS}
${instance_header}"
else
  export ANTHROPIC_CUSTOM_HEADERS="${instance_header}"
fi

exec claude "$@"
