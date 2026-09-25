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
#   THALAMUS_PLUGIN_DIR  the Thalamus Claude Code plugin to load (default: the
#                    repository's claude-plugin/thalamus beside this script).
set -euo pipefail

# Locate the repository through any symlink this script was installed as.
source_path="${BASH_SOURCE[0]}"
while [ -L "$source_path" ]; do
  link="$(readlink "$source_path")"
  case "$link" in
    /*) source_path="$link" ;;
    *)  source_path="$(dirname "$source_path")/$link" ;;
  esac
done
script_dir="$(cd "$(dirname "$source_path")" && pwd)"
plugin_dir="${THALAMUS_PLUGIN_DIR:-$script_dir/../claude-plugin/thalamus}"
if [ ! -f "$plugin_dir/hooks/hooks.json" ]; then
  echo "ck-claude: no Thalamus plugin at $plugin_dir" >&2
  exit 1
fi
plugin_dir="$(cd "$plugin_dir" && pwd)"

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

# Native compaction stays ENABLED, and runs through the Thalamus plugin's hook.
#
# The harness keeps its OWN full copy of the conversation and decides from that copy
# whether a turn will fit. Shrinking the request on the wire does nothing for that copy,
# so with compaction disabled a long session walks into its own ceiling and refuses to
# send at all. So Claude Code compacts at its own threshold, but the plugin's
# `session.compact` function hook replaces the summary with a cut: it asks the gateway
# where Magic Context's fold boundary is and keeps everything after it, so nothing is
# dropped that Magic Context does not already hold. The gateway refuses a summary
# request outright, because one arriving means the hook is not running.
#
# Function hooks are still behind this switch in Claude Code, and the plugin is loaded
# from the repository rather than installed, so both are passed on every launch.
export CLAUDE_CODE_ENABLE_FUNCTION_HOOKS=1

# Merge our header into any existing ANTHROPIC_CUSTOM_HEADERS (newline-separated).
instance_header="x-ck-instance: ${instance_token}"
if [ -n "${ANTHROPIC_CUSTOM_HEADERS:-}" ]; then
  export ANTHROPIC_CUSTOM_HEADERS="${ANTHROPIC_CUSTOM_HEADERS}
${instance_header}"
else
  export ANTHROPIC_CUSTOM_HEADERS="${instance_header}"
fi

exec claude --plugin-dir "$plugin_dir" "$@"
