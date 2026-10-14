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
#   CK_THALAMUS_PLUGIN_DIR  the Thalamus compaction mod (default: the repository's
#                    claude-plugin/thalamus beside this script)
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

# The mod reads the gateway's owner-only credential through its filesystem primitive.
# Redirected gateways must name their state directory (or the exact credential path).
data_home="${XDG_DATA_HOME:-${HOME}/.local/share}"
export CK_THALAMUS_PLUGIN_SECRET_FILE="${CK_THALAMUS_PLUGIN_SECRET_FILE:-${AIPROXY_STATE_DIR:-${data_home}/cortexkit/thalamus/aiproxy-state}/plugin-auth.secret}"

# Native compaction stays enabled, and goes through the Thalamus compaction mod.
#
# Disabling it at the source costs more than it saves: the harness keeps its OWN full
# copy of the conversation and decides from that copy whether a turn will fit, so a long
# session walks into its own ceiling and refuses to send at all, however well the wire
# is folded.
#
# But the harness's own summarizer must not run on a managed conversation: it would
# replace source history the gateway's step ledger keeps by identity, so the gateway
# refuses a managed summary request (503, managed_summary_requires_compaction_hook).
# The paired mod answers Claude Code's session.compact hook instead: it asks the
# gateway's loopback endpoint for Magic Context's exact replacement and installs it, or
# skips and keeps history. It is loaded for every launch; without it compaction would
# only ever be refused.
#
# CK_THALAMUS_PLUGIN_DIR overrides where the mod lives; by default it is the copy beside
# this script in the repository.
script_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
plugin_dir="${CK_THALAMUS_PLUGIN_DIR:-${script_dir}/../claude-plugin/thalamus}"
if [ ! -f "${plugin_dir}/.claude-plugin/plugin.json" ]; then
  echo "ck-claude: the Thalamus compaction mod is missing at ${plugin_dir};" \
    "set CK_THALAMUS_PLUGIN_DIR to the claude-plugin/thalamus directory" >&2
  exit 1
fi

export CLAUDE_CODE_ENABLE_FUNCTION_HOOKS=1

# Merge our header into any existing ANTHROPIC_CUSTOM_HEADERS (newline-separated).
instance_header="x-ck-instance: ${instance_token}"
if [ -n "${ANTHROPIC_CUSTOM_HEADERS:-}" ]; then
  export ANTHROPIC_CUSTOM_HEADERS="${ANTHROPIC_CUSTOM_HEADERS}
${instance_header}"
else
  export ANTHROPIC_CUSTOM_HEADERS="${instance_header}"
fi

exec claude --plugin-dir "${plugin_dir}" "$@"
