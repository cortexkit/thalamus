#!/bin/bash
# Real-model check for the Claude Code 2.1.318 spike. Run it on your own
# machine, where Claude Code is installed and signed in. It costs a few small
# Haiku requests.
#
#   probes/claude-code-spike/real-haiku.sh            (uses `claude` on PATH)
#   CLAUDE_BIN=/path/to/claude probes/claude-code-spike/real-haiku.sh
#
# What it does:
#   * makes a scratch folder (mktemp) and runs Claude Code there, with model
#     claude-haiku-5-5 and the context capped at 100,000 tokens
#     (`--autocompact 100k`);
#   * loads the spike's mod only through --plugin-dir (a copy in the scratch
#     folder); nothing is installed into ~/.claude/skills or ~/.claude/plugins;
#   * points ANTHROPIC_BASE_URL at recording_proxy.py, a local pass-through to
#     the real API that records each request and response. The proxy masks
#     known credential headers but does not redact paths, other headers or bodies;
#   * runs one stream-json session of four prompts: a Bash `echo` tool call,
#     a one-word reply, `/compact` (answered by the mod, so no summary request
#     is made), and another one-word reply. Only `Bash(echo:*)` is allowed.
#
# What it measures, and why the offline stand-in could not:
#   1. Whether Claude Code sends your real sign-in through ANTHROPIC_BASE_URL
#      and the API accepts it (a gateway in front of Claude Code depends on
#      this); which credential kind is sent. The stand-in used a dummy API key.
#   2. Whether selected request-body fields contain email-like strings and
#      which metadata.user_id fields are set in the first main request;
#   3. Whether the session journal has matching api-request entries for the
#      main requests and rebuilds their messages, even with real feature flags
#      and real thinking blocks. The stand-in ran with non-essential traffic off
#      and fake thinking signatures.
#   4. Prompt-cache use across requests (cache_read_input_tokens), which only
#      the real API reports.
#   5. That the real API accepts the history the mod writes at /compact.
#   6. The effective auto-compaction window for Haiku 5.5 with your account.
#
# The report and scratch records can contain private data; do not commit them.
# Claude Code writes the session file below <config dir>/projects/. The report
# looks for the file using the session ID and prints its path if found.
set -euo pipefail
HERE=$(cd "$(dirname "$0")" && pwd)
CLAUDE=${CLAUDE_BIN:-$(command -v claude || true)}
if [ -z "$CLAUDE" ]; then echo "claude not found; set CLAUDE_BIN" >&2; exit 2; fi
VERSION=$("$CLAUDE" --version 2>/dev/null || true)
echo "claude: $CLAUDE ($VERSION)"
case "$VERSION" in
  2.1.318*) ;;
  *) echo "this check is written for Claude Code 2.1.318; found '$VERSION'." >&2
     if [ "${ALLOW_OTHER_VERSION:-0}" != "1" ]; then echo "set ALLOW_OTHER_VERSION=1 to run anyway" >&2; exit 2; fi ;;
esac
SCRATCH=$(mktemp -d "${TMPDIR:-/tmp}/ccspike-real.XXXXXX")
echo "scratch folder: $SCRATCH"
cp -R "$HERE/mod" "$SCRATCH/mod"
mkdir -p "$SCRATCH/proxy" "$SCRATCH/cwd"
UPSTREAM=${ANTHROPIC_BASE_URL:-https://api.anthropic.com}
python3 "$HERE/recording_proxy.py" --out "$SCRATCH/proxy" --upstream "$UPSTREAM" \
  --port-file "$SCRATCH/proxy/port" &
PROXY=$!
trap 'kill $PROXY 2>/dev/null || true' EXIT
for _ in $(seq 1 50); do [ -s "$SCRATCH/proxy/port" ] && break; sleep 0.1; done
PORT=$(cat "$SCRATCH/proxy/port")
echo "recording proxy on 127.0.0.1:$PORT -> $UPSTREAM"
python3 "$HERE/real_haiku.py" --claude "$CLAUDE" --scratch "$SCRATCH" --proxy-port "$PORT"
