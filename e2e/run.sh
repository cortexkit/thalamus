#!/bin/bash
# Bring the hermetic stack up inside the container and leave it running.
#
# Everything lives under /state and /run/ck, both of which belong to this container
# alone, so a run cannot reach a real machine's data or configuration.
set -euo pipefail

export XDG_CONFIG_HOME=/state/config
export XDG_DATA_HOME=/state/data
# The daemon does not create this and dies at its first step without it, on an error
# about a lock file rather than about the missing directory.
export XDG_RUNTIME_DIR=/run/ck

# Function hooks are off unless asked for. The probe plugin in this image observes
# compactions and delegates them unchanged, so turning them on adds a record and changes
# nothing the other stages measure.
export CLAUDE_CODE_ENABLE_FUNCTION_HOOKS=1

mkdir -p "$XDG_CONFIG_HOME/cortexkit" "$XDG_DATA_HOME" "$XDG_RUNTIME_DIR" \
         /state/data/thalamus /state/work

# SUBC_CONFIG selects a variant, defaulting to the ordinary one. A drill that needs a
# different supervise set -- no historian, say -- then swaps configs without editing the
# image, which keeps the binaries under test identical between arms.
cp "/e2e/${SUBC_CONFIG:-subc.jsonc}" "$XDG_CONFIG_HOME/cortexkit/subc.jsonc"
cp /e2e/magic-context.jsonc "$XDG_CONFIG_HOME/cortexkit/magic-context.jsonc"
# Without this the shim advertises nothing, and the harness gets a session with no tools
# and no error to explain why.
cp /e2e/mcp.jsonc "$XDG_CONFIG_HOME/cortexkit/mcp.jsonc"

# The harness asks two startup questions the first time it sees a directory, and both
# are menus drawn with cursor positioning rather than plain text, so a driver cannot
# reliably read them and answering them blind types menu digits into whatever has focus.
# Recording the answers where the harness keeps them means the questions are never
# asked, which removes the problem instead of automating around it.
cat > "$HOME/.claude.json" <<JSON
{
  "hasCompletedOnboarding": true,
  "numStartups": 5,
  "customApiKeyResponses": { "approved": ["fake"], "rejected": [] },
  "bypassPermissionsModeAccepted": true,
  "projects": {
    "/state/work": { "hasTrustDialogAccepted": true, "projectOnboardingSeenCount": 5 }
  }
}
JSON

# The provider the whole stack talks to. Both the harness and the summariser reach it,
# by different routes and in different wire shapes.
mkdir -p /state/fake
FAKE_LOG=/state/fake/requests.jsonl \
FAKE_USAGE_STEP="${FAKE_USAGE_STEP:-12000}" \
  python3 /e2e/fake_anthropic.py 8899 &
FAKE_PID=$!

# Readiness rather than a sleep: a fixed wait is either too short on a slow machine or
# wasted on a fast one, and its failure looks like the daemon being broken.
#
# Probed with the interpreter already required to run the provider, so the check cannot
# fail for want of a tool that has nothing to do with what it is testing.
provider_up () {
  python3 - <<'PY' 2>/dev/null
import sys, urllib.request
try:
    urllib.request.urlopen("http://127.0.0.1:8899/", timeout=1).read()
except Exception:
    sys.exit(1)
PY
}
for _ in $(seq 1 50); do provider_up && break; sleep 0.2; done
provider_up || { echo "fake provider never came up"; exit 1; }

# It takes no arguments: the config is found through XDG, which is why those variables
# are exported above rather than passed.
ck-subc &
SUBC_PID=$!

# The connection file is the daemon's own signal that it is serving; waiting on it beats
# waiting on the process, which exists long before it is useful.
for _ in $(seq 1 100); do
  [ -f "$XDG_RUNTIME_DIR/subc-connection.json" ] && break
  sleep 0.2
done
[ -f "$XDG_RUNTIME_DIR/subc-connection.json" ] || { echo "daemon never wrote its connection file"; exit 1; }

echo "READY fake=$FAKE_PID subc=$SUBC_PID"
wait $SUBC_PID
