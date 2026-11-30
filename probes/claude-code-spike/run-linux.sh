#!/bin/bash
# Run the Claude Code 2.1.318 probe on a Linux machine.
#
# Installs @anthropic-ai/claude-code@2.1.318 from npm into a fresh temporary
# folder (nothing global), runs probe.py with the scenarios named on the
# command line (all when none), runs analyze.py over the result, and packs
# the output into a tarball.
#
#   probes/claude-code-spike/run-linux.sh OUT_TARBALL [scenario-prefix ...]
#
# Needs node/npm (>= 22) and python3 (>= 3.10). Needs network only for npm.
set -euo pipefail
if [ "$#" -eq 0 ]; then
    echo "usage: $0 OUT_TARBALL [scenario-prefix ...]" >&2
    exit 2
fi
HERE=$(cd "$(dirname "$0")" && pwd)
TARBALL=$(realpath -m "$1"); shift
WORK=$(mktemp -d /tmp/ccspike.XXXXXX)
echo "work dir: $WORK"
mkdir -p "$WORK/install"
(cd "$WORK/install" && npm init -y >/dev/null && npm install --no-audit --no-fund @anthropic-ai/claude-code@2.1.318 >/dev/null 2>&1)
CLAUDE=$(ls "$WORK"/install/node_modules/@anthropic-ai/claude-code-linux-*/claude | head -1)
echo "claude binary: $CLAUDE ($("$CLAUDE" --version))"
sha256sum "$CLAUDE"
ONLY=()
if [ $# -gt 0 ]; then ONLY=(--only "$@"); fi
python3 "$HERE/probe.py" --claude "$CLAUDE" --out "$WORK/runs" --jobs "${JOBS:-6}" "${ONLY[@]}"
python3 "$HERE/analyze.py" "$WORK/runs" > "$WORK/runs/analysis.txt" 2>&1 || echo "analyze.py failed (see analysis.txt)"
tail -n 40 "$WORK/runs/analysis.txt"
mkdir -p "$(dirname "$TARBALL")"
(cd "$WORK" && tar cJf "$TARBALL" runs)
ls -la "$TARBALL"
