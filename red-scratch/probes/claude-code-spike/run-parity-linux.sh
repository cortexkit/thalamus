#!/bin/bash
# Run the parity spikes against Claude Code 2.1.318 on a Linux machine:
# MCP tools/list_changed (scenarios mcp-*), a model switch from the mod's
# turn.step hook (stepmodel), and image and document blocks on stdin (media*).
#
# Supply an independently obtained and verified Claude Code 2.1.318 Linux
# binary as CLAUDE_BIN; the current Linux fetcher does not stage it. This runs
# probe.py with the named scenarios (the three families when none are named),
# runs analyze_parity.py over the result, and packs the output into a tarball.
#
#   CLAUDE_BIN=/path/to/claude probes/claude-code-spike/run-parity-linux.sh OUT_TARBALL [scenario-prefix ...]
#
# Needs python3 (>= 3.10).
set -euo pipefail
HERE=$(cd "$(dirname "$0")" && pwd)
TARBALL=$(realpath -m "${1:?give the output tarball path}"); shift
CLAUDE=$(realpath "${CLAUDE_BIN:?set CLAUDE_BIN to a verified Claude Code 2.1.318 Linux binary}")
VERSION=$("$CLAUDE" --version)
if [[ $VERSION != '2.1.318 (Claude Code)' ]]; then
    printf 'CLAUDE_BIN must report 2.1.318 (Claude Code); got %s\n' "$VERSION" >&2
    exit 2
fi
echo "claude binary: $VERSION"
sha256sum "$CLAUDE"
WORK=$(mktemp -d /tmp/ccparity.XXXXXX)
echo "work dir: $WORK"
if [ $# -eq 0 ]; then set -- mcp- stepmodel media; fi
python3 "$HERE/probe.py" --claude "$CLAUDE" --out "$WORK/runs" --jobs "${JOBS:-6}" --only "$@"
python3 "$HERE/analyze_parity.py" "$WORK/runs" > "$WORK/runs/analysis-parity.txt" 2>&1 \
    || echo "analyze_parity.py failed (see analysis-parity.txt)"
mkdir -p "$(dirname "$TARBALL")"
(cd "$WORK" && tar cJf "$TARBALL" runs)
ls -la "$TARBALL"
