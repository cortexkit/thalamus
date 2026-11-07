#!/bin/bash
# Run the parity spikes against Claude Code 2.1.318 on a Linux machine:
# MCP tools/list_changed (scenarios mcp-*), a model switch from the mod's
# turn.step hook (stepmodel), and image and document blocks on stdin (media*).
#
# Stages the pinned binary the way the host's real Claude Code tests do
# (probes/claude-code-linux/fetch.sh, checksum-checked), runs probe.py with the
# scenarios named on the command line (the three families when none), runs
# analyze_parity.py over the result, and packs the output into a tarball.
#
#   probes/claude-code-spike/run-parity-linux.sh OUT_TARBALL [scenario-prefix ...]
#
# Needs python3 (>= 3.10) and curl; network only to fetch the binary.
set -euo pipefail
HERE=$(cd "$(dirname "$0")" && pwd)
ROOT=$(cd "$HERE/../.." && pwd)
TARBALL=$(realpath -m "$1"); shift
"$ROOT/probes/claude-code-linux/fetch.sh" >/dev/null
CLAUDE="$ROOT/target/claude-code-linux-2.1.318/claude"
echo "claude binary: $("$CLAUDE" --version)"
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
