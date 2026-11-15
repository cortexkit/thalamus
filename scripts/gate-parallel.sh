#!/usr/bin/env bash
# The launcher only prepares checkouts and submits Linux jobs; it builds nothing here.
set -euo pipefail
if [[ $# -lt 1 || $# -gt 2 ]]; then
    echo "Usage: $0 <full commit sha> [subconscious checkout]" >&2
    exit 2
fi
here="$(cd "$(dirname "$0")" && pwd -P)"
exec python3 "$here/gate_parallel.py" "$1" \
    "${2:-$HOME/Work/Projects/CortexKit/subconscious}" \
    "${GATE_PART_ROOT:-$HOME/Work/Projects/CortexKit-scratch}"
