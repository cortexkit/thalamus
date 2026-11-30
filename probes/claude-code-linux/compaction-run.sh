#!/usr/bin/env bash
set -euo pipefail

# Run the compaction probe (`compaction_probe.py`) against the pinned Claude Code 2.1.318
# on a Linux machine, and pack what it recorded.
#
#   probes/claude-code-linux/compaction-run.sh OUT_TARBALL [scenario-prefix ...]
#
# This historical wrapper expects 2.1.318 under target/claude-code-linux-2.1.318/.
# fetch.sh no longer stages that version, so this wrapper cannot run from a clean
# checkout. To run scenarios with a separately staged 2.1.318 binary, pass its path
# to compaction_probe.py with --claude.
#
# The wrapper runs the scenarios named by prefix (all when none) and packs each
# scenario's `out/` folder, the per-scenario summaries and `summary-all.txt` into
# OUT_TARBALL. It also packs
# what the binary's own text says about the switches and the control requests the probe
# asks about (`binary-*.txt`), read with grep from the binary's embedded source.
here="$(cd "$(dirname "$0")" && pwd)"
root="$(cd "$here/../.." && pwd)"
if [[ $# -lt 1 ]]; then
    echo "Usage: $0 OUT_TARBALL [scenario-prefix ...]" >&2
    exit 2
fi
tarball="$(realpath -m "$1")"
shift
"$here/fetch.sh" >/dev/null
claude="$root/target/claude-code-linux-2.1.318/claude"
echo "claude binary: $("$claude" --version)"
sha256sum "$claude"
work="$(mktemp -d /tmp/cccompact.XXXXXX)"
echo "work dir: $work"
runs="$work/runs"
mkdir -p "$runs"

# The binary's text around what the questions name, for the report's quotes.
strings -n 6 "$claude" > "$work/strings.txt"
grep -o -E '.{0,300}(Unsupported control request|Unknown control request|unsupported control).{0,300}' \
    "$work/strings.txt" | head -20 > "$runs/binary-control-unsupported.txt" || true
grep -o -E '.{0,200}case"get_context_usage".{0,1500}' "$work/strings.txt" | head -5 \
    > "$runs/binary-control-cases.txt" || true
grep -o -E '.{0,400}(DISABLE_COMPACT also|compaction is switched off|not available in a headless).{0,400}' \
    "$work/strings.txt" | head -20 > "$runs/binary-compact-switches.txt" || true
grep -o -E '.{0,400}(blockingLimit|isAtBlockingLimit|blocking_limit).{0,400}' "$work/strings.txt" | head -30 \
    > "$runs/binary-blocking-limit.txt" || true
grep -o -E '.{0,400}disableSlashCommands.{0,400}' "$work/strings.txt" | head -20 \
    > "$runs/binary-disable-slash.txt" || true
rm -f "$work/strings.txt"

python3 "$here/compaction_probe.py" --claude "$claude" --out "$runs" --jobs "${JOBS:-2}" --only "$@"
mkdir -p "$(dirname "$tarball")"
# Keep a copy of the Thalamus plugin with the probe's compaction hook installed.
first="$(ls -d "$runs"/*/plugin | head -1)"
cp "$first/hooks/thalamus.mjs" "$runs/probe-mod-thalamus.mjs"
(cd "$work" && tar cJf "$tarball" --exclude='runs/*/session' --exclude='runs/*/project' --exclude='runs/*/plugin' runs)
ls -la "$tarball"
