#!/usr/bin/env bash
# Runs the complete pinned catalogue in parallel, without maintaining case lists.
# A short inventory job in the first checkout builds the existing inventory example
# once. Its public CASES length checks that every printed catalogue row was read;
# parsing Rust source instead would silently miss changes to the published kit.
set -euo pipefail
umask 077

if [[ $# -lt 1 || $# -gt 2 ]]; then
    echo "Usage: $0 <full commit sha> [shards]" >&2
    exit 2
fi
sha="$1"
shards="${2-6}"
# What each job states as its memory, in GiB. The build server books a job's stated
# memory, and it runs out of memory to book long before it runs out of processors, so a
# smaller statement lets more shards run at once. A shard has peaked at 8.8 GiB at most,
# and the server lets a job use half as much again as it states.
memory="${KIT_SHARD_MEMORY_GIB:-10}"
here="$(cd "$(dirname "$0")" && pwd -P)"
shard_root="${KIT_SHARD_ROOT:-$here/../../target/kit-worktrees}"
subconscious="${KIT_SUBCONSCIOUS_CHECKOUT:-$here/../../../subconscious}"
helper="$here/kit_shards.py"
gaps="$here/known-adapter-gaps.txt"
for executable in git python3 ck; do
    if ! command -v "$executable" >/dev/null; then
        echo "kit-shards: required command not found: $executable" >&2
        exit 2
    fi
done
# Inspect every destination before changing even the first checkout.
python3 "$helper" preflight "$sha" "$shards" "$shard_root" "$subconscious" "$gaps"
sha="$(git rev-parse --verify "$sha^{commit}")"
subconscious="$(cd "$subconscious" && pwd -P)"
subconscious_name="$(basename "$subconscious")"
mkdir -p "$shard_root"
shard_root="$(cd "$shard_root" && pwd -P)"
logs="$(mktemp -d "${TMPDIR:-/tmp}/thalamus-kit-shards.XXXXXX")"
echo "Kit shard logs: $logs"
cp "$gaps" "$logs/known-adapter-gaps.txt"

worktrees=()
for ((index=1; index<=shards; index++)); do
    checkout="$shard_root/thalamus-kitshard-$index"
    if [[ -e "$checkout" ]]; then
        if [[ -n $(git -C "$checkout" status --porcelain --untracked-files=no) ]]; then
            echo "kit-shards: worktree has tracked changes: $checkout" >&2
            exit 1
        fi
        git -C "$checkout" checkout --detach "$sha"
    else
        git worktree add --detach "$checkout" "$sha"
    fi
    worktrees+=("$checkout")
done

printf -v quoted_sha '%q' "$sha"
# Build first, then print with Cargo silent: Cargo's progress lines go to the error
# stream, and one landing in the middle of a catalogue row would spoil that row.
# The two streams are also kept apart here, for the same reason.
inventory_manifest=probes/harness-llm-runner-conformance/Cargo.toml
inventory_command="set -euo pipefail; export CARGO_NET_OFFLINE=false; test \"\$(git rev-parse HEAD)\" = $quoted_sha; cargo build --locked --manifest-path $inventory_manifest --example inventory >&2; cargo run --quiet --locked --manifest-path $inventory_manifest --example inventory"
if ! ck motor run --vcpus 8 --memory "$memory" --net --timeout 5400 --sibling "$subconscious" \
    --cwd "${worktrees[0]}" -- "$inventory_command" \
    >"$logs/inventory.log" 2>"$logs/inventory.err"; then
    echo "kit-shards: inventory job failed; see $logs/inventory.err" >&2
    exit 1
fi
python3 "$helper" split "$logs/inventory.log" "$shards" "$logs"

# Send the collector with the job so older commits need no launcher files.
printf -v collector '%q' "$(<"$helper")"
printf -v sibling '%q' "../$subconscious_name"
# KIT_LOADER=1 runs every case with the OpenCode plugin behind its fixed loader, the way
# a production build staged with STAGE_LOADERS=1 runs it.
loader=''
if [[ -n "${KIT_LOADER:-}" ]]; then
    loader='export KIT_LOADER=1'
fi
# KIT_HOST picks the host the shards run (OpenCode 2 when unset). To run several hosts at
# once, give each its own KIT_SHARD_ROOT.
printf -v host '%q' "${KIT_HOST:-opencode2}"
# KIT_OPENCODE_VERSION picks the OpenCode 2 release the shards fetch (2.5.1 when unset).
opencode=''
if [[ -n "${KIT_OPENCODE_VERSION:-}" ]]; then
    printf -v opencode 'export KIT_OPENCODE_VERSION=%q' "$KIT_OPENCODE_VERSION"
fi
pids=()
for ((index=1; index<=shards; index++)); do
    cases="$(<"$logs/cases-$index.txt")"
    commas="${cases//[^,]/}"
    case_count=$((${#commas}+1))
    printf -v selected '%q' "$cases"
    inner="$(printf '%s\n' \
        'set -euo pipefail' \
        "test \"\$(git rev-parse HEAD)\" = $quoted_sha" \
        "export CARGO_NET_OFFLINE=false KIT_HOST=$host" \
        "$loader" \
        "$opencode" \
        "KIT_SUBCONSCIOUS_SOURCE=\"\$(cd $sibling && pwd -P)\"; export KIT_SUBCONSCIOUS_SOURCE" \
        'export TMPDIR="${TMPDIR:-/tmp}"' \
        'LINUX_FILTERED_EVIDENCE="$(mktemp -d "$TMPDIR/thalamus-kitshard.XXXXXX")"; export LINUX_FILTERED_EVIDENCE' \
        "export KIT_CASES=$selected KIT_CASES_MAX=$case_count" \
        'echo "Remote evidence: $LINUX_FILTERED_EVIDENCE"' \
        'cargo fetch --locked --manifest-path probes/harness-llm-runner-conformance/Cargo.toml' \
        'set +e' \
        'bash probes/harness-llm-runner-conformance/filtered-kit.sh 2>&1 | tee "$LINUX_FILTERED_EVIDENCE/filtered-kit.log"' \
        'statuses=("${PIPESTATUS[@]}")' \
        'set -e' \
        'test "${statuses[1]}" = 0' \
        "python3 -c $collector collect \"\$LINUX_FILTERED_EVIDENCE\" \"\$LINUX_FILTERED_EVIDENCE/filtered-kit.log\" \"\${statuses[0]}\"")"
    echo "Submitting shard $index at $sha; log: $logs/shard-$index.log"
    ck motor run --vcpus 8 --memory "$memory" --net --timeout 5400 --sibling "$subconscious" \
        --cwd "${worktrees[index-1]}" -- "$inner" >"$logs/shard-$index.log" 2>&1 &
    pids+=("$!")
done

# Wait for every submission even if an earlier shard failed, so no background job
# outlives a normal launcher exit and each failure retains its own evidence.
for ((index=1; index<=shards; index++)); do
    if wait "${pids[index-1]}"; then
        status=0
    else
        status=$?
    fi
    printf '%s\n' "$status" >"$logs/shard-$index.exit"
done
python3 "$helper" summarize "$logs" "$sha" "$logs/known-adapter-gaps.txt"
printf 'KIT_SHARDS_OK %s%s%s\n' "$sha" "${KIT_LOADER:+ loader=on}" "${KIT_OPENCODE_VERSION:+ opencode=$KIT_OPENCODE_VERSION}"
