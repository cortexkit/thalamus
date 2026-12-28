#!/usr/bin/env bash
# Run the published selected-turn cases with the writer enabled in a disposable build.
set -euo pipefail
umask 077

root=$(cd "$(dirname "$0")/../.." && pwd)
cd "$root"
export KIT_SUBCONSCIOUS_ARCHIVE=kit-inputs/sub.tar.gz KIT_SUBCONSCIOUS_COMMIT=kit-inputs/sub.commit
test -r "$KIT_SUBCONSCIOUS_ARCHIVE"
test -r "$KIT_SUBCONSCIOUS_COMMIT"
export LINUX_FILTERED_EVIDENCE="${LINUX_FILTERED_EVIDENCE:-$root/target/selected-turn-evidence}"
mkdir -p "$LINUX_FILTERED_EVIDENCE"
LINUX_FILTERED_EVIDENCE=$(cd "$LINUX_FILTERED_EVIDENCE" && pwd)

mkdir -p "$root/target"
scratch=$(mktemp -d "$root/target/selected-turn-build.XXXXXX")
trap 'rm -rf "$scratch"' EXIT
# Keep binaries with the test-only writer out of the normal build cache.
export CARGO_TARGET_DIR="$scratch/target"
mkdir "$scratch/crates"
for path in "$root"/* "$root"/.[!.]*; do
    name=${path##*/}
    case "$name" in
        crates|target|.git) ;;
        # The module embeds these trees and rejects symlinks in their paths.
        opencode2-plugin|pi-extension|claude-code-plugin) cp -R "$path" "$scratch/$name" ;;
        *) ln -s "$path" "$scratch/$name" ;;
    esac
done
for path in "$root"/crates/*; do
    name=${path##*/}
    if [[ "$name" == thalamus-harness-module ]]; then
        cp -R "$path" "$scratch/crates/$name"
    else
        ln -s "$path" "$scratch/crates/$name"
    fi
done

python3 - "$scratch/crates/thalamus-harness-module/src/wire.rs" <<'PY'
from pathlib import Path
import sys

wire = Path(sys.argv[1])
source = wire.read_text()
needle = '    runner.set_mid_run_model(true);\n'
assert source.count(needle) == 1 and 'runner.set_selected_turn(true)' not in source
wire.write_text(source.replace(needle, needle + '    runner.set_selected_turn(true);\n'))
PY

cases=(
    selected_turn_is_not_queue
    selected_turn_requires_old_send_proof
    selected_turn_finished_error_is_not_proof
    selected_turn_rejects_another_sessions_send
    selected_turn_rejects_another_senders_send
    selected_turn_cannot_replace_itself
    selected_turn_repeats_before_checking_choice
    selected_turn_repeat_starts_only_one_turn
    selected_turn_id_binds_content
    selected_turn_id_binds_model
    selected_turn_id_binds_replaces
    selected_turn_checks_provider
    selected_turn_checks_model
    selected_turn_checks_variant
    selected_turn_checks_tier
    selected_turn_refusal_writes_nothing
    selected_turn_rechecks_choice_at_start
    selected_turn_never_joins_the_running_turn
    selected_turn_refuses_promotion
    selected_turn_never_uses_a_fallback_model
    selected_turn_accepts_proven_queued_refusal
)
KIT_CASES=$(IFS=,; echo "${cases[*]}")
export KIT_CASES KIT_CASES_MAX=21 KIT_HOST=opencode2 KIT_OPENCODE_VERSION=2.6.7
export KIT_SELECTED_TURN_WRITER=1 KIT_PROOF_REPOSITORY="$scratch"
bash "$root/probes/harness-llm-runner-conformance/filtered-kit.sh"
