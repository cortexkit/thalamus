#!/usr/bin/env bash
# Sourced by .cortexkit/scripts/stage-module.sh. None of these functions opens a
# store or a holder secret. probes/rollback_floor_check.py separately checks whether
# the staged and rollback executables support the backup store's migration versions.

stage_boundary() {
  cargo metadata --locked --offline --no-deps --format-version 1 --manifest-path "$1/Cargo.toml" \
    | python3 -c 'import json,sys; print(json.load(sys.stdin)["metadata"]["restart-survival"]["slice-2-first-rev"])'
}

stage_refuse_test_hooks() {
  python3 - "$1" <<'PY'
import pathlib, sys
image = pathlib.Path(sys.argv[1]).read_bytes()
for marker, name in [(b"restart-survival-handoff-barrier/v1", "send handoff barrier"),
                     (b"restart-survival-host-audit/v1", "holder host-call recorder"),
                     (b"restart-survival-grant-witness/v1", "instance grant witness")]:
    if marker in image:
        raise SystemExit("refusing: the staged executable contains the test-only " + name)
PY
}

stage_crosses_slice_two() {
  local repo=$1 running=$2 incoming=$3 boundary=$4 old=0 new=0
  git -C "$repo" cat-file -e "$running^{commit}" || return 2
  git -C "$repo" cat-file -e "$incoming^{commit}" || return 2
  local status
  if git -C "$repo" merge-base --is-ancestor "$boundary" "$running"; then old=1; else
    status=$?; [ "$status" -eq 1 ] || return 2
  fi
  if git -C "$repo" merge-base --is-ancestor "$boundary" "$incoming"; then new=1; else
    status=$?; [ "$status" -eq 1 ] || return 2
  fi
  [ "$old" != "$new" ]
}

# Only the candidate's configuration and the incumbent's holder records are inputs.
# Never add a store path or a call that authenticates to a holder here.
stage_digest_decision() {
  local candidate=$1 data=$2 config=$3 holder_data=${4:-$2}
  THALAMUS_HARNESS_CONFIG="$config" "$candidate" stage-compatibility \
    --holders "$holder_data/holders" --data "$data"
}

stage_wait_idle() {
  local status_reader=$1 bound=${2:-120} start=$SECONDS
  while true; do
    # Failure to read status is not evidence of idle. The bound still permits the
    # terminal stop, whose normal sealing path records interrupted runs first.
    if "$status_reader"; then return 0; fi
    [ $((SECONDS - start)) -lt "$bound" ] || return 0
    sleep 1
  done
}

stage_status_idle() {
  "${STAGE_CK:-ck}" --json health "${STAGE_MODULE:-thalamus-harness}" | python3 -c '
import json, sys
try:
    count = json.load(sys.stdin)["metrics"]["placement_live_runs"]
except (ValueError, KeyError, TypeError):
    raise SystemExit(1)
raise SystemExit(0 if type(count) is int and count == 0 else 1)
'
}

stage_place() {
  local placement=$1 status_reader=$2 placer=$3 module=$4 staged=$5
  shift 5
  local terminal=()
  if [ "$placement" = terminal ]; then
    stage_wait_idle "$status_reader" "${STAGE_IDLE_WAIT_SECONDS:-120}"
    terminal=(--terminal)
  elif [ "$placement" != restart ]; then
    # A protocol the candidate can't serve answers terminal, which is safe: it ends every
    # holder first. Only a candidate that can't measure what it would place on (its own
    # plugin digest for a held host) answers refused, and nothing is placed then.
    echo 'refusing: the candidate could not measure the held hosts it would be placed on' >&2
    return 1
  fi
  # The caller supplies literal-image marker/control checks and a declaration of
  # tool API compatibility as arguments, never an interpolated shell command.
  # --place remains an explicit operator request.
  "$placer" --module "$module" --staged "$staged" "${terminal[@]}" "$@" --place
}
