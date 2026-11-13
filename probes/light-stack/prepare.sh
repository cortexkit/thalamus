#!/usr/bin/env bash
set -euo pipefail
# Each remote job stages the pinned hosts without a login or package scripts.
npm ci --ignore-scripts --no-audit --no-fund --prefix pi-extension/thalamus
npm ci --ignore-scripts --no-audit --no-fund --prefix opencode2-plugin/thalamus
scratch=$(mktemp -d)
export LIGHT_STACK_SCRATCH="$scratch"
bash probes/opencode-linux/fetch.sh "$scratch/oc"
python3 probes/light-stack/declarations.py
HOME="$scratch/version-home" pi-extension/thalamus/node_modules/.bin/pi --version
HOME="$scratch/version-home" "$scratch/oc/opencode" --version
command -v tmux || true
if [[ $# -gt 0 ]]; then
  python3 probes/light-stack/python-deps.py "$scratch/python"
  driver=$1
  shift
  PYTHONPATH="$scratch/python" python3 "probes/light-stack/$driver" "$scratch" "$@"
fi
