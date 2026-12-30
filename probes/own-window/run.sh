#!/usr/bin/env bash
set -euo pipefail
scratch=$(mktemp -d)
trap 'rm -rf "$scratch"' EXIT
app=$1
shift
if [[ "$app" == pi ]]; then
  mkdir "$scratch/pi"
  cp pi-extension/thalamus/package{,-lock}.json "$scratch/pi/"
  npm ci --ignore-scripts --no-audit --no-fund --cache "$scratch/npm-cache" --prefix "$scratch/pi"
else
  bash probes/opencode-linux/fetch.sh "$scratch/$app" "$app"
fi
python3 probes/light-stack/python-deps.py "$scratch/python"
PYTHONPATH="$scratch/python" python3 probes/own-window/capture.py "$scratch" "$app" "$@"
