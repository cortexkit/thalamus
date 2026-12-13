#!/usr/bin/env bash
set -euo pipefail
destination=${1:-target/antigravity-linux-1.5.29}
case "${2:-$(uname -m)}" in
    x64|x86_64) platform=linux-x64 ;;
    arm64|aarch64) platform=linux-arm ;;
    *) echo "Usage: $0 [destination-directory] [x64|arm64]" >&2; exit 2 ;;
esac
exec bash "$(dirname "$0")/../antigravity/fetch.sh" "$platform" "$destination"
