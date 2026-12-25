#!/usr/bin/env bash
set -euo pipefail
version=${3:-1.6.1}
destination=${1:-target/antigravity-linux-$version}
case "${2:-$(uname -m)}" in
    x64|x86_64) platform=linux-x64 ;;
    arm64|aarch64) platform=linux-arm ;;
    *) echo "Usage: $0 [destination-directory] [x64|arm64] [version]" >&2; exit 2 ;;
esac
exec bash "$(dirname "$0")/../antigravity/fetch.sh" "$platform" "$destination" "$version"
