#!/usr/bin/env bash
set -euo pipefail
version=${3:-1.6.1}
destination=${1:-target/antigravity-windows-$version}
case "${2:-$(uname -m)}" in
    x64|x86_64) platform=windows-x64 ;;
    arm64|aarch64) platform=windows-arm ;;
    *) echo "Usage: $0 [destination-directory] [x64|arm64] [version]" >&2; exit 2 ;;
esac
exec bash "$(dirname "$0")/../antigravity/fetch.sh" "$platform" "$destination" "$version"
