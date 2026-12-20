#!/usr/bin/env bash
set -euo pipefail
version=${2:-1.6.1}
exec bash "$(dirname "$0")/../antigravity/fetch.sh" darwin-arm \
    "${1:-target/antigravity-macos-$version}" "$version"
