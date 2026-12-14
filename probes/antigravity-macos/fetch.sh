#!/usr/bin/env bash
set -euo pipefail
exec bash "$(dirname "$0")/../antigravity/fetch.sh" darwin-arm "${1:-target/antigravity-macos-1.5.29}"
