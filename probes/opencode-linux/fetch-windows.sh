#!/usr/bin/env bash
set -euo pipefail

if [[ $# -gt 3 ]]; then
    echo "Usage: $0 [destination-directory] [x64|arm64] [local-archive]" >&2
    exit 2
fi
root="$(cd "$(dirname "$0")/../.." && pwd)"
version=2.4.2
arch=${2:-x64}
# The SHA-256 digests are published on the corresponding GitHub release assets.
case "$arch" in
    x64) archive_sha256=a8ab3034ca5b3ec8476e9ee73b1dc334b6d8e93edaaf224b3d2a5205e2cbfb99 ;;
    arm64) archive_sha256=0081574c145d60fc6b0079db558ca1b071394b8ccc4549424dec0acb66706942 ;;
    *) echo "Unsupported Windows architecture: $arch" >&2; exit 2 ;;
esac
url="https://github.com/anomalyco/opencode/releases/download/v$version/opencode-windows-$arch.zip"
destination=${1:-$root/target/opencode-windows-$version-$arch}
mkdir -p "$destination"
destination="$(cd "$destination" && pwd)"
stage="$(mktemp -d "$destination/.fetch.XXXXXX")"
trap 'rm -rf "$stage"' EXIT

if [[ $# -eq 3 ]]; then
    # Offline runners can use a staged copy, but still check the pinned digest.
    cp -- "$3" "$stage/opencode.zip"
else
    curl --fail --location --retry 3 --output "$stage/opencode.zip" "$url"
fi
(cd "$stage" && printf '%s  opencode.zip\n' "$archive_sha256" | sha256sum --check)
unzip -p "$stage/opencode.zip" opencode.exe > "$stage/opencode.exe"
chmod 755 "$stage/opencode.exe"
mv -f "$stage/opencode.exe" "$destination/opencode.exe"
echo "Staged Windows $arch OpenCode $version: $destination/opencode.exe"
