#!/usr/bin/env bash
set -euo pipefail

if [[ $# -gt 3 ]]; then
    echo "Usage: $0 [destination-directory] [x64|arm64] [local-archive]" >&2
    exit 2
fi
root="$(cd "$(dirname "$0")/../.." && pwd)"
version=${WINDOWS_OPENCODE_VERSION:-2.4.6}
arch=${2:-x64}
case "$arch" in
    x64|arm64) ;;
    *) echo "Unsupported Windows architecture: $arch" >&2; exit 2 ;;
esac
# The SHA-256 digests are published on the corresponding GitHub release assets.
case "$version:$arch" in
    2.4.2:x64) archive_sha256=a8ab3034ca5b3ec8476e9ee73b1dc334b6d8e93edaaf224b3d2a5205e2cbfb99 ;;
    2.4.2:arm64) archive_sha256=0081574c145d60fc6b0079db558ca1b071394b8ccc4549424dec0acb66706942 ;;
    2.4.5:x64) archive_sha256=81c16317fe4edc8cdc550219b059cf57baa585bbf63c0233700add9eefe04c20 ;;
    2.4.5:arm64) archive_sha256=17c6f93af9dd402948c441166b5232798a647de3790594bb918ce1ee889de04f ;;
    2.4.6:x64) archive_sha256=a7419f73dc9c4ec0f12ab13573d13d425346a9ea04dcb6abadda99d9eaf2bfad ;;
    2.4.6:arm64) archive_sha256=86ecb13d6faadbec300cba92eb5c72ca1dceccadbda58112252dfadb2a35fcca ;;
    *) echo "Unsupported OpenCode version: $version" >&2; exit 2 ;;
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
