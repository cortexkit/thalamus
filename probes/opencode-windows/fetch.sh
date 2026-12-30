#!/usr/bin/env bash
set -euo pipefail

if [[ $# -lt 2 || $# -gt 3 ]]; then
    echo "Usage: $0 destination-directory 2.6.7|2.7.0 [previously-downloaded-package.tgz]" >&2
    exit 2
fi
version=$2
case "$version" in
    2.6.7)
        archive_sha256=fa41f9ba7a8499cf438d10b076385dc5bbfb844d85cc0f32c9332f2af3a8616e
        binary_sha256=0cdf1fac4df2697fee155a193063796b4c5fa95ab52afa68599c948c88f3482e
        ;;
    2.7.0)
        archive_sha256=00e438daf7c55947f97dc4ec21a04831de9d244152f881e214123aac2ca46254
        binary_sha256=c5b30f63511b44e04f3d1c4a5474ee03133e2549047032f932d9e7cb4f121522
        ;;
    *) echo "Unsupported OpenCode version: $version" >&2; exit 2 ;;
esac

mkdir -p "$1"
destination=$(cd "$1" && pwd)
stage=$(mktemp -d "$destination/.fetch.XXXXXX")
trap 'rm -rf "$stage"' EXIT
supplied=${3:-}
archive="$stage/cli-windows-x64-$version.tgz"
if [[ -n "$supplied" ]]; then
    cp -- "$supplied" "$archive"
else
    curl --fail --location --retry 3 --output "$archive" \
        "https://registry.npmjs.org/@opencode/cli-windows-x64/-/cli-windows-x64-$version.tgz"
fi
printf '%s  %s\n' "$archive_sha256" "$archive" | sha256sum --check -
tar -xzf "$archive" -C "$stage" package/bin/opencode.exe
printf '%s  %s\n' "$binary_sha256" "$stage/package/bin/opencode.exe" | sha256sum --check -
mv -f "$stage/package/bin/opencode.exe" "$destination/opencode.exe"
# Keep the verified package so an offline Windows builder can receive it and verify it again.
mv -f "$archive" "$destination/cli-windows-x64-$version.tgz"
echo "Staged Windows x64 OpenCode $version: $destination/opencode.exe"
