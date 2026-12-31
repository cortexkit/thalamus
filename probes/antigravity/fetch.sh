#!/usr/bin/env bash
set -euo pipefail

# The ACP registry still serves 1.5.32. Fetch 1.6.1 and newer from the publisher's
# GitHub release instead; its Windows assets are ZIPs, not bare executables.
# This script only stages verified downloads. Extract and run them offline.
if [[ $# -lt 2 || $# -gt 3 ]]; then
    echo "Usage: $0 <platform> <destination-directory> [version]" >&2
    exit 2
fi
platform=$1
destination=$2
version=${3:-1.6.7}
case "$version" in
    1.6.7|1.6.1) base="https://github.com/google-antigravity/antigravity-cli/releases/download/$version" ;;
    1.5.32) base="https://storage.googleapis.com/antigravity-public/antigravity-cli/1.5.32-6473668667244544/$platform" ;;
    1.5.29) base="https://storage.googleapis.com/antigravity-public/antigravity-cli/1.5.29-4984632496750592/$platform" ;;
    *) echo "Unsupported Antigravity version: $version" >&2; exit 2 ;;
esac
case "$version/$platform" in
    1.6.7/linux-x64)   file=agy_cli_linux_x64.tar.gz;   sha=5b977614001ccb9463753b89073c78ad2a38cb1f28f411512f9f1764e8d7f597 ;;
    1.6.7/linux-arm)   file=agy_cli_linux_arm64.tar.gz; sha=64e6b4a11b351e6b9a7bdd17763671cc0ed1bb49a439c2d0395d6057981b1200 ;;
    1.6.7/darwin-arm)  file=agy_cli_mac_arm64.tar.gz;   sha=b73ec87ea168deea833c903494dfb0db6b5cbf8c0611f9525ccaabd604d801b8 ;;
    1.6.7/windows-x64) file=agy_cli_windows_x64.zip;    sha=e2b0df191173af0652a2afe3e7007a5c191b1099f50161a0f724c10c0f40663c ;;
    1.6.7/windows-arm) file=agy_cli_windows_arm64.zip;  sha=c6fe69d4243dc25aecc8f30b4ad4a12d0eaa64cfde09e01d03ef53a28284c47b ;;
    1.6.1/linux-x64)    file=agy_cli_linux_x64.tar.gz;   sha=773d7e6bdcd48d5d522e09ffa100b56d3247a95d570f41ad72fe4ce4dd2f963b ;;
    1.6.1/linux-arm)    file=agy_cli_linux_arm64.tar.gz; sha=ca5075ade756035c111c4e7a94387e28aa51d07e2eba7f3cdebd44a01ae895aa ;;
    1.6.1/darwin-arm)   file=agy_cli_mac_arm64.tar.gz;   sha=9308bbf606a651a87bce3aa554c29aad4f4e3f7cec3af0c1b1099a7446dfccaf ;;
    1.6.1/windows-x64)  file=agy_cli_windows_x64.zip;   sha=6125a39b0dee763dc826bf16f272ddaa5e535e0057fa95046b9d67c6d5150ebd ;;
    1.6.1/windows-arm)  file=agy_cli_windows_arm64.zip; sha=3f9eb352d2a5ba645ef0c291191327ee25cf578ed4e92d0558a96203d573ad69 ;;
    1.5.32/linux-x64)   file=cli_linux_x64.tar.gz;   sha=e27ebe5049e0dd31d5d7340ac02375e15cacc892e879050343ad2446ffb35a5b ;;
    1.5.32/linux-arm)   file=cli_linux_arm64.tar.gz; sha=81645d3773b58e47a172b714110cc86ac98ff3533d60bd6169b736234817fa32 ;;
    1.5.32/darwin-arm)  file=cli_mac_arm64.tar.gz;   sha=635d63a0ef40890a9f5ed2079278925e3de568ae543e777309ead23b33699c82 ;;
    1.5.32/windows-x64) file=cli_windows_x64.exe;    sha=bf14c83056131bbb96e0c33ce2596483664cfe94cd3702744f1644f41280902a ;;
    1.5.32/windows-arm) file=cli_windows_arm64.exe;  sha=04dcd41f2356e2ce9f63b1735ea1f2c325dace717b5c1bbaa5666030db88baa0 ;;
    1.5.29/linux-x64)   file=cli_linux_x64.tar.gz;   sha=617ab53be8c77ad6c496ca9d3d108f569612b82785d639c69c45b0075b263555 ;;
    1.5.29/linux-arm)   file=cli_linux_arm64.tar.gz; sha=b9669b72775e0fe604ae71389b2b4fd34bf4a0dc8ed4edae7806349a677a6a20 ;;
    1.5.29/darwin-arm)  file=cli_mac_arm64.tar.gz;   sha=66fd36a9d337ab7328d1c5fc617724c2bc1e4cd42918c4cb59dcaa8e4c26e664 ;;
    1.5.29/windows-x64) file=cli_windows_x64.exe;    sha=1e6bc614f11310a6c6e9c6d643d3309f071d7d9f099e7e24c9007f0fea59e88c ;;
    1.5.29/windows-arm) file=cli_windows_arm64.exe;  sha=be5ea15ffb58c82f7f59ee028b0d59bde28e9ef18287671c6325810d4573fb59 ;;
    *) echo "Unknown platform: $platform" >&2; exit 2 ;;
esac
mkdir -p "$destination"
stage="$(mktemp -d "$destination/.fetch.XXXXXX")"
trap 'rm -rf "$stage"' EXIT
url="$base/$file"
curl --fail --location --retry 3 --silent --show-error --output "$stage/$file" "$url"
python3 - "$stage/$file" "$sha" <<'PY'
import hashlib, sys
digest = hashlib.sha256()
with open(sys.argv[1], 'rb') as artifact:
    for chunk in iter(lambda: artifact.read(1024 * 1024), b''):
        digest.update(chunk)
sha = digest.hexdigest()
if sha != sys.argv[2]:
    sys.exit(f"SHA-256 mismatch: expected {sys.argv[2]}, got {sha}")
print(f"SHA-256 {sha}")
PY
mv -f "$stage/$file" "$destination/$file"
echo "Staged Antigravity $version $platform: $destination/$file"
