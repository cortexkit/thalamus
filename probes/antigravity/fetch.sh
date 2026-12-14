#!/usr/bin/env bash
set -euo pipefail

# Download and verify the ACP registry pin. Extraction and execution belong in
# a separate, offline job. Windows registry artifacts are already executables.
if [[ $# -ne 2 ]]; then
    echo "Usage: $0 <registry-platform> <destination-directory>" >&2
    exit 2
fi
platform=$1
shift
case "$platform" in
    linux-x64)    file=cli_linux_x64.tar.gz;   sha=617ab53be8c77ad6c496ca9d3d108f569612b82785d639c69c45b0075b263555 ;;
    linux-arm)    file=cli_linux_arm64.tar.gz; sha=b9669b72775e0fe604ae71389b2b4fd34bf4a0dc8ed4edae7806349a677a6a20 ;;
    darwin-arm)   file=cli_mac_arm64.tar.gz;   sha=66fd36a9d337ab7328d1c5fc617724c2bc1e4cd42918c4cb59dcaa8e4c26e664 ;;
    windows-x64)  file=cli_windows_x64.exe;    sha=1e6bc614f11310a6c6e9c6d643d3309f071d7d9f099e7e24c9007f0fea59e88c ;;
    windows-arm)  file=cli_windows_arm64.exe;  sha=be5ea15ffb58c82f7f59ee028b0d59bde28e9ef18287671c6325810d4573fb59 ;;
    *) echo "Unknown registry platform: $platform" >&2; exit 2 ;;
esac
destination=$1
mkdir -p "$destination"
stage="$(mktemp -d "$destination/.fetch.XXXXXX")"
trap 'rm -rf "$stage"' EXIT
url="https://storage.googleapis.com/antigravity-public/antigravity-cli/1.5.29-4984632496750592/$platform/$file"
curl --fail --location --retry 3 --silent --show-error --output "$stage/$file" "$url"
python3 - "$stage/$file" "$sha" <<'PY'
import hashlib, sys
with open(sys.argv[1], 'rb') as artifact:
    sha = hashlib.file_digest(artifact, 'sha256').hexdigest()
if sha != sys.argv[2]:
    sys.exit(f"SHA-256 mismatch: expected {sys.argv[2]}, got {sha}")
print(f"SHA-256 {sha}")
PY
mv -f "$stage/$file" "$destination/$file"
echo "Staged Antigravity 1.5.29 $platform: $destination/$file"
