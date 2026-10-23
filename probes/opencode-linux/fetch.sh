#!/usr/bin/env bash
set -euo pipefail

# Pin the glibc x64 package selected by opencode-ai on AVX2 Linux hosts.
url=https://registry.npmjs.org/opencode-linux-x64/-/opencode-linux-x64-1.18.35.tgz
archive_sha256=e5c8997d5d0024d9686a849f20d462766d83646e74d9751dfb172715f2216133
binary_sha256=77b2cfe4b97df6f15c3673b22100b9f79c711f25ecb9bf513bb82526b15d24fa
root="$(cd "$(dirname "$0")/../.." && pwd)"
if [[ $# -gt 1 ]]; then
    echo "Usage: $0 [destination-directory]" >&2
    exit 2
fi
if [[ $(uname -s) == Darwin ]]; then
    default="$HOME/Work/Projects/CortexKit-scratch/opencode-linux-1.18.35"
else
    default="$root/target/opencode-linux-1.18.35"
fi
destination=${1:-$default}
mkdir -p "$destination"
destination="$(cd "$destination" && pwd)"
stage="$(mktemp -d "$destination/.fetch.XXXXXX")"
trap 'rm -rf "$stage"' EXIT

verify() {
    python3 - "$1" "$2" <<'PY'
import hashlib, pathlib, sys
path = pathlib.Path(sys.argv[1])
actual = hashlib.sha256(path.read_bytes()).hexdigest()
if actual != sys.argv[2]:
    sys.exit(f"SHA-256 mismatch: {path}: expected {sys.argv[2]}, got {actual}")
print(f"SHA-256 {actual}  {path}")
PY
}

echo "Downloading $url"
curl --fail --location --retry 3 --output "$stage/package.tgz" "$url"
verify "$stage/package.tgz" "$archive_sha256"
tar -xzf "$stage/package.tgz" -C "$stage" package/bin/opencode
verify "$stage/package/bin/opencode" "$binary_sha256"
chmod 755 "$stage/package/bin/opencode"
mv -f "$stage/package/bin/opencode" "$destination/opencode"
# Never execute the Linux binary while staging it on a Mac.
echo "Staged Linux x64 OpenCode 1.18.35: $destination/opencode"
