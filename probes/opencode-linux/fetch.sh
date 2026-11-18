#!/usr/bin/env bash
set -euo pipefail

# Pin OpenCode 2.3.2's glibc x64 Linux package.
url=https://registry.npmjs.org/@opencode/cli-linux-x64/-/cli-linux-x64-2.3.2.tgz
archive_sha256=845468e35aa5a2b574945a0b96675e64c604f5279ced9aa7245068d8c0b6f6bb
binary_sha256=e6543f6e5c39c40971ba38afd1819ac852c29ac735b5a89065d3d148d47f27ad
root="$(cd "$(dirname "$0")/../.." && pwd)"
if [[ $# -gt 1 ]]; then
    echo "Usage: $0 [destination-directory]" >&2
    exit 2
fi
if [[ $(uname -s) == Darwin ]]; then
    default="$HOME/Work/Projects/CortexKit-scratch/opencode-linux-2.3.2"
else
    default="$root/target/opencode-linux-2.3.2"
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
echo "Staged Linux x64 OpenCode 2.3.2: $destination/opencode"
