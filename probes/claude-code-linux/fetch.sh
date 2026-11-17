#!/usr/bin/env bash
set -euo pipefail

# Stage Claude Code 2.1.326's glibc x64 Linux binary, the one version the module's Claude
# Code host accepts, for the host's real-Claude-Code tests on a Linux build machine.
#
#   probes/claude-code-linux/fetch.sh [destination-directory]
#
# The npm package `@anthropic-ai/claude-code` is only a launcher; the program itself is
# the platform package's single native binary. Both the downloaded archive and the binary
# are checked against the checksums below before anything is moved into place, so a
# changed upload can never be staged under this version's name. The tests then name the
# staged binary in THALAMUS_CLAUDE_CODE_BIN.
version=2.1.326
url=https://registry.npmjs.org/@anthropic-ai/claude-code-linux-x64/-/claude-code-linux-x64-$version.tgz
archive_sha256=113a6b58f9ee5a94b8bb841252070f60ff5f295b3d28c7f40b480a5b54f5579b
binary_sha256=b6b3647d981130dc44fc670846ae97b6cde531ffb667cf9c4d17cfcafb38cb37
root="$(cd "$(dirname "$0")/../.." && pwd)"
if [[ $# -gt 1 ]]; then
    echo "Usage: $0 [destination-directory]" >&2
    exit 2
fi
destination=${1:-$root/target/claude-code-linux-$version}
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

if [[ -x "$destination/claude" ]] && verify "$destination/claude" "$binary_sha256" >/dev/null 2>&1; then
    echo "Already staged: $destination/claude"
    exit 0
fi
echo "Downloading $url"
curl --fail --location --retry 3 --silent --show-error --output "$stage/package.tgz" "$url"
verify "$stage/package.tgz" "$archive_sha256"
tar -xzf "$stage/package.tgz" -C "$stage" package/claude
verify "$stage/package/claude" "$binary_sha256"
chmod 755 "$stage/package/claude"
mv -f "$stage/package/claude" "$destination/claude"
# Never run the Linux binary while staging it on another system.
echo "Staged Linux x64 Claude Code $version: $destination/claude"
