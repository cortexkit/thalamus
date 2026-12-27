#!/usr/bin/env bash
set -euo pipefail

# Stage the released Linux x64 AI Model Routing program without running it.
if [[ $# != 1 ]]; then
    echo "Usage: $0 destination-directory" >&2
    exit 2
fi
version=v0.1.1
archive=ck-striatum-linux-x64.zip
sha256=ab5502a35dbfd52b862c250b5b710f9e4dffafd5cb6f7daad4c2478d5d20091c
url=https://github.com/cortexkit/striatum/releases/download/$version/$archive
mkdir -p "$1"
destination=$(cd "$1" && pwd)
stage=$(mktemp -d "$destination/.fetch.XXXXXX")
trap 'rm -rf "$stage"' EXIT
curl --fail --location --retry 3 --silent --show-error --output "$stage/$archive.sha256" "$url.sha256"
curl --fail --location --retry 3 --silent --show-error --output "$stage/$archive" "$url"
python3 - "$stage" "$archive" "$sha256" <<'PY'
import hashlib, pathlib, sys, zipfile

stage, archive, pinned = pathlib.Path(sys.argv[1]), sys.argv[2], sys.argv[3]
if (stage / (archive + '.sha256')).read_text().split() != [pinned, archive]:
    sys.exit(f'Unexpected published checksum for {archive}')
with (stage / archive).open('rb') as binary:
    actual = hashlib.file_digest(binary, 'sha256').hexdigest()
if actual != pinned:
    sys.exit(f'SHA-256 mismatch for {archive}: expected {pinned}, got {actual}')
with zipfile.ZipFile(stage / archive) as package:
    (stage / 'ck-striatum').write_bytes(package.read('ck-striatum'))
print(f'SHA-256 {actual}  {archive}')
PY
chmod 755 "$stage/ck-striatum"
mv -f "$stage/ck-striatum" "$destination/ck-striatum"
echo "Staged Linux x64 AI Model Routing $version: $destination/ck-striatum"
