#!/usr/bin/env bash
# Recreate a clean, exact Git tree from a source archive and its original commit
# object. Build-server snapshots do not always carry a readable sibling repository.
set -euo pipefail
archive=${1:?source archive}
commit_object=${2:?raw commit object}
commit_object=$(cd "$(dirname "$commit_object")" && pwd)/$(basename "$commit_object")
destination=${3:?destination}
expected=${4:?full revision}
[ ! -e "$destination" ] || { echo "refusing: destination already exists: $destination" >&2; exit 1; }
mkdir -p "$destination"
tar -xzf "$archive" -C "$destination"
git -C "$destination" init -q
git -C "$destination" add --all
# An archive includes tracked lockfiles even when a later ignore rule matches them.
# Reconstruct those entries too; otherwise the checkout only appears to be the pin.
git -C "$destination" ls-files --others --ignored --exclude-standard -z \
  | git -C "$destination" update-index --add -z --stdin
tree=$(git -C "$destination" write-tree)
revision=$(git -C "$destination" hash-object -w -t commit "$commit_object")
[ "$revision" = "$expected" ] || { echo 'refusing: commit object differs from pin' >&2; exit 1; }
[ "$tree" = "$(git -C "$destination" rev-parse "$revision^{tree}")" ] \
  || { echo 'refusing: extracted source tree differs from pin' >&2; exit 1; }
git -C "$destination" update-ref --no-deref HEAD "$revision"
[ -z "$(git -C "$destination" status --porcelain --untracked-files=no)" ]
printf 'clean pinned tree: %s %s\n' "$revision" "$destination"
