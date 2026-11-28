#!/usr/bin/env bash
# Build ck-thalamus-harness and verify the source revision it reports.
set -euo pipefail

cd "$(dirname "$0")/../.."

say() { printf '%s\n' "$*"; }
die() { printf 'release-build.sh: %s\n' "$*" >&2; exit 1; }
# shellcheck source=scripts/release/check-release-binaries.sh
. ./scripts/release/check-release-binaries.sh

revision=$(git rev-parse HEAD)
[[ "$revision" == "${RELEASE_REVISION:-$revision}" ]] || die "expected $RELEASE_REVISION, checked out $revision"

require_clean_source() {
  local head dirty
  head=$(git rev-parse HEAD)
  dirty=$(git status --porcelain --untracked-files=all)
  [[ "$head" == "$revision" && -z "$dirty" ]] || die "expected clean $revision; checkout is at $head or has changes"
}

require_clean_source
say "building at $revision"
# The crate's build script reads the revision and tree state from Git itself.
CARGO_TARGET_DIR=target cargo build --locked --release --no-default-features \
  -p thalamus-harness-module --bin ck-thalamus-harness
require_clean_source

check_release_binaries target/release

suffix=
case "$(uname -s)" in
  MINGW*|MSYS*|CYGWIN*) suffix=.exe ;;
esac
built="target/release/ck-thalamus-harness$suffix"
# Keep production process names for installed binaries. The probe runs the
# built bytes under a development name and exits without launching the module.
probe_dir=$(mktemp -d)
trap 'rm -rf "$probe_dir"' EXIT
probe="$probe_dir/ckdev-thalamus-harness$suffix"
ln "$built" "$probe" 2>/dev/null || cp "$built" "$probe"
version=$("$probe" --version)
pattern='^ck-thalamus-harness ([^ ]+) \(commit ([0-9a-f]{40})\)$'
if [[ ! "$version" =~ $pattern || "${BASH_REMATCH[2]}" != "$revision" ||
    "${BASH_REMATCH[1]}" != "${RELEASE_VERSION:-${BASH_REMATCH[1]}}" ]]; then
  die "unexpected --version for $revision: ${version:-<no version output>}"
fi
say "$version"
