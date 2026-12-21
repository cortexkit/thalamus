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
platform=$(uname -s)
build_dir=target/release
suffix=
# The crate's build script reads the revision and tree state from Git itself.
case "$platform" in
  Linux)
    arch=$(uname -m)
    case "$arch" in
      x86_64|aarch64) ;;
      *) die "unsupported Linux architecture: $arch" ;;
    esac
    target="$arch-unknown-linux-gnu"
    CARGO_TARGET_DIR=target cargo zigbuild --release --locked --target "$target.2.28" --no-default-features \
      -p thalamus-harness-module --bin ck-thalamus-harness
    build_dir="target/$target/release"
    ;;
  MINGW*|MSYS*|CYGWIN*)
    case "${RELEASE_TARGET:-}" in
      windows-x64) target=x86_64-pc-windows-msvc ;;
      windows-arm64) target=aarch64-pc-windows-msvc ;;
      *) die 'set RELEASE_TARGET to windows-x64 or windows-arm64' ;;
    esac
    # Apply the static CRT to target crates, not host build scripts or proc macros.
    # Encoded flags take precedence over a runner's RUSTFLAGS or Cargo config.
    CARGO_TARGET_DIR=target CARGO_ENCODED_RUSTFLAGS=-Ctarget-feature=+crt-static \
      cargo build --release --locked --target "$target" --no-default-features \
      -p thalamus-harness-module --bin ck-thalamus-harness
    build_dir="target/$target/release"
    suffix=.exe
    ;;
  *)
    CARGO_TARGET_DIR=target cargo build --locked --release --no-default-features \
      -p thalamus-harness-module --bin ck-thalamus-harness
    ;;
esac
require_clean_source

built="$build_dir/ck-thalamus-harness$suffix"
if [[ "$suffix" == .exe ]]; then
  python scripts/release/check_windows_pe.py "$RELEASE_TARGET" "$built"
fi
check_release_binaries "$build_dir"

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
if [[ -n ${GITHUB_OUTPUT:-} ]]; then
  printf 'directory=%s\n' "$build_dir" >> "$GITHUB_OUTPUT"
fi
