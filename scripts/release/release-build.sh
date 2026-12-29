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

# Panic messages carry source paths. Give the build machine's folders other names in them, so
# that no user name or private folder ships in the program. The flags go through --config,
# one list for the target: the environment's flags would replace that list, not add to it.
unset RUSTFLAGS CARGO_ENCODED_RUSTFLAGS
rust_flags=
build_folders=()
rename_folder() { # <folder> <its name in the program>
  local folder
  mkdir -p "$1"
  folder=$(cd "$1" && pwd)
  case "$platform" in MINGW*|MSYS*|CYGWIN*) folder=$(cygpath -w "$folder") ;; esac
  [[ "$folder" != *[\'$'\n']* ]] || die 'a build folder has a quote or a line break in its name'
  build_folders+=("$folder")
  rust_flags+="'--remap-path-prefix=$folder=$2',"
}
rename_folder "${RUSTUP_HOME:-$HOME/.rustup}" /rustup
rename_folder "${CARGO_HOME:-$HOME/.cargo}" /cargo
rename_folder . /thalamus
# The last prefix that fits wins, and the output folder is inside the checkout.
rename_folder target /target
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
      --config "target.$target.rustflags=[${rust_flags%,}]" \
      -p thalamus-harness-module --bin ck-thalamus-harness
    build_dir="target/$target/release"
    ;;
  MINGW*|MSYS*|CYGWIN*)
    case "${RELEASE_TARGET:-}" in
      windows-x64) target=x86_64-pc-windows-msvc ;;
      windows-arm64) target=aarch64-pc-windows-msvc ;;
      *) die 'set RELEASE_TARGET to windows-x64 or windows-arm64' ;;
    esac
    # aws-lc-sys renames its own C source paths everywhere except on Windows. It gives the
    # compiler short (8.3) paths, and the files they include appear under their long path, so
    # both forms go. x64 uses Microsoft's compiler, where -d1trimfile cuts a prefix off; Arm
    # uses clang-cl, which knows Clang's option.
    cargo_home=${CARGO_HOME:-$HOME/.cargo}
    long=$(cygpath -w "$cargo_home")
    short=$(cygpath -d "$cargo_home")
    # The crate splits the value at spaces.
    [[ "$long" != *' '* ]] || die "Cargo's home folder must not have a space in its name"
    if [[ "$target" == aarch64-* ]]; then
      AWS_LC_SYS_CFLAGS="-clang:-fmacro-prefix-map=${long//\\//}=/cargo -clang:-fmacro-prefix-map=${short//\\//}=/cargo"
    else
      AWS_LC_SYS_CFLAGS="-d1trimfile:$long -d1trimfile:$short"
    fi
    # Git Bash would otherwise turn paths such as /cargo into Windows paths.
    export AWS_LC_SYS_CFLAGS MSYS2_ENV_CONV_EXCL=AWS_LC_SYS_CFLAGS
    # The static C runtime goes to the program's crates, not to build scripts or macros.
    CARGO_TARGET_DIR=target MSYS2_ARG_CONV_EXCL='*' \
      cargo build --release --locked --target "$target" --no-default-features \
      --config "target.$target.rustflags=['-Ctarget-feature=+crt-static',${rust_flags%,}]" \
      -p thalamus-harness-module --bin ck-thalamus-harness
    build_dir="target/$target/release"
    suffix=.exe
    ;;
  *)
    if [[ "$platform" == Darwin && ${RELEASE_TARGET:-} == darwin-x64 ]]; then
      target=x86_64-apple-darwin
      CARGO_TARGET_DIR=target cargo build --locked --release --target "$target" --no-default-features \
        --config "target.$target.rustflags=[${rust_flags%,}]" \
        -p thalamus-harness-module --bin ck-thalamus-harness
      build_dir="target/$target/release"
    else
      host=$(rustc -vV | sed -n 's/^host: //p')
      CARGO_TARGET_DIR=target cargo build --locked --release --no-default-features \
        --config "target.$host.rustflags=[${rust_flags%,}]" \
        -p thalamus-harness-module --bin ck-thalamus-harness
    fi
    ;;
esac
require_clean_source

built="$build_dir/ck-thalamus-harness$suffix"
if [[ "$suffix" == .exe ]]; then
  python scripts/release/check_windows_pe.py "$RELEASE_TARGET" "$built"
fi
if [[ "$platform" == Darwin && ${RELEASE_TARGET:-} == darwin-x64 ]]; then
  [[ $(lipo -archs "$built") == x86_64 ]] || die "expected only x86_64 in $built"
fi
check_release_binaries "$build_dir"
for folder in "${build_folders[@]}"; do
  if LC_ALL=C grep -aqF -- "$folder" "$built"; then
    die "the program names a folder of the build machine: $folder"
  fi
done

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
