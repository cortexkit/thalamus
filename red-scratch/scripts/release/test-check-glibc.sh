#!/usr/bin/env bash
set -euo pipefail

check=$(dirname "$0")/check-glibc.sh
scratch=$(mktemp -d)
trap 'rm -rf "$scratch"' EXIT

# Link against symbols with controlled versions instead of the host's libc.
# The fixtures are only inspected, never run.
printf 'void fixture_symbol(void) {}\n' > "$scratch/library.c"
printf 'extern void fixture_symbol(void); void _start(void) { fixture_symbol(); }\n' > "$scratch/binary.c"
mkdir "$scratch/binaries"
build_fixture() {
  local version=$1 binary=$2
  printf '%s { global: fixture_symbol; local: *; };\n' "$version" > "$scratch/fixture.map"
  cc -fPIC -shared -nostdlib -Wl,--version-script,"$scratch/fixture.map" \
    -o "$scratch/libfixture.so" "$scratch/library.c"
  cc -nostdlib -Wl,-e,_start -o "$scratch/binaries/$binary" "$scratch/binary.c" \
    -L"$scratch" -lfixture
}

build_fixture GLIBC_2.9 older
build_fixture GLIBC_2.28 at-floor
bash "$check" "$scratch/binaries"

build_fixture GLIBC_2.29 too-new
if output=$(bash "$check" "$scratch/binaries" 2>&1); then
  echo 'expected check-glibc.sh to reject GLIBC_2.29' >&2
  exit 1
fi
if [[ $output != *'too-new requires GLIBC_2.29, above GLIBC_2.28'* ]]; then
  printf 'unexpected rejection:\n%s\n' "$output" >&2
  exit 1
fi
printf '%s\n' "$output"
