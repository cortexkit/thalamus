#!/bin/sh
# Sourced by release-build.sh, which supplies say and die.

check_release_binaries() (
  build_dir=$1
  platform=$(uname -s) || die 'cannot determine the build platform'
  suffix=
  reader='strings'
  case "$platform" in
    MINGW*|MSYS*|CYGWIN*) suffix=.exe; reader=llvm-strings ;;
  esac
  binary="$build_dir/ck-thalamus-harness$suffix"

  string_table=$("$reader" "$binary") || die "cannot inspect $binary"
  # The test-only strings staging and the landing gate also refuse, one per line.
  while IFS='|' read -r needle name; do
    case "$needle" in ''|'#'*) continue ;; esac
    case "$string_table" in
      *"$needle"*) die "$binary contains test-only code: $name ($needle)" ;;
    esac
  done < scripts/test-only-markers.txt
  say 'test hooks: 0 markers in ck-thalamus-harness'

  if [ "$platform" = Darwin ]; then
    # A Mach-O debug map names object files on the build machine. Cargo can
    # succeed even when stripping fails, so inspect the executable too.
    symbols=$(nm -a "$binary") || die "cannot inspect $binary's symbols"
    case "$symbols" in
      *' OSO '*) die "$binary still carries debug-map entries: stripping failed" ;;
    esac
    say 'debug map: 0 entries in ck-thalamus-harness'
  fi
)
