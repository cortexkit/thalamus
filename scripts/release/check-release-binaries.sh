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
  for needle in THALAMUS_RUNNER_CRASH_DIR runner-model-inputs.jsonl runner-close-control.trigger \
    THALAMUS_TEST_EXIT_BEFORE_EXEC_ACK; do
    case "$string_table" in
      *"$needle"*) die "$binary contains a test hook ($needle)" ;;
    esac
  done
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
