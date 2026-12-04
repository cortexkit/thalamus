#!/usr/bin/env bash
# Check ELF version requirements without running the binaries.
set -euo pipefail
export LC_ALL=C

die() { printf 'check-glibc.sh: %s\n' "$*" >&2; exit 1; }
[[ $# == 1 && -d $1 ]] || die 'usage: check-glibc.sh <build-directory>'

floor=GLIBC_2.28
found=false
for binary in "$1"/*; do
  [[ -f $binary && -x $binary ]] || continue
  found=true
  info=$(readelf --wide --version-info -- "$binary") || die "cannot inspect $binary"
  versions=$(awk '{ for (i = 1; i < NF; i++) if ($i == "Name:" && $(i+1) ~ /^GLIBC_/) print $(i+1) }' <<< "$info")
  # Names such as GLIBC_ABI_DT_RELR also impose a minimum libc version.
  while IFS= read -r version; do
    [[ -z $version || $version =~ ^GLIBC_[0-9]+(\.[0-9]+)+$ ]] || die "$binary requires unsupported $version"
  done <<< "$versions"
  highest=$(sort -V <<< "$versions" | tail -n 1)
  if ! printf '%s\n' "$highest" "$floor" | sort -V -C; then
    die "$binary requires $highest, above $floor"
  fi
  printf '%s: highest GLIBC version: %s (limit %s)\n' "$binary" "${highest:-none}" "$floor"
done
"$found" || die "no executable binaries in $1"
