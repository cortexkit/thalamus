#!/bin/sh
# Fetch the published OpenCode 2 CLI into a private directory without running its
# install scripts, then print the executable path. Nothing is installed globally and
# the npm cache lives inside the target directory.
#
#   sh probes/opencode2/install.sh /tmp/oc2-2.0.26 2.0.26
#
# Recorded digests (macOS arm64, fetched 2026-10-12 from registry.npmjs.org):
#   opencode-cli-2.0.26.tgz               01321763a9917f75ab7b0810d00dcb2c51e691380074da11a521e713f5d56e80
#   opencode-cli-darwin-arm64-2.0.26.tgz  7b4ddca5e63d38a1d2addd368270843c23aeba009613dfd0e33852d39b861076
set -eu
target=${1:?target directory}
version=${2:-2.0.26}
case "$(uname -s)-$(uname -m)" in
  Darwin-arm64) platform=darwin-arm64 ;;
  Darwin-x86_64) platform=darwin-x64 ;;
  Linux-x86_64) platform=linux-x64 ;;
  Linux-aarch64) platform=linux-arm64 ;;
  *) echo "unsupported platform" >&2; exit 1 ;;
esac
mkdir -p "$target"
cd "$target"
# The wrapper package only selects a platform package in a postinstall script; the
# platform package carries the executable, so unpacking it is enough.
npm pack "@opencode/cli-$platform@$version" "@opencode/cli@$version" --cache "$target/npmcache" >/dev/null
shasum -a 256 ./*.tgz
mkdir -p "$platform"
tar -xzf "opencode-cli-$platform-$version.tgz" -C "$platform"
binary="$target/$platform/package/bin/opencode"
# Even --version gets a throwaway HOME so it cannot read the operator's configuration.
scratch=$(mktemp -d)
env -i PATH=/usr/bin:/bin HOME="$scratch" XDG_CONFIG_HOME="$scratch/c" XDG_DATA_HOME="$scratch/d" \
  XDG_STATE_HOME="$scratch/s" XDG_CACHE_HOME="$scratch/k" TMPDIR="$scratch" "$binary" --version >&2
rm -rf "$scratch"
echo "$binary"
