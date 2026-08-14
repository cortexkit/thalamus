#!/bin/bash
# Build the container image at a named commit, defaulting to what is pushed right now.
#
# The image clones its sources by revision in one layer, so a build asking for a branch is
# served from cache however far that branch has moved: it succeeds, reports every layer
# cached, and yields whatever the branch pointed at when the layer was first made. Passing
# a commit makes the cache key move when the code does.
#
# Resolved from the REMOTE rather than the local checkout, since the clone inside the build
# can only fetch what has been pushed. A local commit that is not pushed would name a
# revision the build cannot check out, which fails loudly, but a local branch that is
# BEHIND the remote would silently build something older than intended.
set -euo pipefail

TAG="${1:-ck-e2e:latest}"
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO="$(cd "$HERE/.." && pwd)"

rev="$(git -C "$REPO" ls-remote origin HEAD | cut -f1)"
if [ -z "$rev" ]; then
  echo "REFUSED: could not resolve the pushed head, so the build would silently reuse cache"
  exit 2
fi

local_head="$(git -C "$REPO" rev-parse HEAD)"
if [ "$rev" != "$local_head" ]; then
  echo "note: building ${rev:0:8} (pushed) rather than ${local_head:0:8} (local head)"
  echo "      anything unpushed is not in this image"
fi

token="$(mktemp)"; trap 'rm -f "$token"' EXIT
gh auth token > "$token"; chmod 600 "$token"

# Peer revisions default to their own master. Pin one through the environment to drive
# against an exact peer commit -- a joint drill wants the revision the peer named, not
# whatever their master holds by the time the image builds, or the evidence describes a
# tree neither side chose.
peer_pins=()
for peer in MC_REV SUBC_REV BROCA_REV COMMONS_REV; do
  if [ -n "${!peer:-}" ]; then
    peer_pins+=(--build-arg "$peer=${!peer}")
    echo "pinned $peer=${!peer}"
  fi
done

# The pins expand through a guard because macOS ships bash 3.2, where "${arr[@]}" on an
# EMPTY array counts as unbound under set -u and kills the build before docker runs.
# Pinning a peer fills the array and hides it, so the path that breaks is the ordinary
# one: a build with nothing pinned.
DOCKER_BUILDKIT=1 docker build \
  --secret "id=gh_token,src=$token" \
  --build-arg "THALAMUS_REV=$rev" \
  ${MC_FEATURES:+--build-arg "MC_FEATURES=$MC_FEATURES"} \
  ${peer_pins[@]+"${peer_pins[@]}"} \
  -f "$HERE/Dockerfile" -t "$TAG" "$REPO"

echo "built $TAG at ${rev:0:8}"
