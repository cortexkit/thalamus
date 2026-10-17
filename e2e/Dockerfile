# A whole CortexKit stack plus a real Claude Code, in one image.
#
# Everything is fetched at a pinned revision rather than copied from the host, so what
# the image contains is decided by this file rather than by the state of somebody's
# working tree. The pins are the same ones thalamus already builds against.
#
# The token is a build secret rather than a build arg: an arg is recorded in the image
# history, and a read token for private repositories is worth more than the convenience.

# Pinned to the same Debian release as the runtime stage below. A newer build image links
# the binaries against a newer glibc, and they then build cleanly, copy successfully, and
# fail to execute — which reads as a corrupt binary rather than a base mismatch.
FROM rust:1-slim-bookworm AS build

RUN apt-get update -qq && apt-get install -y -qq \
      git pkg-config libssl-dev ca-certificates \
    && rm -rf /var/lib/apt/lists/*

# Cargo resolves the private pins over git, which needs a credential the crates.io
# protocol cannot carry. Using the git CLI lets the rewrite below apply.
ENV CARGO_NET_GIT_FETCH_WITH_CLI=true

# The sibling checkouts serve magic-context's `../` path dependencies and nothing else:
# every other repo names its dependencies by revision and cargo fetches those itself. So
# these track what magic-context builds against, NOT what another repo happens to pin,
# and pinning them to a consumer's revision produces compile errors in magic-context that
# read like portability problems and are not.
# A branch name is a moving target that the layer cache treats as a fixed one.
#
# The clone runs in a single layer, so a rebuild whose inputs are textually identical is
# served from cache no matter how far the branch has moved. The build then succeeds,
# reports every layer cached, and produces an image of whatever the branch pointed at when
# that layer was first created -- which is indistinguishable from a current image until
# something looks for a symbol that ought to be in it.
#
# Pass a commit for anything under test. `make e2e-image` resolves the local head, so the
# common case cannot silently reuse a stale layer.
ARG SUBC_REV=master
ARG COMMONS_REV=master
# Public Broca master, pinned to an immutable commit (the same rev as Cargo.toml).
ARG BROCA_REV=75959eec1d6bb3c07f22c91cb09a1244f919fda2
ARG MC_REV=master
ARG THALAMUS_REV=master
# Extra cargo features for magic-context. Empty by default.
#
# Some behaviour only happens under conditions a driven conversation cannot reach in this
# container -- a session would have to accumulate far more reclaimable history than the
# harness keeps before compacting itself. Those conditions are induced instead by switches
# compiled in behind a feature, so a build that does not ask for the feature has no path
# to them at all. Leaving this empty produces the ordinary image.
ARG MC_FEATURES=

# Side by side under one parent, because magic-context resolves commons and subconscious
# through `../` path dependencies rather than by revision. Its checkout layout is part of
# its build, so the image reproduces the layout rather than the individual repositories.
WORKDIR /src

# One layer per repo so a revision bump only rebuilds what it changes. The credential is
# mounted for the length of each command and is not present in the resulting layer.
# Git URL rewrites are scoped to private siblings; the public Broca release is fetched
# without the read token.
# --replace-all, because this setting ACCUMULATES: a second `git config` for the same key
# appends rather than replaces, and git uses the FIRST entry. When a layer below is cached
# from an earlier build it still holds that build's credential, so a later layer's fresh
# one is appended and ignored, and git reports the valid token as invalid.
RUN --mount=type=secret,id=gh_token \
    git config --global --replace-all url."https://x-access-token:$(cat /run/secrets/gh_token)@github.com/cortexkit/commons".insteadOf "https://github.com/cortexkit/commons" \
 && git config --global --replace-all url."https://x-access-token:$(cat /run/secrets/gh_token)@github.com/cortexkit/magic-context".insteadOf "https://github.com/cortexkit/magic-context" \
 && git config --global --replace-all url."https://x-access-token:$(cat /run/secrets/gh_token)@github.com/cortexkit/thalamus".insteadOf "https://github.com/cortexkit/thalamus" \
 && git clone -q https://github.com/cortexkit/subconscious.git subconscious \
 && git -C subconscious checkout -q ${SUBC_REV} \
 && git clone -q https://github.com/cortexkit/commons.git commons \
 && git -C commons checkout -q ${COMMONS_REV} \
 && git clone -q https://github.com/cortexkit/broca.git broca \
 && git -C broca checkout -q ${BROCA_REV} \
 && git clone -q https://github.com/cortexkit/magic-context.git magic-context \
 && git -C magic-context checkout -q ${MC_REV} \
 && git clone -q https://github.com/cortexkit/thalamus.git thalamus \
 && git -C thalamus checkout -q ${THALAMUS_REV}

RUN --mount=type=secret,id=gh_token \
    git config --global --replace-all url."https://x-access-token:$(cat /run/secrets/gh_token)@github.com/cortexkit/commons".insteadOf "https://github.com/cortexkit/commons" \
 && git config --global --replace-all url."https://x-access-token:$(cat /run/secrets/gh_token)@github.com/cortexkit/magic-context".insteadOf "https://github.com/cortexkit/magic-context" \
 && git config --global --replace-all url."https://x-access-token:$(cat /run/secrets/gh_token)@github.com/cortexkit/thalamus".insteadOf "https://github.com/cortexkit/thalamus" \
 && cargo build --release --manifest-path subconscious/Cargo.toml --bin ck-subc \
 && cargo build --release --manifest-path subconscious/Cargo.toml --bin ck-subc-mcp \
 && cargo build --release --manifest-path thalamus/Cargo.toml --bin ck-thalamus \
 && cargo build --release --manifest-path thalamus/Cargo.toml --example subc-query \
 && cargo build --release --manifest-path magic-context/Cargo.toml \
     ${MC_FEATURES:+--features ${MC_FEATURES}} \
 && cargo build --release --manifest-path broca/Cargo.toml


FROM node:22-bookworm-slim

RUN apt-get update -qq && apt-get install -y -qq \
      ca-certificates python3 sqlite3 procps \
    && rm -rf /var/lib/apt/lists/*

# Pinned, because this image is where harness behaviour gets measured. An unpinned
# install makes the artifact under test whatever npm served that day, so a result cannot
# be attributed to a version and a behaviour change cannot be told from a rebuild.
#
# Raise this deliberately: function-hook declarations are early access and may change
# between releases, so a bump carries a re-read of what the hooks still promise.
ARG CLAUDE_CODE_VERSION=2.1.278
RUN npm install -g "@anthropic-ai/claude-code@${CLAUDE_CODE_VERSION}" \
 && claude --version

COPY --from=build /src/*/target/release/ck-* /usr/local/bin/
# Reads a module's own status surface. Without it the only evidence available inside the
# container is what the modules wrote to disk, which cannot show a counter.
COPY --from=build /src/thalamus/target/release/examples/subc-query /usr/local/bin/

# The whole stack runs as one unprivileged user, which is what the harness requires and
# what the modules already assume.
#
# The harness refuses to skip permission prompts while running as root, so it cannot be
# root; and the daemon's connection files carry an authentication token and are written
# readable only by their owner, so a harness under a different user cannot reach the
# tools. Sharing one user satisfies both without widening a credential's permissions,
# and matches how the stack runs outside a container.
RUN useradd -m -u 1001 ck \
 && mkdir -p /state /run/ck \
 && chown -R ck:ck /state /run/ck

USER ck
WORKDIR /state/work

# A plugin placed here auto-loads next session as <name>@skills-dir, which is the only
# install path that needs no marketplace and no interactive step.
#
# It observes and delegates, so it does not change what the compaction stages measure --
# see the comment in observer.ts for why that matters and how it is arranged.
COPY --chown=ck:ck hook-probe /home/ck/.claude/skills/thalamus-hook-probe
