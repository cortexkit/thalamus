# Harness session-events private-bus smoke

`session_events::live::tests::private_daemon_publication_smoke` is an opt-in Mac
test, not a CI job. It uses published `cortexkit-bus-testkit = 0.1.1` to supervise
ck-bus, a test build of thalamus-harness, and a private scope owner on a private
NATS server. Every executable is staged by the kit as a `ckdev-*` copy. No
installed ck-* executable, operator daemon, vault, harness host or provider quota
is used.

The harness fixture calls the normal `wire::run` implementation with a
feature-gated observation callback. Configuration must enable `session_events`,
the daemon must supply storage, and the configured manager must create its real
publisher before the callback can run. The callback injects the same Pi `Idle`
`AdapterEvent` twice through `Publisher::observe`; it does not replace the bus,
credential RPC, durable body store, route handler or encoder.

The test subscribes to `ck.{acct}.event.thalamus-harness.>`, compares the actual
message body with the contract encoder's bytes, independently hashes those bytes
with SHA-256, and checks message-id, digest, session-ref and agent headers. After
two acknowledged publications it checks that JetStream retained exactly one
message. Core NATS subscriptions alone cannot prove deduplication because they
can receive duplicate publish attempts. It retrieves the same bytes and digest
using `events_get` through a daemon-attested owner scope, then checks that an
unscoped caller receives `event_not_visible`.

## Status

Passes on macOS with cortexkit-bus-testkit 0.1.1, which gives each supervised
module the daemon's own SQLite storage descriptor, as production does. Verified on
2026-10-18 with ck-subc and ck-bus built from subconscious
`668dfbde461d30aa63580dd032c91cf3f1b75f5f` and nats-server 2.15.0 (about 25 s).
When the workspace's test daemon pin (`[workspace.metadata.subc-test-daemon]` in the
root `Cargo.toml`) moved to the commit the production 0.36 daemon line and ck-bus
0.4.7 are built from, it passed on Linux on
2026-10-19 with ck-subc and ck-bus (0.4.7) built from subconscious
`481b9d4a8189ae42f4c691fb29bd9d3b464955eb` and nats-server 2.15.0 (about 54 s);
the Mac command below has not yet been rerun at that commit.
There is deliberately no fixture-synthesized descriptor or storage fallback.

## Exact Mac command

From the Thalamus repository root, with NATS >=2.10 on PATH (verified with 2.15.0):

```sh
SUBC="$HOME/.local/share/cortexkit/thalamus/verification/subc-81f6f4a2"
test "$(git -C "$SUBC" rev-parse HEAD)" = 81f6f4a22bf0b8c11fde1d0c79d03747442523b5"
(cd "$SUBC" && cargo build --locked -p subc-core -p ck-bus --bin ck-subc --bin ck-bus -j 4)
CK_SUBC_BIN="$SUBC/target/debug/ck-subc" \
CK_BUS_BIN="$SUBC/target/debug/ck-bus" \
CK_NATS_SERVER_BIN="$(command -v nats-server)" \
CK_BUS_TESTKIT_REQUIRE=1 \
cargo test --locked --manifest-path probes/harness-session-events-bus/Cargo.toml \
  --test bus session_events::live::tests::private_daemon_publication_smoke \
  -- --ignored --exact --nocapture
```

`CK_BUS_TESTKIT_REQUIRE=1` makes missing prerequisites fail, rather than the kit's
default early-return skip. The test reads those four kit variables; internally
generated fixture environment includes `THALAMUS_HARNESS_CONFIG`,
`SESSION_EVENTS_TRIGGER`, and `FIXTURE_EVIDENCE`. Launch credentials come only
from the supervised private generation, never from operator environment input.

## Dependency isolation and checks

The first attempt added the kit as a module dev-dependency. That introduced older
wire crates alongside the workspace's wire group; `probes/pin_reachability.py`
refused the lock/daemon version mismatch. The ignored-test catalogue (which refuses
unregistered ignored tests) and latch audit (which inventories persistent verdict
slots) passed. The test was therefore moved here with its own workspace and lockfile.
This workspace links the same wire group as the root workspace, kept level with it
so the two never disagree: subc-protocol 0.33, subc-client-rs 0.31, subc-control
0.33, subc-transport 0.14 and subc-os 0.1.16, with the bus testkit at 0.2.0 because
that is the release built on that group. The root workspace's pins, daemon revision
and Cargo.lock are unchanged. The kit remains a versioned
**dev-dependency**, only in this separate package; the harness module is consumed
by path with the opt-in `test-support` feature. The old transport-only unit smoke
was removed, not left as a second unregistered ignored test.

```sh
cargo test --locked --manifest-path probes/harness-session-events-bus/Cargo.toml --no-run
cargo clippy --locked --manifest-path probes/harness-session-events-bus/Cargo.toml --all-targets -- -D warnings
cargo fmt --manifest-path probes/harness-session-events-bus/Cargo.toml -- --check
python3 probes/ignored_unit_tests.py  # also lists this workspace's bus test
```

This test is deliberately absent from CI. The observation callback is compiled
out of the production public API unless `test-support` is enabled.
