# Harness session-events private-bus smoke

`session_events::live::tests::private_daemon_publication_smoke` is an opt-in Mac
test, not a CI job. It uses published `cortexkit-bus-testkit = 0.1.0` to supervise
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

## Current upstream blocker

**Testkit 0.1.0 cannot yet run this test to completion.** Its generated daemon
configuration omits `storage`, and `DaemonOptions` has no storage/config override.
The pinned daemon consequently supplies no `HELLO_ACK.storage`; the harness
reports `HELLO_ACK has no storage descriptor` and never creates the publisher.
The smoke fails waiting for its first publisher snapshot, before event injection.
There is deliberately no fixture-synthesized descriptor or storage fallback.
Use a subsequent kit release exposing daemon storage configuration, configure a
SQLite backend in the private daemon, and rerun the command below.

Both ck-subc and ck-bus at `668dfbde461d30aa63580dd032c91cf3f1b75f5f` were built
and exercised on macOS: broker bootstrap, claustrum signing, credential issuance,
module registration, and the scope owner's `scope.sync` succeeded. No newer
ck-bus revision is needed for those steps. Publication/retrieval assertions remain
unexecuted until a testkit release can enable the daemon's SQLite storage backend.

## Exact Mac command

From the Thalamus repository root, with NATS >=2.10 on PATH (verified with 2.15.0):

```sh
SUBC="$HOME/.local/share/cortexkit/thalamus/verification/subc031-668dfbde"
test "$(git -C "$SUBC" rev-parse HEAD)" = 668dfbde461d30aa63580dd032c91cf3f1b75f5f
(cd "$SUBC" && cargo build --locked -p subc-core -p ck-bus --bin ck-subc --bin ck-bus -j 4)
CK_SUBC_BIN="$SUBC/target/debug/ck-subc" \
CK_BUS_BIN="$SUBC/target/debug/ck-bus" \
CK_NATS_SERVER_BIN="$(command -v nats-server)" \
CK_BUS_TESTKIT_REQUIRE=1 \
cargo test --locked --manifest-path probes/harness-session-events-bus/Cargo.toml \
  --test bus session_events::live::tests::private_daemon_publication_smoke \
  -- --ignored --exact --nocapture
```

With the pinned 0.1.0 kit this command **fails at storage** because the kit cannot
enable the daemon's storage backend, so the harness receives no storage descriptor.
`CK_BUS_TESTKIT_REQUIRE=1` makes missing prerequisites fail, rather than the kit's
default early-return skip. The test reads those four kit variables; internally
generated fixture environment includes `THALAMUS_HARNESS_CONFIG`,
`SESSION_EVENTS_TRIGGER`, and `FIXTURE_EVIDENCE`. Launch credentials come only
from the supervised private generation, never from operator environment input.

## Dependency isolation and checks

The first attempt added the kit as a module dev-dependency. That introduced
subc-protocol 0.32, subc-client-rs 0.29, subc-control 0.31 and subc-transport 0.13
alongside the workspace's older wire group; `probes/pin_reachability.py` refused
the lock/daemon version mismatch. The ignored-test catalogue (which refuses
unregistered ignored tests) and latch audit (which inventories persistent verdict
slots) passed. The test was
therefore moved here with its own workspace and lockfile. The root workspace's
pins, daemon revision and Cargo.lock are unchanged. The kit remains a versioned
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
