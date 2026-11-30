# Harness session-events private-bus smoke

`session_events::live::tests::private_daemon_publication_smoke` is an opt-in
integration test, not a CI job. It uses the published `cortexkit-bus-testkit` to supervise
ck-bus, a test build of thalamus-harness, and a private scope owner on a private
NATS server. Every executable is staged by the kit as a `ckdev-*` copy. No
installed ck-* executable, operator daemon, vault, harness host or provider quota
is used.

The harness fixture calls the normal `wire::run` implementation with a
feature-gated observation callback. The fixture writes a format-2 deployment with
no installed hosts. The daemon supplies storage, and the module starts its real
publisher without a `session_events` setting. The callback injects the same Pi `Idle`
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

The daemon supplies its own SQLite storage descriptor to the supervised module,
as it does in production. The fixture does not supply a descriptor or a storage fallback.

## Run the smoke test

The full smoke currently stops before opening storage with `claustrum module
secrets refused startup`. The private signer in `cortexkit-bus-testkit` 0.9.6
does not serve the module-secret operations Thalamus now requires. The command
below exercises the full path once the testkit supplies those operations. The
separate `hostless_fixture_config_passes_offline_preflight` test checks that the
fixture's deployment passes the real module's configuration preflight without
starting the daemon or bus.

From the Thalamus repository root, with `nats-server` >= 2.10 on `PATH`, point
`daemon_checkout` at a checkout of subconscious beside this one or supply your own
path. Use the revision in the root `Cargo.toml`'s `[workspace.metadata.subc-test-daemon]`
table for both `ck-subc` and `ck-bus`.

```sh
daemon_checkout="$(cd ../subconscious && pwd -P)"
(cd "$daemon_checkout" && cargo build --locked -p subc-core -p ck-bus --bin ck-subc --bin ck-bus -j 4)
CK_SUBC_BIN="$daemon_checkout/target/debug/ck-subc" \
CK_BUS_BIN="$daemon_checkout/target/debug/ck-bus" \
CK_NATS_SERVER_BIN="$(command -v nats-server)" \
cargo test --locked --manifest-path probes/harness-session-events-bus/Cargo.toml \
  --test bus session_events::live::tests::private_daemon_publication_smoke \
  -- --ignored --exact --nocapture
```

The `cargo test --test bus` command above fails when the bus or daemon cannot start,
without setting `CK_BUS_TESTKIT_REQUIRE=1`. It reads the three binary-path variables
above; internally
generated fixture environment includes `THALAMUS_HARNESS_CONFIG`,
`SESSION_EVENTS_TRIGGER`, and `FIXTURE_EVIDENCE`. Launch credentials come only
from the supervised private generation, never from operator environment input.

## Dependency isolation and checks

This probe has a separate workspace and lockfile to keep the bus testkit's dependency
graph out of the production workspace. It uses the same daemon wire crate versions
as the root workspace; see this probe's `Cargo.toml` and `Cargo.lock` for the current
pins. The kit is a **dev-dependency**, and the probe consumes the harness module by
path with the opt-in `test-support` feature.

```sh
cargo test --locked --manifest-path probes/harness-session-events-bus/Cargo.toml --no-run
cargo clippy --locked --manifest-path probes/harness-session-events-bus/Cargo.toml --all-targets -- -D warnings
cargo fmt --manifest-path probes/harness-session-events-bus/Cargo.toml -- --check
python3 probes/ignored_unit_tests.py  # also lists this workspace's bus test
```

This test is deliberately absent from CI. The observation callback is compiled
out of the production public API unless `test-support` is enabled.
