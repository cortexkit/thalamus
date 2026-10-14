# Deploy and roll back

This guide replaces a running `ck-thalamus` or `ck-thalamus-harness` with a new
build, and puts the previous build back if needed. Paths are placeholders:
`<placed binary>` is the `program` path in the daemon's module entry, and
`<store>` is the module's `store.db`. For the gateway, `proxy.status` reports the
store path as `storage.store_path`. The daemon stores module data under
`<data home>/cortexkit/<module id>/` by default.

The checks below read the binary that will actually run and the store it will
open. A check against a copy proves nothing about the placed file.

## 1. Build

```sh
cargo build --locked --release -p thalamus-module           # target/release/ck-thalamus
cargo build --locked --release -p thalamus-harness-module   # target/release/ck-thalamus-harness
target/release/ck-thalamus --version
```

The version line names the commit (`ck-thalamus <version> (commit <sha>)`). A build
from a modified tree prints `(dirty)`; do not deploy it.

## 2. Check the rollback floor

Keep the currently placed binary as the rollback copy, then run, with the staged
build and the live store:

```sh
python3 probes/rollback_floor_check.py \
  --staged target/release/ck-thalamus \
  --store <store> \
  --rollback <rollback copy>
```

For the harness module, pass `target/release/ck-thalamus-harness` and the harness
store; the check compares whatever the binaries print for `--migration-chains`.

- Exit `0`: safe. The staged build opens the store, and the rollback copy can open
  it afterwards.
- Exit `1`: refused. The report names each namespace. Do not deploy: either the
  staged build cannot open the store, or it would migrate the store past what the
  rollback copy can read.
- Exit `2`: could not measure. Treat it as refused.

The check opens the store read-only, so it is safe against a live store. The rules
it applies are in [data model](data-model.md#3-the-rollback-floor).

## 3. Place the binary

Copy the staged binary to `<placed binary>`. On macOS, sign the placed file with
hardened runtime and without the `get-task-allow` entitlement, then check the
placed file itself:

```sh
python3 probes/hardened_signing_check.py --binary <placed binary> --smoke
```

Exit `0` means the signature verifies, carries hardened runtime and does not
allow debugger attachment; `--smoke` also starts a temporary `ckdev-` named hard
link of it with `--help`. Exit `1` is refused and `2` could not measure; treat
both as refused. Re-signing with `codesign --force` without `-o runtime` silently
removes hardened runtime, so run the check after the last signing step.

Then have the daemon restart the module. A gateway whose daemon connection closes
exits on its own, releasing the loopback port and the store lease for its
replacement.

## 4. Verify

```sh
<placed binary> --version
cargo run --locked -p thalamus-module --example subc-query -- \
  <connection file> management thalamus '{"method":"proxy.status"}'
```

`<connection file>` is the connection file the running daemon publishes. Check, in
the `proxy.status` reply (see [reading proxy.status](reading-proxy-status.md)):

- `current_boot.started_at_ms` is after the restart;
- `storage.ok` is `true` and `descriptor_source` is `daemon`;
- when a transform is configured, `value_leg` is `installed` and
  `attach_epoch_check.status` is `ok`;
- after one Claude Code turn, `transform.turns_observed` has risen.

To confirm that a specific change reached the placed file, choose a string the
change introduced and check it against a reference build made from the same
source:

```sh
python3 probes/deploy_marker_check.py <placed binary> --against target/release/ck-thalamus <marker>
```

Signing changes a placed file's bytes, so compare `--version` output or markers,
never file digests.

## 5. Roll back

1. Copy the rollback copy back to `<placed binary>`, signing it on macOS and
   re-running `hardened_signing_check.py`.
2. Have the daemon restart the module.
3. Verify as in §4, with the earlier commit in `--version`.

Rolling back is safe only if §2 passed for the deployment being undone. If the
`mid` chain was migrated past the rollback copy's version anyway, the rollback
copy refuses the store: `storage.ok` is `false`, `value_leg` is
`store_boot_failed`, and the gateway refuses every managed turn with 503 while
still forwarding side requests. A harness module refuses a newer `harness_ledger`
in the same way. Migrations have no reverse, so recovering from that state means
deploying a build that knows the store's versions.
