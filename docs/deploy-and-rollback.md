# Deploy and roll back

This guide replaces a running `ck-thalamus-harness` with a new build, and puts the
previous build back if needed. The executable runs as one module, `thalamus-harness`,
with one store. Paths are placeholders: `<placed binary>` is the `program` path in the
daemon's module entry, and `<store>` is the module's `store.db`, by default
`<data home>/cortexkit/thalamus-harness/store.db`.

The checks below read the binary that will actually run and the store it will open. A
check against a copy proves nothing about the placed file.

## 1. Build

```sh
cargo build --locked --release -p thalamus-harness-module   # target/release/ck-thalamus-harness
target/release/ck-thalamus-harness --version
```

The version line names the commit (`ck-thalamus-harness <version> (commit <sha>)`). A
build from a modified tree prints `(dirty)`; do not deploy it. The module starts
hosted Pi heads only for a build that names its commit.

## 2. Check the rollback floor

Keep the currently placed binary as the rollback copy, then run, for the module's
live store:

```sh
python3 probes/rollback_floor_check.py \
  --staged target/release/ck-thalamus-harness \
  --store <store> \
  --rollback <rollback copy>
```

- Exit `0`: safe. By the chains each binary reports, the staged build can open the
  store, and the rollback copy can open it after the staged build has migrated it.
- Exit `1`: refused. The report names each namespace. Do not deploy: either the staged
  build cannot open the store, or it would migrate the store past what the rollback copy
  can read.
- Exit `2`: could not measure. Treat it as refused.

The check opens the store read-only, so it is safe against a live store. Its rules are in
[data model](data-model.md#5-the-rollback-floor).

## 3. Place the build

1. Copy the staged binary to `<placed binary>`.
2. Place the host code the build expects: the OpenCode 2 plugin folder that
   `thalamus-harness`'s configuration names in `opencode2.plugin`, and, for hosted Pi
   heads, `pi-extension/thalamus/` as `<module data folder>/pi-extension-<first
   nine hex digits of the commit>/`.
3. Have the daemon restart the module. A module whose daemon connection closes stops
   its runner and hosts and releases its store lease for its replacement.

A module that keeps running across the copy still launches hosts from its own build:
on Linux it re-executes its running image, and elsewhere it pinned its executable in
`host-supervisor/` at start.

## 4. Verify

- `<placed binary> --version` names the new commit.
- The daemon's `health.check` for the module answers `Ok`, or `Degraded` with a detail
  you expect (see [module surface](module-surface.md#5-health)). `store`, `lease` and
  `migration` must be ready.
- The module's log in `<data home>/cortexkit/thalamus-harness/logs/` records the start.

Signing or otherwise rewriting a placed file changes its bytes, so compare `--version`
output, never file digests.

## 5. Roll back

1. Copy the rollback copy back to `<placed binary>`, with the host code it expects.
2. Have the daemon restart the module.
3. Verify as in §4, with the earlier commit in `--version`.

Rolling back is safe only if §2 passed for the deployment being undone. If a chain was
migrated past the rollback copy's version anyway, the rollback copy refuses to open the
store and serves no sessions from it. Migrations have no reverse, so recovering from
that state means deploying a build that knows the store's versions.

## 6. Reclaim dead history lines

A store written by builds that never deleted the history lines sessions left behind can
hold most of its rows on such lines ([data model](data-model.md#history-lines)). The
running module deletes new ones as they appear; a large backlog is deleted once, offline,
with `reclaim-lines` ([module surface](module-surface.md#34-deleting-dead-history-lines-offline)):

1. On a copy of the live store (a copied module data folder holding `store.db` and, if
   present, `store.db-wal`), run `<placed binary> reclaim-lines --data <copy folder>
   --dry-run`, then the same without `--dry-run`. Compare the two runs' counts, and note
   the time of the deletes, of `VACUUM` and of the integrity check, and the file size
   after: they are what the live run will take.
2. Plan a stop at least that long. Take a snapshot of the store, then stop the module.
3. Run `<placed binary> reclaim-lines --data <module data folder>`. It refuses while a
   module holds the store (`module_running`) and when the store's folder hasn't room for
   another copy of the file (`not_enough_space`). It must end with `integrity_check: ok`.
4. Start the module and verify as in §4; compare the row counts and the file size with
   the rehearsal.

To undo it, put the snapshot back and start the build that ran before.
