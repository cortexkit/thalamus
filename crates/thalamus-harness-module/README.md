# thalamus-harness-module

`ck-thalamus-harness`, the binary that runs as the `thalamus-harness` module, which
hosts OpenCode 2 sessions on one shared server, Pi heads and Claude Code sessions. It
serves `llm-runner/v1` for its sessions, records every delivery in the receipt ledger
and applies Magic Context, CortexKit's context manager, through the compaction
contract.

- [Architecture](../../docs/architecture.md): the module and its hosts, one turn's flow,
  compaction, storage and lifecycle.
- [Structure](../../docs/structure.md#crates): what each folder of this crate holds.
- [The llm-runner surface](../../docs/harness-llm-runner.md): what the module declares
  to each harness's sessions and how it behaves.
- [Module surface](../../docs/module-surface.md): command line, configuration, data
  folders, management operations and health.
- [Delivery receipt contract](../../docs/delivery-receipt-contract.md).
- [Data model](../../docs/data-model.md): the store, its migration chains and restore
  detection.

## Operator: placing a restored store

Engram restores this module's store as a plain SQLite file, `store.db` with no
`-wal` or `-shm`, into a directory you choose. It does not put the file in place.
Stop the module, then run:

```sh
ck-thalamus-harness restore-install <restored-db> [--into <dir>]
```

`--into` defaults to the module's data directory, `<data home>/cortexkit/thalamus-harness`
(set `XDG_DATA_HOME` to point the default elsewhere). The command
takes one restored file and refuses any other argument before it reads anything.

It refuses with one line naming the reason, and leaves the live directory as it
was (once the lease is taken, the epoch in its lease file goes up; nothing else
changes), when:

- the module still holds its store (`module-running`). The check takes the
  store's own single-writer lease, so a running module is found however it was
  started. The lease is then held until the command ends, so the daemon cannot
  start the module halfway through.
- the restored file is missing, has a `-wal`, `-shm` or `-journal` beside it, is
  not a SQLite file, or fails `PRAGMA integrity_check`;
- it is another module's store (its migration namespaces or its owner row);
- it is a different store of this module than the one `store.high-water` describes
  (`store-id-mismatch`), the value the module's next start compares it with. With no
  usable sidecar, the live store's own id is compared instead. If the live store is
  a fresh one this machine created after the loss, move `store.db` and
  `store.high-water` out of the directory and rerun;
- it records a migration version newer than this binary (`namespace-ahead`), the
  same rule as `--migration-chains` and the rollback-floor check;
- this build cannot migrate and open the copy (`verify-failed`).

On success the previous `store.db`, `store.db-wal`, `store.db-shm` and
`store.db-journal` are in `<dir>/restore-undo/<UTC stamp>/` and the command
prints where. A live store that cannot be read does not stop the install: a damaged
store is what a restore is for. The command says it could not read it, and its
files go to the undo folder like any other. To undo, stop the module and move them back. `store.high-water`,
the Engram catalog, logs and every other file stay where they are. The sidecar
must stay: it describes the live store, and the module's next start compares the
restored copy with it, detects the restore and moves every never-reused number
(tags, notice sequences, history lines) past what was handed out before.

If the command is killed after moving the old files and before renaming the
copy, the directory has no `store.db` but the undo folder holds the old one and a
`PLACING` file. Run the same `restore-install` command again: once it has checked
the restored file and taken the lease, it puts those files back, says so, and
then installs. Do not start the module until it has.

A restore brings back whatever the snapshot holds, except removals: expired sessions
are recorded in the removals journal (`removals/` beside `store.db`), which the command
replays onto the restored copy before placing it and every start replays again, so
they stay removed.
