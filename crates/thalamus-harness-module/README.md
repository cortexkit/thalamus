# thalamus-harness-module

`ck-thalamus-harness`, the supervised harness module: it serves `llm-runner/v1`
for sessions it runs in private OpenCode 1 hosts, records every delivery in the
receipt ledger and serves `agent-data/v1`.

- [Architecture](../../docs/architecture.md#the-harness-module): hosts, bridges
  and the delivery flow.
- [The harness module as an llm-runner](../../docs/harness-llm-runner.md): the
  role surface and its `harness.host_start` extension.
- [Module surface](../../docs/module-surface.md#3-ck-thalamus-harness): flags,
  configuration, management operations and health.
- [Delivery receipt contract](../../docs/delivery-receipt-contract.md).
- [Agent data](../../docs/agent-data.md): moves through Engram's session door.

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

A restore brings back whatever the snapshot holds. Sessions deleted or expired
after the backup was taken come back with it: nothing outside the store records
their removal yet.
