# thalamus-harness-module

`ck-thalamus-harness`, the binary that runs as the `thalamus-harness` module, which
hosts OpenCode 2 sessions on a shared heads server and an optional workers server,
and also hosts Pi heads and Claude Code sessions. It
serves `llm-runner/v1` for its sessions, records every delivery in the receipt ledger
and applies Magic Context, CortexKit's context manager, through the compaction
contract.

Pi heads run on Unix and Windows. On Windows, configure the [npm CLI entry and
the Node executable's folder](../../docs/module-surface.md#32-hosted-heads).
Claude Code hosting works with the native executable on Linux, macOS and Windows.
The [real-host test setup](../../STRUCTURE.md#tests-that-need-a-real-host)
shows how to stage the pinned Windows executable.

- [Architecture](../../ARCHITECTURE.md): the module and its hosts, one turn's flow,
  compaction, storage and lifecycle.
- [Structure](../../STRUCTURE.md#crates): what each folder of this crate holds.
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
Stop the module with a terminal stop (`ck module stop thalamus-harness`) so its held
hosts stop too, then run:

```sh
ck-thalamus-harness restore-install --from-backup <restored-db> [--into <dir>]
```

`--into` defaults to the module's data directory, `<data home>/cortexkit/thalamus-harness`
(set `XDG_DATA_HOME` to point the default elsewhere). Use `--rollback-snapshot`
instead if you are placing a snapshot taken on this machine before deployment.
Engram restores each entry of the backup into a folder of its own. Give the command the
file in `thalamus-harness_store/`: with `--from-backup` it also takes the folder
`thalamus-harness_closed-history/` beside it, the encrypted old messages of chats that
changed their harness, and puts it in place as `closed-history/` together with the store.
Either both are placed or neither. A backup of an older version has no such folder; the
command says so, places the store, and leaves the `closed-history/` that is there. The key
of these files is in the vault and comes back with the vault's own backup.

A copy with any starter policy set to `backup: false` requires one of these
flags; the command will not guess whether to keep those sessions.

It checks holders before taking the lease, then checks again while holding it before
placing the copy. Either check refuses if a holder record is unreadable or its processes
are not proven gone (`hosts-may-be-alive`). A restart-mode stop is not enough.

The checks below refuse without installing the new store. Taking the lease can
advance its epoch. If an earlier placement was interrupted, the command may also
put its previous files back before checking the live store and verifying the new copy:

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

On success the previous `store.db`, `store.db-wal`, `store.db-shm`,
`store.db-journal`, any prior `restore-from-backup` marker and a replaced `closed-history/` are in
`<dir>/restore-undo/<UTC stamp>/` and the command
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

`--from-backup` places a durable marker bound to that file and its excluded
session lineages. At the next start, before serving or recovering hosts, the
module journals and removes each marked session whose frozen starter policy
says `backup: false`. If startup stops midway, it finishes on the next start.
Host copies still present are cleaned up after startup through the host's
reader gate. No restored session is served with only part of its data.
`--rollback-snapshot` creates no marker, and replacing `store.db` for a local
rollback never triggers this removal on its own. A marker naming a different
file is reported in health and is not applied. The backup service may retain
captured bytes until its own retention expires.
