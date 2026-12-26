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

There are two commands. `restore` takes a whole backup into use, on the computer it was
made on and on a new one, and can go back. `restore-install` places one store file, such
as a rollback snapshot. Stop the module with a terminal stop
(`ck module stop thalamus-harness`) before either of them, so its held hosts stop too.

### A whole backup

```sh
ck-thalamus-harness restore <folder> [--check] [--json] [--replace]
ck-thalamus-harness restore --undo <undo folder> [--json]
```

`<folder>` is where Engram restored this module's entries of the backup. Its
`restore.json` says where each entry is; without that file each one is in the folder of
its name: `thalamus-harness_store`, `_removals`, `_closed-history` and `_payer`. The copies
can be minutes apart from each other. Only the store has to be there. What happens
depends on what this computer has:

| The data directory | What `restore` does |
|---|---|
| The store the backup was made of, or no store and no `store.high-water` | Replaces the store and its closed messages, as `restore-install --from-backup` does. If the removals journal is missing, the backup's is put in place first. Without a store, the backup's `payer/` is placed too |
| Another store without a chat: the module has started on a new computer | Everything of that store goes to the undo folder: `store.db` with its side files, `store.high-water`, `removals/`, `closed-history/` and `payer/`. The backup's files take its place |
| Another store with chats | Refuses with `live-store-has-chats` and says how many. With `--replace` it does as in the line above |

The chats of two computers can't be joined in one store. With `--replace` the chats that
were on this computer disappear from it, and are kept in the undo folder. A session counts
as a chat until it has expired. A store that can't be read and isn't known to be the
backup's own counts as one with chats.

The new files are staged and checked beside the live ones and placed by renames, all of
them or none. A file `PLACING` in the undo folder says what was going to move, so that the
next run finishes or undoes a placement that was killed. Then it becomes `PLACED`.

`--check` only tries: it does every check, also those on the staged copy, and removes that
copy again. It may make an empty data directory, and it takes the store's lease, which counts up
a number in the lease file. It
refuses with `interrupted-install` while an earlier placement is unfinished, since only a
real run settles that.

`--undo` puts the files of an undo folder back and moves what is there now into an undo
folder of its own, for a module that isn't well after a restore. It has the same guards,
and the same call finishes one that was killed. It refuses a folder that isn't an undo
folder of this data directory (`undo-folder-unknown`), one whose files went back already
(`undo-folder-used`), and one that lacks a file (`undo-folder-incomplete`). It also undoes a
`restore-install`. An undo folder from a build before this command has no record, so its
files are moved back by hand.

With `--json` the last line on stdout is one object:

```json
{"result": "placed", "code": "placed_waiting_not_sent", "sentence": "…", "undo": "<folder>",
 "comes_back": [{"what": "chats", "count": 312}], "here_now": [{"what": "chats", "count": 0}],
 "needs_bytes": 1048576}
```

`result` is `placed`, `would_place` (with `--check`) or `refused`. `sentence` is for a
person, and `code` stands for it, so that an app can use words of its own:
`placed_waiting_not_sent`, `would_place_waiting_not_sent`, `undone`, or the reason of a
refusal. `undo` is there only with `placed`. `comes_back` and `here_now` are empty lists
when the number of chats isn't known. `needs_bytes` is the room that the placement takes
beside the backup's folder, whose files it copies; `--check` takes it for a moment, too. A
refusal that came before it was known leaves it out. The exit code is 0 if the backup was or
would be placed, 1 if it was refused, and 2 for a wrong call. The codes don't change; the
sentences may.

**Nothing runs a second time.** The backup's computer went on after the copy was made. So
the next start, before it serves or recovers anything, ends what the copy still had open:

- a message that waited in line or was under way is `delivered: unknown`. It is never sent;
  its words stay in the send's record, and its sender can send them again.
- a run that was open or waited to be resumed ends `interrupted` (`runner_crash`). One that
  was to be stopped, or that waited for a yes to spend more, ends `cancelled`.
- a call to a tool gets an unknown outcome and isn't sent again, also if it only reads. A
  late result that was still owed isn't waited for.
- a person's command ends `outcome_unknown`, and a question to a fork of a chat isn't asked again.
- the prompt cache isn't kept warm until a chat's next turn.

This is so after every restore from a backup, wherever it was made. An ordinary start, a
start after a power loss and a rollback snapshot leave all of that as it is.

### A single store file

Engram restores this module's store as a plain SQLite file, `store.db` with no
`-wal` or `-shm`, into a directory you choose. It does not put the file in place.
To place it by itself, run:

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
  a fresh one this machine created after the loss, use `restore` with the backup's whole
  folder, which sets the fresh store aside, or move `store.db` and `store.high-water` out
  of the directory and rerun;
- it records a migration version newer than this binary (`namespace-ahead`), the
  same rule as `--migration-chains` and the rollback-floor check;
- this build cannot migrate and open the copy (`verify-failed`).

On success the previous `store.db`, `store.db-wal`, `store.db-shm`,
`store.db-journal`, any prior `restore-from-backup` marker and a replaced `closed-history/` are in
`<dir>/restore-undo/<UTC stamp>/` and the command
prints where. A live store that cannot be read does not stop the install: a damaged
store is what a restore is for. The command says it could not read it, and its
files go to the undo folder like any other. To undo, stop the module and run `restore --undo`. `store.high-water`,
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
says `backup: false`, and ends what the copy still had open, as after `restore`. If startup stops midway, it finishes on the next start.
Host copies still present are cleaned up after startup through the host's
reader gate. No restored session is served with only part of its data.
`--rollback-snapshot` creates no marker, and replacing `store.db` for a local
rollback never triggers this removal on its own. A marker naming a different
file is reported in health and is not applied. The backup service may retain
captured bytes until its own retention expires.
