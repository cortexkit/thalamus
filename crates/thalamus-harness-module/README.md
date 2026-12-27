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
ck-thalamus-harness restore --here [--json]
ck-thalamus-harness restore --undo <undo folder> [--json]
```

`ck restore` brings a whole computer back and calls each of the three with `--run <id>`. The
command then asks the service about that run (`restore.run`) and acts only in its own step:
the phase, the backup's folder with the digest of its `restore.json`, and the undo folder
have to be the ones the service names, and the data lies where the service says. Any other
answer, or none, refuses with `run_unknown` and changes nothing. `--into` and `--replace` are
for a restore by hand.

`<folder>` is where Engram restored this module's entries of the backup. Its
`restore.json` says where each entry is; without that file each one is in the folder of
its name: `thalamus-harness_store`, `_removals`, `_closed-history` and `_payer`. The copies
can be minutes apart from each other. Only the store has to be there. What happens
depends on what this computer has:

| The data directory | What `restore` does |
|---|---|
| The store the backup was made of, or no store and no `store.high-water` | Places the backup, keeping chats created since it was made. For chats on both sides, the backup wins. If the removals journal is missing, the backup's is put in place first. Without a store, the backup's `payer/` is placed too |
| Another readable store | Places the backup and carries this computer's chats and billing rows into it. If both stores have a chat, the copy here wins unless it was left behind by a move and the backup's was not |
| An unreadable store | `--here` names it as `{"what": "unreadable"}`. Its files go into the undo folder only with the person's yes: in a run of the service the confirmed plan has to name it (otherwise `plan_changed`), by hand it needs `--replace` (otherwise `would_delete`). Billing records that can't be read are always refused (`here_unreadable`), since nobody can say what they held |

The new files are staged and checked beside the live ones and placed by renames, all of
them or none. A file `PLACING` in the undo folder says what was going to move, so that the
next run finishes or undoes a placement that was killed. Then it becomes `PLACED`.

`--check` only tries: it does every check, also those on the staged copy, and removes that
copy again. It may make an empty data directory, and it takes the store's lease, which counts up
a number in the lease file. It
refuses with `interrupted_install` while an earlier placement is unfinished, since only a
real run settles that. (Codes in this section are the JSON codes of `restore`.)

`restore.json` may name an `undo` member: an absolute path to an empty folder of the
service's making on the data folder's disk, not a link. When it is there, what the
restore replaces goes into that folder and `incoming` is staged inside it instead of
making a folder under `restore-undo/`; the answer's `undo` names it. If it isn't
absolute, isn't a folder, holds files or is a link, the description is refused
(`folder_unreadable`). After an undo the same folder can be named again for the next try. `restore_run`, `to` and other members the command doesn't know
are passed over, but an `id` or a `path` named twice (also for an entry that isn't
ours, or one path inside another) refuses the description.

`--undo` puts the files of an undo folder back and moves what is there now into an undo
folder of its own, for a module that isn't well after a restore. For a caller-named folder
that is `taken-back/` inside it; one from an earlier try keeps its files as `taken-back-1`. It reads only the payer
store in the data folder, to carry back bills written since placement. If that store can't be read, undo warns
and continues; the files are still kept in the undo folder.
For our own undo folders it has the guards of before: it refuses a folder that isn't
an undo folder of this data directory (`undo_folder_unknown`), one whose files went
back already (`undo_folder_used`), and one that lacks a file (`undo_folder_incomplete`).
For a caller-named folder it works whatever state a cut left it in: from an empty one,
or one holding only `incoming` (which it cleans away), it changes nothing and answers
`nothing`; half exchanged, it puts back what was exchanged and answers `undone`; full,
it answers `undone` as above. Calling it again on such a folder answers `nothing`.
It also undoes a `restore-install`. An undo folder from a build before this command
has no record, so its files are moved back by hand.

With `--json`, `restore` (also `--check` and `--undo`) prints progress lines on stdout
before the answer, each on one line and flushed at once, and keeps the answer as the
last line. A phase prints one line when it begins and then at most one every ten
seconds, only when work went on since the previous line (never on a bare timer, so a
hung disk stays silent). Copies report `what: "bytes"` with `done` and `total`;
integrity checks and migrations report `what: "checks"` with `done` counting up and no
`total`. One example line before the answer:

```json
{"progress":{"done":1048576,"total":10485760,"what":"bytes"}}
{"result": "placed", "code": "placed", "sentence": "…", "undo": "<folder>",
 "comes_back": [{"what": "chats", "count": 312}], "here_now": [],
 "needs_bytes": 1048576}
```

`result` is `placed`, `would_place` (with `--check`), `undone` (an undo that put files
back), `nothing` (an undo of a caller's folder that had nothing to put back) or
`refused`. For each good result `code` is its own name (`placed`, `would_place`,
`undone`, `nothing`). `sentence` is for a person, and `code` stands for it (1 to 64
characters of `a-z`, `0-9` and `_`, starting with a letter), so an app can use words of
its own. Shared refusal codes are `update_required` (also when `entries[].formats` names
a format number higher than this program reads), `other_module`, `folder_unreadable`,
`in_use` and `run_unknown` (`--run <id>` is accepted and refuses with `run_unknown` in
this build); other refusals keep their meaning with underscores (`hosts_may_be_alive`,
…). `undo` is there with `placed` and `undone`. `comes_back` counts only chats in the
backup. `here_now` names no lost chats for a readable store; `--here` checks that without
placing anything. `needs_bytes` includes the live store snapshot and carried sealed files
as well as the backup files copied beside the backup's folder. `--check` takes that room
for a moment, too. A refusal that came before it was known
leaves it out. The exit code is 0 for `placed`, `would_place`, `undone` and `nothing`,
1 for `refused`, and 2 for a wrong call (which prints its reason on stderr and no answer
line). The codes don't change; the sentences may.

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
