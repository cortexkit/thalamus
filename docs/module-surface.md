# Module surface

Thalamus (Third-Party Harnesses) runs `ck-thalamus-harness` as the daemon module
`thalamus-harness`, which hosts
OpenCode 2 sessions, Pi heads, Claude Code and Antigravity sessions. The subconscious daemon starts
the module with `--subc <connection-file>`. Operators run the other commands below
directly. Some work offline; `harness`, `restore-agents`, `retention-apply`, `harness-move`,
and `repair-hidden-pi-replies --connection` contact the running module.

Requests reach a module through the daemon as `{"method": "<op>", "params": {...}}`. A
successful reply is `{"result": ...}`; a refusal is an error frame whose body is
`{code, message, detail?}`.

## 1. Command line

| Invocation | Effect |
|---|---|
| `ck-thalamus-harness --subc <connection-file>` | Run as `thalamus-harness`. |
| `ck-thalamus-harness --version`, `-V` | Print `ck-thalamus-harness <version> (commit <sha>)` and exit. A build from a modified tree prints `(dirty)`; one whose commit could not be read prints `(commit unknown)`. |
| `ck-thalamus-harness --migration-chains` | Print the main store's migration chains as `{"<namespace>": <highest version>}`, and exit without opening a store. It does not list the separate payer store's chain. See [data model](data-model.md). |
| `ck-thalamus-harness doctor check --json [--full]` | Check the module's files and write findings as JSON. `--full` also verifies checksums in plugin folders that supply them. |
| `ck-thalamus-harness doctor manifest` | Print the diagnostics manifest used by `ck doctor`. |
| `ck-thalamus-harness model-facts render --catalog <dir> --base <file> --out <dir> [--diff]` | Render the [model facts and OpenCode model list](model-facts.md) from saved catalog replies, without starting hosts or contacting Fusiform. |
| `ck-thalamus-harness --help`, `-h` | Print usage and exit. |
| `ck-thalamus-harness restore --here [--json] [--into <dir>]` | Report what a restore would lose without changing the store: nothing in a readable store, whose chats stay, or an unreadable store as `{"what": "unreadable"}`. |
| `ck-thalamus-harness restore <folder> [--check] [--json] [--run <id> or --replace] [--into <dir>]` | Place the backup that Engram restored to `<folder>`, with the module stopped. Keep this computer's non-expired chats and what waits in them. `--check` attempts the same work without placing any files. An unreadable store is refused unless a manual restore uses `--replace` to put it in the undo folder. `--json` puts the answer last, after any progress lines. Nothing that waited or ran in the backup runs a second time. `ck restore` passes `--run`: the command then asks the service whether this is its step and takes the folders and the place of the data from the answer. See [the module README](../crates/thalamus-harness-module/README.md#a-whole-backup). |
| `ck-thalamus-harness restore --undo <undo folder> [--json] [--run <id>] [--into <dir>]` | Put the files of an undo folder back in place, with the module stopped. What is there now moves to an undo folder of its own, or to `taken-back/` in a caller-named folder. Never opens the store files in place. With `--json` prints progress lines (if any) before the answer on the last line, which is `undone` or `nothing` for a caller-named folder. |
| `ck-thalamus-harness restore-install <restored-db> [--into <dir>] [--from-backup or --rollback-snapshot]` | Place one restored store file over the stopped module's store. For a whole backup use `restore`. Use `--from-backup` for a file from an Engram restore or `--rollback-snapshot` for a local rollback copy. One is required when the copy contains sessions marked `backup: false`. See [the module README](../crates/thalamus-harness-module/README.md#operator-placing-a-restored-store). |
| `ck-thalamus-harness session-rows --holder <holder-record> --session <id> [--head]` | Refused: holder secrets live in the module's private vault space, which an offline command cannot read. Use the saved-rows source with rows from a private copy of the server's store instead. |
| `ck-thalamus-harness session-rows --harness pi --file <journal> --session <id> [--head]` | Read a Pi session journal, read-only, and print its active branch as JSON lines `{"mid", "entry", "pi"}`. With `--head`, print the newest entry and the branch's latest model with its provider rules; a journal holds no context window. |
| `ck-thalamus-harness session-rows --rows <rows.jsonl> [--head --holder <holder-record> --model <provider>/<id> --directory <folder>]` | Read a moved OpenCode 2 session's input JSONL one row at a time, oldest first. Validate and collect all projected rows before printing; no server is contacted. The `--head` mode is refused too: its live model-limits lookup needs the holder's vault-only secret. |
| `ck-thalamus-harness install-moved-rows --data <module data folder> --session <id> --from <rows.jsonl>` | Check a moved OpenCode 2 session's rows file (every line one JSON message with an `id`, no id twice, at least one line), read as a stream, and put an owner-only copy in the module's `moved-rows` folder. Before copying, check for a file already waiting or taken; publication also refuses to replace a file at the waiting path. Run only one install at a time for a given session. Works with the module running or stopped. The first time the module reads the session's new messages from its OpenCode 2 server (when its owner starts the session on the runner, or at a server event before that), it checks the file against the server (its newest page and up to 32 lines sampled across the file, fetching by id only when the page does not include the row) and takes it in through the ordinary intake, a batch at a time, instead of listing the session from the server; a file the server disagrees with is refused, the session is named on health (`moved_rows`), and the module does not fall back to listing the session from the server. |
| `ck-thalamus-harness install-moved-view --data <module data folder> --session <id> --from <file>` | Put the first view of a session moved onto this runner into the module's `moved-views` folder; the runner checks and applies it before the session's next step. |
| `ck-thalamus-harness pi-head add --data <module data folder> --name <head> --session-file <file>` | List a Pi head for the module to run headless (§3). |
| `ck-thalamus-harness pi-head remove --data <module data folder> --name <head>` | Unlist a head; a running module stops it. |
| `ck-thalamus-harness pi-head list --data <module data folder>` | Print each listed head as one JSON line. A head that isn't started because its chat was released is named on stderr, with the command that unlists it. |
| `ck-thalamus-harness move-sessions --from <store> --to <store> --runner-from <module> --session <id>... [--harness <name>] [--dry-run]` | Copy sessions another runner hosted into this module's store, with both modules stopped (§3.3). Defaults to Pi unless `--harness` is set. |
| `ck-thalamus-harness launch-digests --data <module data folder>` | Print the configured held hosts' launch and plugin digests as JSON without launching or writing anything. |
| `ck-thalamus-harness stage-compatibility --holders <holder folder> --data <candidate configuration folder>` | Report whether this build can keep the hosts during placement, without contacting or starting them. See [live host compatibility](deploy-and-rollback.md#22-the-live-hosts-compatibility). |
| `ck-thalamus-harness restore-agents --connection <connection-file> [--session <session-ref>]... [--dry-run]` | Ask the running module to rebuild missing harness data from agent streams as an unscoped operator (§4). |
| `ck-thalamus-harness retention-apply --connection <connection-file> --owner-module <id> --policy-json <json> --sessions-file <path> [--dry-run]` | Assign a retention policy to eligible existing sessions as an unscoped operator (§4). The file has one session reference per line. The command submits batches of up to 500 and prints JSON counts (`applied`, `skipped`) and `skipped_sessions` with their reasons. With `--dry-run`, `applied` counts sessions that would receive the policy. |
| `ck-thalamus-harness harness-move translate --subc <connection-file> --session-ref <ref> --to <harness> --model <[provider/]id> [--session-name <name>] [--through-mid <mid>] [--dry-run]` | Translate an idle head on the running module (§4). `<harness>` is `claude-code` or `opencode2`; an unqualified model id uses `anthropic`. Pass prefrontal's prepared `session_id` as `--session-name` for Claude Code only. For a real move, pass the newest source message id recorded at `/ctx-wrapup` as `--through-mid`; a preview may omit it. |
| `ck-thalamus-harness harness-move abort --subc <connection-file> --session-ref <ref>` | Ask the running module to remove the pending translation and lift the source freeze (§4). |
| `ck-thalamus-harness harness-move reset-destination --subc <connection-file> --session-ref <destination-ref> --source-ref <source-ref>` | Set aside an unused Claude Code destination admitted after its move was canceled (§4). |
| `ck-thalamus-harness harness status [--json] [--subc <connection-file>]` | Print one line per agent program: its version, whether CortexKit installed it or it was found on this computer, "not verified yet" for a version that the signed version list doesn't name, the version that the list has when that is newer, with the command that gets it, and for a missing program the command that installs it. |
| `ck-thalamus-harness harness install claude-code\|antigravity\|opencode [--json] [--subc <connection-file>]` | Have the running module install a program, after the person confirmed it, and show the progress until it is done. A program that is there already is left as it is, unless it is CortexKit's own copy and its files changed: that one is downloaded again. An install that runs already is joined. |
| `ck-thalamus-harness harness remove claude-code\|antigravity\|opencode [--json] [--subc <connection-file>]` | Have the running module remove the copies it installed itself. A person's own copy stays. |
| `ck-thalamus-harness --manifest` | Print the registration manifest as JSON, with the built-in defaults and without starting a host. Only here it also has `cli_faces`: the names under which `ck` runs this program. |
| `ck-thalamus-harness reclaim-lines --data <module data folder> [--dry-run]` | Delete the dead history lines of every live session in the stopped module's store, then compact the file (§3.4). |
| `ck-thalamus-harness repair-hidden-pi-replies --data <module data folder> --session <session_ref> [--apply]` | Check the runner's index for historical Pi error replies that Pi hid after intake. Dry run by default. Stop the module before using either mode. |
| `ck-thalamus-harness repair-hidden-pi-replies --connection <file> --session <session_ref> --ordinal <n> [--ordinal <n> …] [--apply]` | Check only the listed ordinals while the module is running. With `--apply`, approve the daemon's operator prompt to repair them (§4). Do not combine with `--data`. |

Exactly one command is accepted. The whole argument list is parsed first, so an
unknown argument is refused before the launch nonce, the connection file or the daemon
is touched. Proven by `unknown_flag_is_refused_before_any_io` and
`version_and_migration_chains_are_offline` in `crates/thalamus-harness-module/tests/cli.rs`.

Started under the name `ck-harness` (`ck-harness.exe` on Windows), the program takes the
arguments of `harness`, so `ck harness install claude-code` runs `ck-harness install
claude-code`. Whoever installs the module creates that second name from `cli_faces`.

`harness` finds the daemon as `ck` does when `--subc` is absent. It exits 0 when it did
what was asked, 1 when it didn't, and 2 for wrong arguments. A person gets sentences:
results on stdout, refusals and failures on stderr. With `--json`, stdout has the module's
own replies, one per line, and nothing else; an install prints its first reply and then
each `harness.status` reply it polls, once a second. Until the module has answered an
install or a removal, the command neither writes to the terminal nor reads from it,
because the daemon may ask there whether it's the person. Ctrl-C during a download ends
only the command, with exit code 1; the module goes on.

`harness-move` writes the reply JSON to stdout and exits 0 for success or 1 for a
refusal. It writes usage and transport errors to stderr and exits 2.

`repair-hidden-pi-replies --data` takes the store lease in both check and apply modes. It reports the
ordinals it can repair, the number already indexed in their hidden form, and any
rows that block the repair. `--apply` updates only rows whose stored digests
match the original reply and that are outside the current compaction window
and no longer tracked by the provider's notice cursor. It leaves issued part
numbers reserved, raises the session's history version once, and sends no
compaction event. It also checks that the repaired replies read back from Pi's
journal, the window still has the same served bytes, and SQLite's `quick_check`
passes. Only the offline command runs `quick_check`. Take a backup before applying. The command does not edit Pi's journal. A Pi head
kept under its holder may keep running: if Pi changes a reply in the window meanwhile, the
window check fails and nothing is written.

The module has one mode. It runs a host only if it is enabled in the user settings and
there is a program for it (§2.1).

### Offline diagnostics

`ck doctor` runs these checks without starting hosts or contacting the daemon. A
check changes nothing on disk. It looks under `XDG_DATA_HOME` and `XDG_CONFIG_HOME`
and checks the paths named in the install file. Set both variables to absolute
paths if you invoke the module's `doctor check` command directly.

| Finding | What it means |
|---|---|
| `store.in_use` | A database has a SQLite write-ahead log or shared-memory file, so doctor skipped it. |
| `store.missing` | The main database is absent, as it is before the first start. |
| `store.schema_ahead` | The main or payer database was upgraded by a newer release; this build cannot use that schema. |
| `store.unreadable` | The main or payer database is damaged, or could not be read. `reason` is `damaged` or `not_readable`. The other checks still run. |
| `settings.invalid` | User settings break a rule the module checks in addition to the declared settings schema. |
| `deployment.none` | No agent program was set up on this computer yet: the install file is absent, there are no chats that need one, and no sign-in is known to need one. |
| `host.not_installed` | Claude Code or Antigravity is switched on, isn't on this computer, and no sign-in is known to need it. The text names the command that installs it. |
| `harness.claude_code_needed` | The vault holds a Claude plan's login, and Claude Code isn't on this computer. Known from `harness-sign-ins.json` (§2.2); replaces `host.not_installed` for Claude Code. |
| `harness.antigravity_needed` | The same for an Antigravity login. |
| `harness.opencode_needed` | OpenCode isn't installed, or only one that is too old, and there are OpenCode chats on this computer. Without one, a missing OpenCode isn't reported. The text names the version that is too old, as the module last found it. |
| `harness.pi_needed` | There are Pi chats on this computer, and no Pi that CortexKit can use. Without such chats, a missing Pi isn't reported. |
| `deployment.invalid` | The install file could not be read or did not pass deployment validation. |
| `host.executable_missing` | An enabled, installed host's program is missing or is not executable. |
| `host.version_unsupported` | A version named in the install file is not supported by this build. Doctor does not launch a program to ask its version. |
| `plugin.folder_missing` | A plugin, extension, loader, or sign-in folder named in the install file is missing. |
| `plugin.folder_altered` | A folder's recorded checksums could not be verified. Reported only with `--full`. |
| `data.permissions` | Other accounts can read or write one or more module data paths. Not checked on Windows. |
| `opencode.machine_config` | Machine-wide settings prevent OpenCode chats. |
| `claude_code.managed_policy` | Machine-managed policy prevents Claude Code chats. |
| `antigravity.managed_policy` | A company's `admin_settings.json` prevents Antigravity chats. |

This release reports problems but does not apply fixes automatically.

## 2. `thalamus-harness`

Check `role.describe` on the session's route before relying on a spending
promise. `decision_accounts_only` means a run with `route_decision_id` can't
spend on an account routing didn't grant for it. `card_withdrawal` is not
declared. That group would promise to take back an ended run's open approval
question even after a restart.
See [the runner surface](harness-llm-runner.md#what-roledescribe-declares).

On Linux and macOS, the module's HELLO advertises `live-upgrade/v1` in every build.
When a daemon issues a resume token and announces an in-place upgrade, the module
can reconnect to the replacement daemon without restarting. Other platforms do not
advertise this capability.

The module can host Claude Code sessions with the native Windows executable, and hosted
Pi through Node and Pi's npm CLI (see [hosted heads](#32-hosted-heads)). Native host
support is separate from
[Windows release availability](deploy-and-rollback.md).

### Agent moves

The manifest and `role.describe` advertise `agent-data/v1`. Its `agent-data` service
uses the internal bulk transport and only admits the daemon-stamped Entorhinal
principal. The service's own `describe` names the ref kinds and formats the destination
can import: OpenCode 2, hosted Pi, Claude Code, Antigravity and `thalamus-sealed-part`.
The chat's harness version and the formats recorded in the cut still have to match. A chat
goes on under the release that wrote it last. A computer also takes one that an older Pi, Claude
Code or Antigravity wrote, because these go on with their chats whenever they are updated; of
Antigravity only the releases whose steps this build knows. A chat of a newer release, and one of
any other OpenCode release, is refused `incompatible_version`. The `thalamus_agent_data`
migration namespace tracks the store schema for move state. This service is separate
from the offline `move-sessions` command and the operator's `restore-agents` command.

A cut carries the messages that the chat's own harness holds. A chat that has changed its
harness has its older messages only in sealed files, and each of its sealed parts is an item of
the cut beside the chat. `prepare` refuses a chat whose cut lacks a part it needs as
`participant_failed` with the reason `sealed_history_not_carried`. Nothing is frozen then.

A move can replace an unused restored copy once the chat is known to live on another computer.
`busy` answers `idle` and `diverged` answers `at_cut` without reading the whole chat. Before
staging the move, `import` checks that the arriving chat contains each message in the restored
copy's active message index. If the harness still has files for the chat, it also checks the
newest message there. If messages differ or the copies cannot be compared, `import` answers
`local_advanced`; the move stops and both copies stay as they are. If import succeeds,
`activate` replaces the restored records when it takes in the arriving ones. From the first
`import` until the move is activated or aborted, the chat isn't brought back from the backup.

On the first start after a backup restore, an unfinished move in the backup ends. A chat that
was frozen to leave is no longer frozen, and an arrival not yet activated loses its staged
data. Finished moves stay finished, and moves of chats kept from this computer's current store
are not ended by the restore.

Once `release` has closed the copy that stays here, that copy answers nobody: a chat that
lives on another computer or in an archive has
[one operation left here](harness-llm-runner.md#a-chat-that-lives-elsewhere), its owner's
`session.release`, which deletes the copy. The operations of `agent-data/v1` itself go on as
before. A later move or restore to this computer finds the closed copy and takes it up again,
or, after its deletion, nothing: it then imports the chat as one that was never here. While
the copy is still being deleted, `diverged` and `import` answer `unavailable`, and the driver
repeats them. While a move that comes back is staged, the release is refused
`session_moving`.

What travels of an Antigravity chat, in its backup and in a move, are the rows of the
agent's own database (its newest model request without the members that the agent takes out
itself at the next one, as far as the agent's program describes them by the known names), the
pictures the agent stored beside it for a tool's result, the
plan text the chat started with, and the description of the steps that the agent's program
carries, so the chat can be read without that program. The rest of the agent's folder stays
behind: its copies of long outputs, its logs and its sign-in. A line in an old message that
names such a file points nowhere on the other computer. If the plan text the chat started
with is no longer stored, the backup stops with `agent_stream_start_text_missing`, and with
`agent_stream_unsupported_journal` if the agent's database has a table whose rows can't be
told apart by one column.

The first start after upgrading to the move-enabled build begins filling Engram
containers named by session reference for existing heads. It uses the normal
background backup pacing and logs `head backup first-fill progress` per head with
`admitted_bytes` (history bytes Engram has accepted into the new container) and
`covered_bytes` (bytes Engram reports are in its cloud copy), and
`complete=true` once the first fill is covered. It does not copy or rename the old
containers. See the [rollback note](deploy-and-rollback.md#agent-moves-and-backup-backfill).

Which sessions are streamed, on OpenCode 2, Pi, Claude Code and Antigravity:

- an agent's own chat, whatever its policy says;
- any other session whose starter's `retention_policy` says `backup: true`. The policy is
  accepted by the same check; `backup: true` on another harness is refused
  `backup_unsupported`.

A chat goes on whatever Engram answers about its stream. After `lease_acquiring` and other
answers that end by themselves the module asks again, at most a minute apart. When another
computer has the stream (`lease_held_elsewhere`, `container_handed_off`), the chat's backup
stands still and Engram is asked again every five minutes, unless a move took the chat away
from here. Any other refusal stops the stream until the module's next start. Health names a
stopped stream (`agent stream stopped: <session>: <code>`), and one that Engram has taken
nothing of for over an hour (`not backed up for over an hour: <session>: <code>`), and drops
it when the backup goes on. `container_handed_off` is named only from the second time, because
it is also the usual answer right after a move.

The stream of a session without an agent ends with the session. Once the session was
released or has expired and is erased here, the module discards its container
(`session.discard`), at once and without asking Agents and Projects. Before each try it asks Engram
where the chat is (`session.status`): a store that was restored can hold a chat that goes on
on another computer. The stream of such a chat is left alone, also when the computer that the
backup is from still uses it, and without an answer the module asks again. The discard is owed in
the store and repeated until Engram takes it. An agent's stream is discarded only after
Agents and Projects has confirmed twice that the agent is deleted.

An OpenCode 2 stream names the server version that began it. When another version writes
on, the stream says so in a `record_remove` frame without ids that holds `host_version`.

#### Chats that come back after a restore

A start that finds its store restored lists the streamed sessions whose harness data are
missing (`harness_runner_bring_back`) and brings them back in the background, one at a time.
It also checks where a backed-up agent's chat belongs if the restored record says the chat
moved away or if its files are still present. A residence check does not change what the
chat's callers can do while the answer is pending. An ordinary start does not list new work.
A session that was released, has expired or goes on in another harness is left out.

A closed copy that now belongs here stays held while its history is taken in. A copy whose
chat lives elsewhere is held once the answer arrives, unless this computer has accepted a
send or started a run for it since the restore. In that case the module reports
`written_since_restore` and doesn't replace it. A held copy can be replaced by an arriving
move or by a verified backup when the chat belongs here again. Missing, unreadable or shorter
backup history does not authorize replacing it. The health report separates `checking` from
`waiting` and names checks or replacements that could not safely complete.
A journal can stay held even when native message IDs match if its bytes differ after adjusting
the backup's recorded working directory to the directory used on this computer.

Until its data are back, a session refuses every operation except `role.describe`,
`session.send_status` and `session.release`, nothing of it is recovered, and its stream isn't
written. One that is in use on another computer refuses `session.send_status`, too:

| Code | Meaning |
|---|---|
| `session_restoring` | It is being brought back, or waits. Repeat the call after `detail.retry_after_ms`. The message is written for the person, and `detail.reason` names the state: `restoring` ("This chat is being brought back from the backup."), `needs_folder` (choose a folder with `agent_streams.choose_folder`; `detail.folder` holds the old folder), `still_used` ("The computer that the backup is from still uses this chat. It comes back here a few minutes after CortexKit stops there.") or `failing` ("This chat couldn't be brought back from the backup yet. CortexKit keeps trying."). With `needs_owner`, which only a message gets and which has no `retry_after_ms`, the chat is here and can be read, but no module on this computer has registered its scope, so a turn would get no account. The chat goes on once that module's data are here, too. |
| `session_held_elsewhere` | It is in use on another computer, which the message names if it is known. It isn't brought back here while that is so. After its `session.release` the name stays held, and only a move brings the chat here. |
| `session_not_backed_up` | Its data are missing and the backup doesn't hold them. The backup is asked again once an hour, because the chat may reach it yet: this computer wasn't signed in to it, or the old one had not sent everything. |

Before a session is brought back the module asks two questions. `agent.session_residence` of
Agents and Projects must answer `here`, `not_registered`, or `unclaimed` at epoch 0. While it
answers `moving`, a move or a restore out of the archive brings the data, and this one waits.
If it gives no answer, only an agent's own chat waits. Then Engram's `session.status` must
answer `this_computer`, or `free` without `inUse`. A place that the module doesn't know counts
as another computer. An Engram without this operation is asked with an empty write at an
offset that no stream has. That finds a chat that this computer handed over, but on a
computer that never held the chat it can't tell that the chat is in use elsewhere.

A restored store can come from a computer whose user had other folders, so a session gets this
computer's places before anything of it is downloaded. The folder it works in is the first of
these that is a directory here:

1. the folder the person chose for this chat with `agent_streams.choose_folder`;
2. the `workdir` of its scope, as `scope.describe` gives it for the live epoch, whatever epoch
   the session was recorded under;
3. an approved, bound folder of its project. For a restore or a move, prefer the previous path
   if known, then a folder with the same last name if only one matches, then the first folder
   in the order that Agents and Projects gives (sorted by path);
4. the recorded folder.

Without any of them the session waits (`needs_folder`), and nothing is downloaded or written. It
is looked at again every minute, when somebody calls it, and when an agent comes to this
computer. Where the harness data belong is chosen by the harness's host, as for a session that a
move brings: a place in the module's own data folder, and for OpenCode 2 the server with the same
part (agents' chats or all others). A place that holds something else is refused by name
(`receiver_journal_path_taken`). The session's record, the locator of its data and the receipt of
an earlier move are changed in one transaction before the data are written. A session whose data
were lost on its own computer keeps every one of them.

The data can be newer than the restored store, so the messages beyond it are taken in before the
session answers again. No harness process is started for that, except OpenCode 2's server. They
get their numbers as any message does and belong to no run, and none of their calls is made
again. A session whose messages can't be taken in stays on the list
(`session_intake_failed`). Then the session is declared to the billing lists, which are in no
backup. It gets no limit for the restore, because the reader knows a reply that it counted by the
reply's id. The limit that an earlier move set (`imported_through_bytes`,
`imported_through_seq`) is set again behind the same reply. In the payer store every row counts
as written at the moment of the restore, so only a read from after that lets rows be deleted.

The record of a session that was over when the backup was made keeps the old computer's paths.
Its clean-up deletes nothing outside the module's data folder and doesn't wait for it.

The data themselves are written as `agent_streams.restore` below does it. An OpenCode 2 stream goes
only to a server that isn't older than the newest version that wrote it
(`agent_stream_host_version_differs`). After the import every message must be readable in the
server's database, otherwise the import is taken back (`agent_stream_import_incomplete`). A
stream that gives nothing is refused (`agent_stream_empty`), never rebuilt as an empty chat.
While Engram, the network or a server is away the module waits. After any other failure it
tries again after a minute, and the pause doubles up to six hours. Health has the component
`chats_from_backup`: its reason names the sessions that failed, and `chats` counts those that
wait and those without a folder (`needs_folder`, which is no fault), and names those that are in
use elsewhere or not backed up.

### 2.1 Configuration

The module reads two files at start: user settings choose how it runs, and the
deployment file describes what is installed. A harness runs only when its `enabled` setting
is `true`. A section in the deployment file is optional: without one, the module runs the
copy it finds on this computer, the person's own or, except for Pi, one it installed. HELLO
still advertises all supported
harnesses, but a send naming a harness that the user settings switch off is refused as
`harness_broken`, with the detail `{"subject": {"harness": ...}, "cause": "switched_off"}`
and a message that says where to switch it on. So is all other work that needs the harness:
starting a session, a side question, an import, and a read that only the running program can
answer (OpenCode's). What the module has stored, or can read from the harness's files, is
still served, and a repeated send that was accepted before gets its answer. A name that this
module doesn't know, or a harness that only the deployment file switches off, is refused as
`invalid_params {field: "harness"}`. When the search finds no usable copy, the send is
refused as `harness_not_installed` or `harness_broken`. A send whose model has no sign-in left
in the vault, or is gone, is refused as `provider_not_signed_in` or `model_unknown`
([sessions](harness-llm-runner.md#sessions)).

#### User settings

Edit `<config home>/cortexkit/thalamus-harness.jsonc`, where `<config home>` is
`$XDG_CONFIG_HOME`, or `~/.config` when that is unset. No override selects a different
settings file. Changes take effect on module restart. A missing file or `{}` uses
all defaults; with a format-2 deployment the module does not create a missing settings
file. Omitted sections and fields take their defaults independently. A setting that this
version doesn't know is left out alone, and health names it. A known setting with a wrong
value and an explicit `null` are refused. See the
[settings schema](../crates/thalamus-harness-module/settings/thalamus-harness.schema.json)
for the full shape.

When the daemon offers its config gate, the module declares this file and its schema
to the daemon and runs on the settings the daemon delivers, never on the file directly.
On a computer without an approval stamp the daemon delivers the file as it is. On a
stamped computer a changed file applies only after it is approved on the approving
device; until then the last approved settings stay in force. A stamped computer that has
no approved settings for the module yet starts on the defaults in the table below,
ignoring the file, and health reports `Degraded` with a `NoApprovedConfig` reason until
settings are approved.

| Setting | Meaning | Default |
|---|---|---|
| `carry_containment` | Keep eligible held hosts across a module restart. | `true` |
| `payer.declare` | Session declarations, from `antigravity`, `claude_code`, `opencode`, `pi`, without repeats. | `["antigravity", "claude_code", "opencode", "pi"]` |
| `opencode2.enabled`, `pi.enabled`, `claude_code.enabled`, `antigravity.enabled` | Allow the module to run the host when it is installed. | `true` |
| `opencode2.fork_tools`, `pi.fork_tools`, `claude_code.fork_tools`, `antigravity.fork_tools` | Expose the host's fork tools. | `true` |
| `opencode2.worker_server` | Place eligible new worker sessions on a separate OpenCode 2 server. | `false` |
| `opencode2.drain_max_minutes`, `pi.drain_max_minutes` | Minutes to drain a host before replacing it (integer from 0 through 60). | `10` |
| `pi.sessions_max` | Maximum number of on-demand Pi processes (positive integer). Listed heads do not count. At the limit the supervisor parks the longest-idle eligible process, or refuses the new start as retryable when none can be parked. | `6` |
| `pi.idle_stop_minutes` | Idle minutes before parking and stopping an on-demand Pi (positive integer). An active run, held message or reservation prevents idling out. The next send starts Pi on the same journal. | `2` |
| `opencode2.enabled_providers` | Providers to offer in OpenCode's own config; distinct names matching `^[a-z0-9][a-z0-9-]*$`. | Absent |
| `opencode2.env`, `pi.env` | Additional launch variables; keys match `^[A-Z][A-Z0-9_]*$` and values are strings. | `{}` |

A restart first waits for Claude Code and Antigravity, which end with the module. The module
declares `accepting-drain/v1`, so the daemon announces the restart with `accepting: true` and goes
on serving the module for as long as the daemon's setting allows. From then on a chat of these two
programs starts no further model step: the gateway holds its next request. The module sends
`module.drain_ready` once every one of their turns has come that far, or is over. No reply is then
paid for twice, and no tool result is lost: the next instance repeats the held request, as it
repeats any step that a restart cut. A turn that waits for an account, a limit or a person isn't
waited for. Nine seconds before the notice's deadline the module stops waiting for replies and
hands the running tool calls back, as in a daemon shutdown. "Restart now" does the same within the
second notice, the one without `accepting`. OpenCode 2 and Pi go on working all the time. While it
waits, the module tells a daemon with `drain-waiting/v1` what for (`module.drain_waiting`): one row
for each turn, with `chat` or `worker`, `answer` or `tool`, and since when.

Set `carry_containment` together with the daemon's setting for the module in
`subc.jsonc`: both must allow carrying the hosts. Never put it in the deployment file,
which refuses it. Before every stop the daemon sends a drain notice naming its reason.
With carrying enabled, a `restart` keeps the held hosts only if it passes the restart
safety check: the instance the daemon starts next must be able to adopt every held host
(see [placing a build](deploy-and-rollback.md#32-when-22-answers-restart)). A restart
that passes leaves the OpenCode 2 servers, the hosted Pi heads and their sessions' runs
as they are: the module neither seals those runs nor stops those hosts. Only Claude
Code's active runs end `interrupted`/`runner_shutdown`, and each `claude` is stopped. A
restart that fails the check, every other reason, an unknown one, and a control
connection that closes with no notice seal every active run as cut and then stop every
host. The module gives this stop at most 20 seconds from the end of the control
connection; on daemon shutdown the daemon may signal a child sooner (29 seconds from
the start of the drain). The module declares `drain-daemon-shutdown/v2` and v1. On a
`daemon_shutdown` notice it refuses new plan tool calls as not run and gives running
calls a bounded chance to finish. On any drain notice, a call that still waits for its
provider, and so was never sent, ends at once as not run. With `accepting: true`, provider routes stay open for
up to 20 seconds. A call whose provider declares `call.yield/v1` can be handed back:
the module gives such calls their full hand-back window, then
answers any remaining keyed calls with `outcome_unknown`. It waits up to 2 seconds
for hosts to journal those answers and sends `module.drain_ready` on the daemon
control channel (channel 0) at least 6 seconds before the notice expires when the
notice allows it. A v1 notice has only the ordinary drain window; the module tries
to finish or hand back calls within that window and sends no `module.drain_ready`.
A hand-back is the call's interim result; its real result arrives through the provider's
late-results feed. A cut run can resume when the host recorded its tool results in its own history.
An `outcome_unknown` result in the host's journal also lets the cut run resume; a
dispatched call with no journaled result keeps the run `interrupted`. After sealing
the runs, the hosted Pi heads and the shared OpenCode 2 servers are asked to stop at
the same time, so one that does not answer cannot
use up another's opportunity to stop. The deadline a drain notice names is for the
daemon's wait, not the module's stop. A changed setting comes as a `restart`, too. At the
next start, a carried host that is now disabled is stopped through its holder and takes no
new sends, and its runs end as cut. Each of the two OpenCode 2 servers ends only the runs of
its own sessions.
A change to a carried host's loaded plugin or loader folder replaces it at once.
Changed launch settings generally drain and replace it; a sign-in-only OpenCode 2
update can apply in place after a trial launch, as described in the [placement
guide](deploy-and-rollback.md#22-the-live-hosts-compatibility).

`payer.declare` selects which hosts' sessions the module declares in the
[payer store](data-model.md#6-the-payer-store). The billing feed still spells Claude
Code `claude-code`.
A declared session makes Astrocyte hold each of its calls for up to ten minutes, waiting
for its payer row. Whether a host produces those rows depends on its billing setup:
Claude Code's gateway writes them itself, while OpenCode 2 and Pi need auth plugins that
send `billing` reports. Rows that do arrive from an undeclared host are still written. A
host added to the list has its live sessions declared at the next start, before their
next request. This setting does not change billing roots or how long the payer store
keeps its records.

If `opencode2.enabled_providers` is set, OpenCode gets exactly that list in that order,
including an empty list. Otherwise the module uses the providers named by
`opencode2.hosts.logins`, deduplicated in first-seen order. With neither a list nor any
login, OpenCode gets no provider override. An explicitly listed provider without a
matching login stays in the list and is reported as a warning.

Without an `opencode2` section in the deployment file, the module looks for OpenCode for each
server it starts, and runs it with four sign-in plugins that CortexKit brings. It takes the
person's own first: `opencode` or `opencode2` in the folders of `PATH`, then in those that
OpenCode's installers use, then in those of the [person's terminal](#programs-that-only-the-persons-terminal-finds). An entry that is a script or a launcher is followed to its program
and never run. OpenCode 2.3.2 and every later one runs, whatever its main version. One this build wasn't checked with is
labelled `not_verified_yet`. A version that can't run doesn't end the search. With none of
the person's that can run, the module takes the one that `ck harness install opencode`
installed.

##### The version list and its age

Which versions are tested, which ones are broken and where an install comes from is in a
signed list that the module fetches about once an hour. It ends 30 days after it was signed
(`valid_until`). A list that was never accepted here has to be current. The last accepted one
stays in force after its end:

- What it says of versions (`label`) and which program starts goes on following it, however
  old it is. A version that was found to be broken stays refused.
- An install, and the first set-up of a person's own OpenCode or Pi, can use it for 90 days
  more. Each file is named with its SHA-256, so only an older version can come, never a wrong
  file. After that they are refused with `list_expired`, because an old list doesn't know
  which version was found to be harmful since.

Before an install uses a list that ran out, the module asks for a newer one.

##### Updates of CortexKit's own copies

After each check of the list, and one program at a time, the module installs a newer default
version of each program that runs from a copy of CortexKit's own. Another set of sign-in
plugins counts as another version of OpenCode. It asks nobody: the person agreed to the
program when they installed it. A person's own copy, a program that isn't installed or was
removed, and one that `config.json` names are left alone, and so is everything while the list
has run out.

- `harness.status` shows a running update like an install (`installing`). An install or a
  removal that a person asks for goes first: one of the same program joins the update, any
  other one ends it, and the next check begins it again.
- The new version counts from the next start of a process, as after an install by hand. A
  running OpenCode server is replaced only at a moment when no turn runs on it. Nothing is
  held back or cut off for the update, unlike after an install by hand, which replaces the
  server after `opencode2.drain_max_minutes` at the latest. Until then `harness.status` has
  `waits_for_idle: true`.
- An update that fails leaves the old copy in use. It is logged once per cause, shown neither
  by `harness.status` nor by health, and tried again after pauses that double from about an
  hour to a day. A version that doesn't start on this computer is tried again only once the
  list changes.

##### Programs that only the person's terminal finds

Version managers such as nvm and fnm, and npm with a prefix of its own, put programs into
folders that only the `PATH` of a terminal has, and a background service doesn't get that
`PATH`. When one of the four harnesses isn't found, the module asks the person's shell for
it: `$SHELL`, else zsh, else bash, started as a login shell and interactive, because their
files differ, and ended after 3 seconds. It gets the usual names of the environment, none of
the module's own. The folders are kept in `login-path.json` and searched last, so an answer
changes nothing that is found without it. The module asks once per start, and again, at
most every five minutes, when somebody reads `harness.status` while a harness is missing or
calls `harness.install` for a Pi that isn't found or can't be used.

On Windows a new terminal gets its `PATH` from the registry, while a service keeps the one it
started with. So there no shell is asked: at the same moments the module reads `Path` from
`HKLM\SYSTEM\CurrentControlSet\Control\Session Manager\Environment` and
`HKCU\Environment`. The folder that fnm makes for a single PowerShell window is in neither.

##### A person's own OpenCode

A person's own OpenCode is found and reported (`not_installed` with `source: "person"`), but
nothing is started or downloaded until somebody needs it: a send or an import in it, or
`harness.install`. The module then downloads the sign-in plugins that its signed version
list names, without a question, and copies the program to `hosts/opencode/` in its data
folder. The servers run that copy, with private folders for their home, settings, data and
cache, so nothing of the person's is read or written. Its models are in the served list from
then on, also after a restart. A first chat waits up to a minute for the plugins. If they
can't be downloaded, it is refused as `transient`, and the download is tried again.
`harness.remove` deletes the plugins and the copy and ends the need; the person's own
program stays.

The providers are Claude, ChatGPT and Google, and every API-key provider that the installed
claustrum-auth names for OpenCode 2 in its `dist/providers.json`, whichever sign-ins the
vault holds. For a claustrum-auth older than 0.7.0, which has no such file, the module has a
list of its own. A list in the settings replaces this one as a whole.

OpenCode's own provider, `opencode`, is never declared in the served list, also when a list
in the settings names it: without a key, its free models answer only requests with OpenCode's
built-in tools, which the module removes. The free models of `opencode-go` go out with that
plan's key and are declared.

A newer installed version, also one that changes only the sign-in plugins, replaces a
running server once its turns are over; the running one keeps its files until then. So does
a person's own program whose file, size or time has changed. While that file is missing or
doesn't start, as in the middle of an update, the last copy is used for up to five minutes. A
removal is refused as `busy` while a turn, a waiting message, a side question, an import or
a read uses OpenCode. Otherwise it stops both servers first. The chats stay: until OpenCode
is installed again, sends and reads that need it are refused with `harness_not_installed`.

`opencode2.worker_server` defaults to `false`. While it is enabled, a first send with a
non-head scope stamp can start a new session on the workers server. Explicit
`harness.host_start` operations still use the heads server. Existing sessions keep
their recorded server even if the setting is turned off. See the [rollback
floor](deploy-and-rollback.md#5-roll-back).

User `env` maps cannot set variables that select executable code, that the launcher
sets or clears, that look like credentials, or that name vault connections or
enrollment files. Values cannot contain a NUL character or `{env:` or `{file:`
expansion tokens.

#### Deployment file

The module reads `config.json` in its data folder, or the file named by
`THALAMUS_HARNESS_CONFIG`. The deployment writes this file; it is not a user settings
layer. No harness needs a section: each runs the program found on this computer then, and
the file itself may be missing. The format-2 file has only these keys:

| Key | Meaning |
|---|---|
| `format` | Must be `2`. |
| `opencode2.executable` | The OpenCode 2 executable. Required in the `opencode2` section. |
| `opencode2.plugin` | Optional Thalamus plugin folder. The module uses its bundled plugin if this key is omitted. If the named folder does not exist, the module uses the bundled plugin and names the missing folder in health. |
| `opencode2.loader` | Loader folder for the carried OpenCode 2 server. |
| `opencode2.providers` | Deployment-written object passed to OpenCode's provider settings as-is (for example, `provider` or `model` for a test rig). `enabled_providers` is refused here; it belongs in the user file. |
| `opencode2.hosts.plugins` | Further plugins loaded before the Thalamus plugin, such as auth plugins. |
| `opencode2.hosts.logins` | Unattended logins run before a fresh server first starts. |
| `opencode2.hosts.cache_policy` | Cache policy providers for the server. |
| `opencode2.hosts.env` | Variables supplied by the deployment, such as auth plugin state folders. |
| `model_facts.enabled` | Off by default, but always on for an OpenCode without an `opencode2` section. When `true`, use [catalog model facts](model-facts.md) for OpenCode 2 servers and hosted Pi processes. `opencode2.hosts.env.OPENCODE_MODELS_PATH` becomes the base file for rendering OpenCode's list. The [catalog's trust state](model-facts.md#trust) is checked with the switch off too. |
| `personal_chats.enabled` | Off by default. When `true`, open a separate runner for chats in a person's own OpenCode 2 or Pi. Changing this setting requires a module restart. This setting does not install an extension or launch the person's app. |
| `closed_history` | Old deployment files may still contain this section. The module ignores it. |
| `pi.plugins` | Ordered list of absolute sign-in package folders for hosted heads and on-demand Pi. An empty list loads none; an omitted list uses the legacy Anthropic fallback (§3.2). |
| `pi.hosted_heads.loader`, `pi.hosted_heads.node`, `pi.hosted_heads.pi` | The loader folder, Node binary's folder, and Pi entry point (executable on Unix, npm `cli.js` on Windows) for hosted heads (§3.2). |
| `pi.hosted_heads.cache_policy`, `pi.hosted_heads.env` | Cache policy providers and deployment variables for hosted heads. |
| `claude_code.executable`, `claude_code.version` | The Claude Code executable and version. Required in the `claude_code` section, which is optional. |
| `claude_code.plugin` | Optional absolute path to the Claude Code plugin folder containing `hooks/hooks.json`. The module uses its bundled plugin if this key is omitted. If the named folder does not exist, the module uses the bundled plugin and names the missing folder in health. |
| `antigravity.executable`, `antigravity.version`, `antigravity.enabled` | The Antigravity executable and version, required in the `antigravity` section, which is optional. `enabled` is off by default here: a section without `"enabled": true` keeps Antigravity off, also when a copy is on this computer. |

The module always declares `scope-personal/v1` (it understands the daemon's personal scope
stamp) and `peer-confined/v1` (the daemon can supply a direct caller's confinement as `yes`,
`no` or `unknown`). These declarations do not tell whether personal chats are enabled. A
route stamped by the daemon with the JSON boolean `personal: true` cannot access a managed
chat. The first request on it is refused with `personal_chats_off` if the setting is off, or
`personal_store_unavailable` if the personal store cannot open. Other routes still use the
managed store unless they are an app connection. A request body cannot change which
store its route uses.

An unscoped management route with harness `opencode2` or `pi` and session
`own-app-…` belongs to the app. It cannot call managed operations. The bind must
say `confined: "no"` before the app can attach; a missing fact is not permission.
The daemon must advertise `scope-personal/v1`. The installer can call
`personal.ensure_profile` from a separate unscoped direct management route.

| App operation | Effect |
|---|---|
| `personal.attach` | Validate the app's own store and return its profile ID and guidance skip marks. |
| `personal.open` | Admit the chat, resolve its project when available, and return frozen guidance and any installed providers that did not answer. Reopening on the same connection reuses the result. |
| `personal.closed` | Close the window's claim on the chat without ending it for another window or interrupting work in progress. |
| `personal.changed` | Record an undo, or delete the chat's personal rows and saved view. |

On a separate unscoped management route, only Magic Context can call
`personal.chat_list` to list one OpenCode 2 or Pi chat before its app opens it in
CortexKit. The list starts part numbering above `tag_floor`; the first app request
uses the same index and numbers. With `parts_from`, earlier messages name their
entry and message ID without listing parts. Pi messages also name their kind.
Read the sealed file with `harness_move.list_page`. Passing the same source version,
floor, and starting message returns `unchanged`; a fresh list replaces the old one.
A failed read at the same floor keeps the old list. Changing the floor retires
the old list when the index is reset, even if making the new list fails.
The app's store is only read, and a chat can be listed without belonging to a project.
A missing chat or a chat the app reported as deleted cannot be listed. Listing is
not opening: the 30-day check for missing opened chats does not count listed-only chats.
When the app opens a fork of a listed chat, the fork starts above the origin's
floor unless the fork already has its own floor.

Magic Context can call `personal.chat_list_drop` with up to 1,000 listed session IDs
to discard their files and indexes. Unknown sessions count as dropped; a session
already opened in its app is kept and reported as `already_open`.

The module registers and ends personal scopes on its control connection. It syncs the
open set on reconnect and ends unused scopes after 30 minutes. The app still owns
its model requests; the personal exchange path is not yet served.

Only `reserved:magic-context` can call the background work operations, on an
unscoped management route. They use the sign-in of the person's own open OpenCode
or Pi, not a managed chat's account. The module advertises them at startup and
refuses them with `personal_chats_off` if personal chats are switched off.

| Background operation | Effect |
|---|---|
| `personal.task_model` | Ask Routing which model to use for a personal chat. The app supplies its current inventory, with opaque sign-in IDs in place of credential names. Only a summary may use the chat's own model. `none` says in a `message` why there is no model. Tasks that need tools are refused. |
| `personal.task_run` | Queue a text-only question. The same task ID and content return the existing state rather than asking a model again. One question at a time can be pending in a conversation. |
| `personal.task_result` | Read the state and answer of a task, optionally waiting up to 25 seconds for it to change. |
| `personal.task_end` | Stop the conversation in the app and remove its results. An unknown conversation is already ended. |

Each question names a chat. A chat's open window takes precedence over other
windows of its profile; a closed chat can still use an attached window of that
profile. If the app disconnects after taking a question, the module can recover
the answer from that same process without re-sending the question. The module
keeps results for at most a day and never stores the question text. Erasing a chat
stops its pending work, discards the answer text, and reports `chat_deleted`.

Unknown deployment keys are refused. The OpenCode 2 server runs with a private home,
configuration and temporary folder, with project configuration and external skills
switched off and every built-in tool removed.

On upgrade from a legacy combined file, let the module convert it on first start
before creating a user settings file. The module saves the original as
`config.json.pre-settings` in its data folder. To roll back to a build that reads
the legacy format, stop the module and restore that backup over the deployment file
before swapping the binary. The user settings file can stay.

#### Host variables and vault relay

OpenCode 2 and Pi combine their deployment and user `env` maps at launch. When both
maps name a variable, the deployment value wins and the ignored user entry is
reported as a warning. The launcher removes `CLAUSTRUM_SUBC_CONNECTION`,
`OPENCODE_ANTHROPIC_AUTH_CLAUSTRUM_CONNECTION_FILE` and
`OPENCODE_ANTHROPIC_AUTH_CLAUSTRUM_ENROLLMENT_FILE` from the combined variables,
regardless of their source.

In its manifest the module declares to the vault that it reads the logins of model
providers, company gateways and the key of the encrypted chat files (the categories
`llm-provider`, `llm-gateway` and `llm-runner`). The vault takes that from a module that the
daemon marks as CortexKit's own, so removing a row on the Permissions page doesn't cut it off.

The module starts the vault relay without a configuration switch. The relay gives hosted
auth plugins access to their accounts through the module's vault grant, without giving a
plugin a direct vault connection.
If the relay cannot open, hosts still start without relay access to the vault. Health
reports the outage while the module retries opening it with a growing delay. Once the
relay opens, future launches get it. Hosts already running without it are left running
and need another launch for vault access. There is no direct-connection fallback.
A socket's path can hold about 100 characters. If the data folder's path is longer, the
socket lies in a private folder with a short path instead ([data folder](#22-data-folder)).
If that isn't possible either, health says that the folder's path is too long.

#### Proxy

For each kind of connection the proxy is the one from `HTTPS_PROXY` or `HTTP_PROXY`, then the one
from `ALL_PROXY`, then the one from macOS's or Windows's network settings (`cortexkit-tls`).
Upper case comes before lower case. `NO_PROXY`, loopback, link-local and private addresses and
`.local` names go direct, and so do the exceptions in the computer's settings for a proxy from
there. HTTP, HTTPS and SOCKS5 proxies work, with a name and password from a variable. A script (PAC,
automatic detection) isn't run, and NTLM isn't supported. A proxy that fails or whose address
can't be used is never gone around.

- **The module's own connections** (the gateways of Claude Code and Antigravity, the version list,
  downloads) look it up for each new connection. The computer's settings are read again when the
  last reading is older than 30 seconds. Neither program is told of the proxy.
- **OpenCode 2 and Pi** get it as variables when they are started: `HTTPS_PROXY`, `HTTP_PROXY` and
  `NO_PROXY`, each in upper case only. Without a proxy nothing is added or removed. What the host's
  own `env` maps say about a proxy counts first.
  - The address has a scheme, `socks5` for SOCKS, and an encoded name and password. One that can't
    be used becomes `http://unusable-proxy-setting.invalid:80`, which leads nowhere.
  - `NO_PROXY` is the variable's value plus `localhost`, `127.0.0.1` and `::1`, plus the hosts in the
    host's provider settings (`baseURL`, `models.json`) that the module itself would reach
    directly.
  - OpenCode 2 can't use SOCKS. One from the computer's settings isn't handed to it, so it connects
    directly; one from a variable is, and its chats fail.
- **A changed proxy replaces OpenCode 2's servers and each Pi**, also one that was kept across a
  module restart. The module compares what a host was started with to what a start now would give
  it, at most every 15 seconds. A difference counts once it has been the same for 60 seconds, and
  ends if the old settings come back before the replacement.
  - The host is replaced at a moment when no turn runs on it. Until then no message waits for
    that.
  - Once a run ends without a connection (`proxy_*`, `tls_*`, a `provider.transport` without a
    status, a Pi message that begins with `Connection error.`), the host is drained as for an
    update, with `drain_max_minutes`. This drain goes on even if the old settings come back.
  - The log names the host once for each difference, not the proxy.
- **Nothing shows a proxy's name and password.** They stand in the host's environment alone, never
  in a log line, an error, health, the launch digest or a holder's record. To notice a change after
  a module restart, the module keeps a salted digest of the variables in the Credential Vault, in
  the host's `relay.<host id>` value. A host that an older version started has none and counts as
  unchanged until its next start.

Run errors: [`proxy_unreachable`, `proxy_refused` and `proxy_wants_sign_in`](harness-llm-runner.md#a-connection-that-ends-at-a-certificate-or-a-proxy).

### 2.2 Data folder

The store's folder, which the daemon's storage descriptor names; by default
`<data home>/cortexkit/thalamus-harness/`, where `<data home>` is `$XDG_DATA_HOME`, or
`~/.local/share` when that is unset:

| Path | What it holds |
|---|---|
| `store.db` | The store, at the path the daemon's descriptor names. |
| `personal/logs/` | Written by the plugins in a person's own apps, one file each (`opencode2.log`, `pi.log`): when and why CortexKit didn't take part in something. The app itself goes on without CortexKit and mostly shows nothing. No chat text; at most 256 KB each, and one older file. |
| `personal/personal.db` | The separate personal-chat store. Created only when `personal_chats.enabled` is `true`. It is not in the backup catalogue and the restore commands do not install it. |
| `store.high-water`, `removals/` | Restore detection and the removals journal; see [data model](data-model.md). |
| `closed-history/` | The encrypted old messages of chats that changed their harness, copied after `store.db` into every backup, all but its `leases/`, which belong to this computer. `restore` and `restore-install --from-backup` place it together with the store. If `restore.json` names the entry but the folder is missing, `restore` warns on stderr and leaves the local `closed-history/` alone. A backup of an older version doesn't have it: the store is placed alone, and a chat whose sealed part is missing refuses those messages with `sealed_part_unreadable`. The key is in the vault and comes back with the vault's own backup. |
| `closed-history-arriving/` | The sealed parts of chats that are moving here from another computer, in a folder for each move, until `agent_data.activate` puts them into `closed-history/`. A move that ends or is refused deletes its folder, and a start deletes the ones that no move owns. No backup holds it. |
| `engram-catalog.json` | What Engram backs up: `store.db`, `payer/payer.db`, `removals/` and `closed-history/`. |
| `harness-sign-ins.json` | For `ck doctor`: whether the vault holds a login that Claude Code, Antigravity or OpenCode would run on; see [data model](data-model.md#7-which-programs-the-sign-ins-need). |
| `harness-updates.json` | Which versions of CortexKit's own copies came by themselves, and which update failed and when; see [updates](#updates-of-cortexkits-own-copies). |
| `login-path.json` | The folders of the `PATH` that the person has in their terminal; see [programs that only the terminal finds](#programs-that-only-the-persons-terminal-finds). |
| `hosts/opencode/` | `own.json` says whether a person's own OpenCode is needed, and which program was copied. `own-<version>-<digest>/` is that copy. |
| `harnesses/` | The programs that `harness.install` installed, and in `opencode-sign-ins/` the sign-in plugins for a person's own OpenCode. |
| `provider-auth/` | Owner-only state of the sign-in plugins of an OpenCode or a Pi without a section in the deployment file. |
| `config.json` | Deployment state (optional); user settings live outside the data folder. |
| `host-supervisor/` | This build's pinned executable, on platforms that need one. |
| `logs/` | The module's log files. |
| `opencode2-server/`, `opencode2-worker-server/`, `hosts/` | Private state for the heads and optional workers servers, and their process records, which name their holders as owners. |
| `holders/` | Owner-only, one set per held host (`<host id>` is `opencode2` for the heads server, `opencode2-workers` for the workers server, and `pi-<name>` for a hosted Pi head): `<host id>.json`, the holder record (identities of the holder, the host and the keeper that launches and reaps the host; the holder's control endpoint; the generation it was last attached at; and how the host ended); `<host id>.stop-report`, the host's direct children before each signal of a stop; `<host id>.holder.log` and `<host id>.host.log` (the OpenCode 2 server's output, with launch secrets masked, up to 1 MiB of output plus a truncation marker per launch). The logs rotate to `.prev` on launch; if rotation fails, the launch can append instead. Control secrets live only in Claustrum as `holder.<host id>`, not in this folder. For each OpenCode 2 server, `<host id>.ending` records the ended holder's identity and the reason its runs end with. It is written before replacing that holder's record and removed once its runs have ended; it has no `.json` ending, so no reader takes it for a holder record. It lives outside the store and changes nothing in it. |
| `opencode-sessions/roots.json` | The sessions Astrocyte reads for billing, including the copied-history sequence cutoff for a received OpenCode 2 session. |
| `vault-relay/` | On Unix, the owner-only directory for `relay.sock`; Windows uses a named pipe instead. When this path is too long for a socket, the socket lies in `ck-relay-<digest of the data folder's path>/` in `$XDG_RUNTIME_DIR`, else in the user's temporary folder, else in `/tmp`; that folder is owner-only and goes when the module stops. The relay issues per-launch tokens. Claustrum keeps a held host's token hash and plugin allowlist so the host can keep using the relay after a module restart. |
| `claude-code/roots.json` | Claude Code billing roots, including the runner's `owner_session` name from the build that sends request-id step keys; see [Claude Code notes](harness-llm-runner.md#claude-code-notes). |
| `payer/payer.db`, `payer/store.high-water` | The payer store Astrocyte reads who paid for each request from, and its restore detection; see [data model](data-model.md#6-the-payer-store). |
| `moved-views/` | First views placed by `install-moved-view`. |
| `moved-rows/` | Owner-only. Moved sessions' rows files placed by `install-moved-rows`, as `<session id>.jsonl` while they wait, renamed `<session id>.jsonl.taken` once taken in. |
| `imports/` | The list and mapped history for each imported chat. They are deleted with the chat, which can then be imported again. `imports/staging/` holds copies and metadata while an install is in progress or awaiting a retry. |
| `hosted-heads/<name>.json` | One owner-only record per listed Pi head. |
| `pi-heads/<name>/agent/` | A listed head's Pi agent folder. Pi's stdout is read as RPC, and its stderr goes to `pi-heads/<name>/pi.stderr` instead of the holder's `.host.log`. |
| `launch-files.json` | The checksums of the program and plugin files that hosts are launched from, with each file's size and times. A start reads only the files that changed. Safe to delete; the next start then reads them all. |
| `pi-temp/` | The temp folder of every hosted Pi. Pi keeps its compiled plugins there, so that only the first start of a new plugin version compiles them. Safe to delete; files older than 90 days are removed at the module's start. |
| `pi-sessions-agent/` | Shared agent folder prepared on demand for Pi processes started by a send, separate from listed heads' agent folders. |
| `pi-sessions/<key>/session.jsonl` | Journal for an on-demand Pi session. Pi writes it for a new session; for an imported chat Thalamus first places an unchanged copy of the source journal here. Its first line gets another `cwd` when the chat's first start names another folder. The holder uses the same path after a park or idle stop. |
| `pi/roots.json` | Billing folder declarations for send-started sessions, never listed heads. A declaration gets its native session id at attach and includes the byte cutoff for a received journal. |
| `hosted-heads-processes/` | Process records of running hosted heads. |
| `hosts/pi/` | The person's own Pi as CortexKit runs it ([§3.5](#35-a-persons-own-pi)): `set-up.json`, a folder `own-<version>-<digest>` per copy and `sign-ins-<revision>-<digest>` per set of sign-in plugins. Absent until something needs Pi. |
| `host-plugins/` | The bundled plugin trees the module writes out at startup. |
| `pi-extension-<commit>/` | An optional Pi extension override, named by the first nine hex digits of the build's commit. |

#### Saved tool outputs

The whole text of a tool result that was cut lies beside the module's own folder, in
`<data home>/cortexkit/tool-outputs/thalamus-harness/<session folder>/<file>`. Both names are
digests: the folder's of the harness and session that the call's tool route carries, the
file's of the call's key. The same call again replaces its own file. Folders are 0700 and
files 0600; on Windows only the person's account can open them.

A file isn't encrypted because the tool that reads it can't decrypt it. It is not part
of sealed history. The backup catalog doesn't name it, and no
move carries it. The module removes a file after seven days, and the oldest ones earlier when
its folder is over 200,000,000 bytes. It looks at its start and after each file it writes. A
session's folder goes when the session's rows are erased. If that fails, the module logs a
warning, and the files go by their age.

After an `agent-data/v1` move, a received OpenCode 2 session's item in the shared
store's `sessions` array has the optional `imported_through_seq`: the largest native
message sequence copied into the destination store. Astrocyte counts only assistant
rows with a greater sequence. Received Pi and Claude Code sessions instead carry the
new optional `imported_through_bytes` on their folder entries. It is the non-negative
byte length of the journal installed at the move's cut (after adjusting the Pi header
for the receiving folder). Astrocyte skips any line whose starting byte offset is
smaller than this value. Later turns are billable as usual. Ordinary sessions omit
the cutoff; an exact return that reuses the local history keeps the existing cutoff,
if any. Before replacing a closed Pi or Claude Code journal on a return, Thalamus
publishes the new byte cutoff in the existing entry, then replaces the file.
Astrocyte re-reads an entry's cutoff when it finds that a listed journal's file
identity changed, so it never reads the longer journal with the old cutoff.
The published cutoff never decreases for that journal.
If the replacement fails, Thalamus logs the failure and leaves the larger cutoff
in place; it is safe against the old, shorter journal. For an OpenCode 2 return
that rebuilds the native history, Thalamus verifies that Astrocyte has read past
the old copy unless the daemon catalog confirms that Astrocyte is not installed.
Thalamus still publishes the new sequence cutoff before replacing the rows. The
same entry stays published until the returned session is admitted again. All
three roots documents remain version 1.

Deployment across the vault-only secret boundary is terminal: stop and replace every
holder before placing the build. The module waits for Claustrum before preflight (after
3 s, runner requests are refused `transient` until it answers) and
removes legacy secret files at startup. A rollback to a file-reading build must also
be terminal; older builds cannot recover secrets from the vault.
The daemon's module entry must enable `registration_channel` so its vault consumer
can attest the module's own claim.

## 3. Pi heads

### 3.1 Identity and attach

The module hosts Pi heads only if `pi.enabled` is `true` in user settings. It registers
the Pi host and serves the holder-facing Pi attach endpoint. It launches listed heads and
starts new sessions from `session.send` with the Pi that `pi.hosted_heads` in the
deployment file names (§3.2), or without a `pi` section with the person's own (§3.5). With
a `pi` section that has no `hosted_heads`, a fresh send refuses with `transient` and
`detail.host_error: "pi_sessions_not_configured"`. Session references use runner
`thalamus-harness` and harness `pi`, and every route a Pi head's session opens
attests `thalamus-harness`.

Every head attaches to the module through the holder process that runs Pi; there is no
discovery file or direct attach listener. A Pi without a connection to its holder stays
unattached. Pi 1.6.0 and every later one attaches, whatever its main version; tested are 1.6.0, 1.6.1, 1.7.0, 1.8.0,
1.9.0, 1.9.1, 1.10.0, 1.11.0 and 1.12.0. The extension and the module refuse any other version
alike.
Pi's compaction and cache warming must be switched off in every admitted version.

A Pi tool call the module keys is keyed `<Pi session id>/<assistant entry id>/<call id>`,
by the module and the extension alike. A call a session moved in from another runner
held keeps that runner's key and is served with `call_carrier` naming it (§3.3).

### 3.2 Hosted heads

Pi heads run headless under the module. A head is listed with
`ck-thalamus-harness pi-head add --data <module data folder> --name <head> --session-file <file>`.
When hosted heads are enabled and installed, the module runs listed heads and keeps
them running.

`pi-head add` checks that the session file is a Pi session file whose header names a
working directory, and that the head's agent folder `pi-heads/<name>/agent/` exists, with
a `settings.json` that turns Pi's compaction and cache warming off
(`"compaction": {"enabled": false}`, `"cacheWarming": "off"`) and an `auth.json` that
holds anthropic-auth's `anthropic` vault placeholder and no credentials. Antigravity
can write `"google": {"type": "api_key", "key": "antigravity-vault-custody"}`.
Claustrum Auth can write `{"type": "api_key", "key": "cortexkit-claustrum-auth-v1-<provider>"}`
in a supported Pi provider's slot. Only those exact non-secret placeholders are also
allowed, including when a later on-demand launch reuses the shared agent folder. `pi-head add` refuses,
naming the file and setting, when any of that fails, and also refuses a name already
listed or a session file another head runs. A name is up to 40 lowercase letters, digits, `-` and
`_`, starting with a letter or digit. The command works whether the module runs or
not; the hosted-head supervisor reads the list every two seconds, starts added heads
and stops removed ones through their holders. Pi's polite phase closes stdin and allows up to
5 seconds for Pi to exit. Only if Pi still runs does its keeper send SIGTERM to Pi's
own process, wait 500 ms, send SIGKILL and reap it.

When a listed head's chat is released, by `session.release` or by its retention policy, the
module stops its Pi and leaves it stopped. The session file and the listing stay. The head
starts again when the chat's owner adopts the chat again; see
[retention](harness-llm-runner.md#retention). `hosted-heads/.released.json` names such
heads for `pi-head list`, which reads no store.

The shared OpenCode 2 server's holder instead sends SIGTERM to the server's verified
process and allows up to 5 seconds for its cleanup. The wait ends as soon as the holder
learns that the server exited. If it still runs at the deadline, its keeper sends
SIGTERM again, waits 500 ms, sends SIGKILL and reaps it. Neither stop signals a process
group. The keeper reports a normal exit before its later reap; a clean stop notice
does not wait out the keeper's 500 ms ladder on the already-ended process.

These polite phases are distinct from waiting for the holder's notice: the module
allows 8.5 seconds for the server's notice (5 seconds polite phase, 500 ms forced
ladder, 2 seconds reap margin and 1 second for the holder's exit), followed by a
separate wait of up to 8.5 seconds for the holder, keeper and server to be proven gone.
That second wait returns immediately when they are already gone. Pi's notice and
absence wait shares a 20-second bound. All of these observation waits, sealing the
runs and the final routing drain remain inside the module's single 20-second stop
budget described above; none extends it. Requested stops log the time to the host's
exit notice, not the later keeper reap or holder exit. A normal requested exit is
informational; a signal exit or an unexpected exit is a warning.

For each listed head, the module runs

```
<pi> --mode rpc --session <session file> --no-extensions -e <extension>/index.ts -e <sign-in package> ...
```

The module uses `<data>/pi-extension-<commit>` if it contains both `index.ts` and
`catalog.ts`. Otherwise it uses its bundled extension, including on builds without a
commit. It logs an incomplete placed folder by name. When `pi.hosted_heads.loader`
is set, Pi loads that folder instead of the extension directly. The loader switches
to the extension the module selects at the start of a run, so a new extension version
doesn't replace the Pi process. Pi runs in
the working directory the session file's header records, under a holder: the
module's own image in its holder mode, which keeps Pi's stdin and stdout, records Pi
and its keeper in `holders/pi-<name>.json` (with the SHA-256 of Pi's launch token, never
the token) and writes Pi's process record. A module start that finds a head's holder
running adopts it and starts no second Pi; one whose holder doesn't answer leaves the
head Unknown, named on health and asked again. Listed heads and on-demand sessions
load `pi.plugins` in order after
Thalamus's extension. The launch's vault relay gives each recognized sign-in package
access to its provider's accounts. Hosted Pi gets the model facts path when enabled. The paths,
order and package contents are part of the launch identity. A configured list, even
an empty one, does not consult the user's Pi settings.

If `pi.plugins` is missing, Thalamus logs the fallback once and loads only the single entry ending in
`@cortexkit/pi-anthropic-auth` in the `packages` of the person's
`~/.pi/agent/settings.json`, read again at every start; none, or more than one, starts
no Pi. The environment is built from nothing: `PATH` (the configured Node folder,
then `/usr/bin:/bin`), `HOME` (the module process's own), `PI_CODING_AGENT_DIR` (the head's
agent folder), `PI_ANTHROPIC_AUTH_FILE` (`~/.pi/agent/anthropic-auth.json`),
`THALAMUS_HEAD_LAUNCH` (Pi's launch token) and the joined variables from
`pi.hosted_heads.env` and `pi.env`. The holder adds `THALAMUS_MANAGED_HEAD` (the head's
name), `THALAMUS_HOLDER_ENDPOINT` (its plugin listener, `http://127.0.0.1:<port>`, the
same for Pi's whole life) and `THALAMUS_HOLDER_TOKEN_FD`, the number of an inherited
descriptor holding the listener's bearer token. The extension reads the token once at
load, closes the descriptor and removes the variable, so no process Pi starts can read
it, and sends every request to the module through that listener with the token as its
bearer. The holder checks the token and passes each request to the attached module
instance; with none attached it answers `503 recovering`.

#### New models

Hosted Pis ask `https://pi.dev/api/models/providers/<provider>` for their model lists, so that
a model released after the installed Pi is offered without a restart and without a newer Pi.
Pi asks for each provider it has a login for; the vault's placeholders count as logins. It
keeps the answers in `models-store.json` in its agent folder. All on-demand Pis share one such
folder, and each listed head has its own.

- A running Pi looks after its sign-in packages have registered their providers, and then
  every 30 minutes. Pi itself sends a request for a provider at most every four hours. It does
  not limit OpenRouter's list, so the extension asks for that one only after each four hours
  of a Pi's life. When Pi offers other models after a look, the extension tells the module, and
  the module reads the list again.
- When no listed head runs, the module starts a Pi only to read its list. That Pi looks for
  at most ten seconds first. The module starts it again every four hours, and once when an
  on-demand Pi has learned a model that the module doesn't list. It also starts one as soon as
  the vault gives Pi's sign-in packages another login or takes one back, so that the models of
  a new API key are offered within a few seconds. A read that fails keeps the list that was
  published.

`PI_OFFLINE`, set to anything in `pi.env` or `pi.hosted_heads.env`, turns all of these requests
off. Pi then offers the models it was built with and the ones in its `models-store.json`.
Without a network the lists stay as they are, and the extension says so in the log once until
a look succeeds again.

A listed head whose Pi exits is started again after one second, doubling with each start
that fails or exits within a minute, to at most a minute, and only once the old holder,
keeper and Pi are proven gone. If a listed head this module instance launched hasn't
attached within 30 s, the module stops it through its holder and starts it again. An
on-demand Pi has 60 s from launch to attach and report its installed tools; on timeout
the module stops it and refuses the send. An attach of a held Pi the module hasn't adopted
yet is answered `503 recovering`. On a definitive refusal, the module requests a stop
only for the matching on-demand launch and only if it can still verify its holder. For
a listed head, the extension asks Pi to shut down instead. The extension retries a request
on the holder's link after a refused connection, timeout or `5xx` response, until five minutes
after its first failure. When the module refuses the extension's open outright, or the open is
still unanswered when those five minutes pass, the extension asks Pi to shut down, and
the head is started again as after any exit. It does the same when the open's reply
doesn't say `run_control: "rpc"`, which means the module drives Pi's turns over its RPC
pipe; a module that doesn't would expect the extension to do that itself. Pi's output is read
while it runs, and an extension question is answered as cancelled, since no person is
there to answer it: by the module, or by the holder while no module is attached. Pi is the
only writer of its session file. Hosted heads run on Unix and Windows.

Example deployment `config.json` for installed Pi heads:

```json
{
  "format": 2,
  "pi": {
    "plugins": [
      "/opt/openai-auth-npm-1.28.2/node_modules/@cortexkit/pi-openai-auth",
      "/opt/anthropic-auth-npm-2.24.1/node_modules/@cortexkit/pi-anthropic-auth",
      "/opt/antigravity-auth-npm-3.2.14/node_modules/@cortexkit/pi-antigravity-auth"
    ],
    "hosted_heads": {
      "pi": "/opt/pi/node_modules/.bin/pi",
      "node": "/opt/node/bin"
    }
  }
}
```

On Windows, `pi` names the installed npm package's `dist\bundle\cli.js`, and `node`
names the folder containing `node.exe` (Node 22.19 or newer for Pi 1.12.0). The keeper
runs the JavaScript entry directly with `node.exe`; `.cmd` and `.bat` shims are refused
at configuration validation. For example:

```json
{
  "format": 2,
  "pi": {
    "hosted_heads": {
      "pi": "C:\\Tools\\Pi\\node_modules\\@earendil-works\\pi-coding-agent\\dist\\bundle\\cli.js",
      "node": "C:\\Program Files\\nodejs"
    }
  }
}
```

Additional variables go in `thalamus-harness.jsonc`, for example:

```json
{
  "pi": { "env": { "TZ": "UTC" } }
}
```

Pi is enabled by default. Deployment paths `pi`, `node` and `loader` within
`hosted_heads` must be absolute. Neither variable map can set `PATH`, `HOME`,
`PI_CODING_AGENT_DIR`, `PI_ANTHROPIC_AUTH_FILE` or any `THALAMUS_*` name; those
belong to the launcher. On Windows `USERPROFILE`, `SystemRoot`, `TEMP` and `TMP`
also belong to the launcher, and these names are matched case-insensitively.

### 3.3 Moving sessions in from another runner

`ck-thalamus-harness move-sessions --from <store> --to <store> --runner-from <module>
--session <id>...` copies the named sessions, which the runner `<module>` hosted, from
that runner's store into this module's store. `--harness` names their harness (`pi`
unless named); `--dry-run` checks whether the target can accept the selected sessions
without copying them. Validation during an actual copy can still refuse a move. Both
modules must be stopped. The source is only read; nothing is moved out of it.

A session's reference names the runner hosting it, so each session gets a new
reference here. Every row the session has is copied under the new reference, in one
write transaction on the target. Of the stored JSON, only the members holding the
session's own reference are rewritten: the session record's `launch.session_ref` and
each published session event's `session_ref` (with the event's digest and key, which
are made from it). Call keys, send ids, delivery ids and every other value are copied
exactly. An owner the old runner recorded for itself becomes `thalamus-harness`; any
other owner stays. Ordinals and part numbers are copied as they are, and the counters
the copied rows hold are counted in the target's restore check.

The session record also records the last entry the old runner held, as
`imported_calls: [{"carrier": "<module>", "through": {"mid", "ordinal", "written_at"}}]`.
A call in an entry up to that one keeps the key the old runner gave it and is served
with `call_carrier: "<module>"` on every surface that carries a `call_key`; a call in a
later entry has this module's key and no carrier.

The command refuses, writing nothing, when the target already holds a moved session,
when a session has a tool call still `dispatched` or `held` or a handed-back call whose
notice is still owed, when a session's lifetime ended, or when a table holding rows for
a session is one it doesn't know how to move. It prints a JSON report: per session its
old and new reference, the boundary entry and the rows copied from each table.

### 3.4 Deleting dead history lines offline

`ck-thalamus-harness reclaim-lines --data <module data folder> [--dry-run]` deletes the
dead history lines ([data model](data-model.md#history-lines)) of every live session in
`<module data folder>/store.db`, with the same deletes the running module makes, and
then gives the freed space back to the file system with `VACUUM` and checks the file
with `PRAGMA integrity_check`. For each live session it also forgets, once, the numbers
the message index kept for messages the session's history no longer holds. It prints,
per session, the dead lines, the rows deleted and the numbers forgotten, then the time
of the deletes, how many writes they made and the longest one, the time of `VACUUM` and
of the check, the check's answer and the file's size before and after. The longest write
is how long the running module would hold its store's writer for one such delete. Lines
of expired or retired sessions are left to retention.

Nothing else should have the store open while the command runs. A reader that keeps it
open (a backup in progress, say) stops the write-ahead log from being folded back: the
log grows while the rows are deleted, and the command then prints `checkpoint: not
finished`. The store is compacted and correct in that case, and its file shrinks at a
later checkpoint, which the running module makes.

`--dry-run` opens the store read-only, prints the same counts and writes nothing (SQLite
may leave an empty `store.db-wal` and a `store.db-shm` beside a store that had none, as
for any reader). Run it on a copy first.

The module must be stopped. A run without `--dry-run` opens the store the way the module
does, which applies this build's migrations to it, so run the build you are about to
start. The command refuses:

| Refusal | When |
|---|---|
| `unknown argument: <arg>` | An argument other than `--data <folder>` and `--dry-run`, or one given twice. Arguments are read whole before anything is opened. |
| `--data <module data folder> is required` | No `--data`. |
| `module_running: ...` | A running module holds the store's writer lease. Nothing is written. |
| `not_enough_space: ...` | The store's folder hasn't room for one more copy of `store.db` and its `-wal`, which `VACUUM` needs; the message names the bytes needed and available. Checked before the deletes, when nothing is written yet, and again before `VACUUM`. `VACUUM` also writes a temporary copy in the system's temporary folder. |
| `... belongs to <module>` | The store records another module as its owner. |
| `integrity_check failed: ...` | The check answered anything but `ok`; the exit code is 1. |

Exit codes: 0 done, 1 refused or failed after the arguments were read, 2 bad arguments.
See [deploy and roll back](deploy-and-rollback.md#6-reclaim-dead-history-lines) for
running it on the live store.

### 3.5 A person's own Pi

Without a `pi` section in the deployment file, Pi runs from the copy a person installed.
The module looks for `pi` (`pi.cmd` and `pi.exe` on Windows) in the folders of `PATH`, then
in `~/.local/bin`, `~/.pi/agent/bin`, `~/.bun/bin`, `/opt/homebrew/bin`, `/usr/local/bin`,
`/home/linuxbrew/.linuxbrew/bin`, `~/.npm-global/bin`, on Windows `%APPDATA%\npm`, Volta's folder for Pi's package, and last
in those of the [person's terminal](#programs-that-only-the-persons-terminal-finds). It never
runs the file it finds, but
the npm package `@earendil-works/pi-coding-agent` behind it: an npm link or `.cmd`, or the
release that Pi's own installer names in `~/.pi/agent/install/current-version`. The Node is
the one that belongs to that copy, else the one beside it, else the first in the same
folders, and has to satisfy the package's `engines.node`. A copy that can't be used doesn't
end the search. If none can, `harness.status` and the refusals say why the first one found
can't. Pi's finished program from its GitHub releases has no package and can't be used.

A Pi that is only found is copied nowhere, downloads nothing and starts nothing beyond one
`--version`; `harness.status` shows it as `not_installed` with its `source`, `path` and
`version`. It is needed once an import of a Pi chat begins, a Pi chat is stored, a send
names Pi, or `harness.install` is called for `pi`. The module then

- copies the package with the packages it needs to `hosts/pi/own-<version>-<digest>/`, as
  clones where the file system can, without type declarations, source maps, TypeScript
  sources and documents. Pi runs from the copy, so an update of the person's never changes
  files under a running Pi. The digest covers each package's `package.json` and the name,
  size and time of the files of Pi's own program, so files changed by hand elsewhere in a
  package go unnoticed. Node isn't copied;
- downloads the four sign-in plugins that the signed version list names for Pi. It takes
  the first listed set that it can read and whose plugins name that Pi, else the first one
  that asks for no later Pi: nobody has tested it with a newer one, and it is tried. If
  each set asks for a later Pi, Pi isn't started and the refusal says which version it needs;
- asks that Pi once for its models, which the served list then has at every start.

Each new process looks again, so an updated Pi counts from the next one on. A newer set of
plugins never holds up a chat: a start waits for a download only while no set here can be
used. Otherwise it takes the first listed set that is here, else the last one that worked, and
the newer one is downloaded in the background, at most every 15 minutes while that fails. It
serves from the next start on. `harness.status` tells nothing of such a download.
`set-up.json` notes the listed sets that this version of Pi can't load, so that they aren't
downloaded again for it. A running Pi keeps its files until it stops, also across a module restart, and what no Pi
uses is deleted. `harness.remove` deletes all of it, also once the person's own Pi is gone,
so `ck harness remove pi` asks the module even when no Pi is found. It first stops the Pis
that do nothing, an agent's own included, and is refused as `busy` only while a chat works in
one, while Pi is being set up, or when a Pi doesn't end within half a minute. The person's
own Pi stays as it is. Stored chats don't bring it back
after that; new work does.

Its settings, sessions and sign-ins are the module's own ([data folder](#22-data-folder)).
The person's `~/.pi/agent` is neither read nor written, except by an import, which reads the
chat that it copies.

## 4. Management operations

The module declares `events_get` (query), described in
[session events](harness-session-events.md#events_get), and `diagnostics.findings`
(query), described [below](#diagnosticsfindings). It also declares
`agent_streams.restore` (mutate), which `restore-agents` calls. An unscoped operator
can rebuild missing harness data from agent streams. A chat that waits after a restore of
the store ([above](#chats-that-come-back-after-a-restore)) comes back only if the two
questions there are answered so: one in use elsewhere is refused `session_held_elsewhere`
and stays closed. An Antigravity chat counts as missing
when its database is gone, damaged, or holds fewer steps than the backup. It comes back in
the folder it had. A folder that is still there is never written into or deleted: it is
renamed to `<folder>.set-aside-<time>`, and only while no agent runs for the chat
(`agent_stream_chat_runs` otherwise). The answer lists such folders as `set_aside`, also on
a dry run. The module keeps these copies until the chat is deleted. A move that rebuilds an
Antigravity chat marks the copies it sets aside with `-move`. After the rebuilt chat is verified
and activated, at most the newest marked copy stays. Unmarked copies, including those from
earlier versions, are kept until the chat is deleted. Other callers are refused
`caller_forbidden`; a restorer that is not running or cannot complete the request
returns `unavailable`.

For the operator writes below, Thalamus asks Subconscious to confirm the exact
request before doing any work. From a terminal or other plain connection:

| Operation | Confirmation |
|---|---|
| `agent_streams.restore`, `session.retention_apply`, `harness_move.abort`, `harness_move.reset_destination` | Ask: the person must approve the prompt each time. At Locked, the daemon refuses these operations without prompting. |
| `operator.repair_hidden_pi_replies` with `apply: true` | Ask: the person must approve the prompt each time. At Locked, the daemon refuses the apply without prompting. The check does not ask. |
| `harness.install`, `harness.remove` | Ask: from a terminal the person must approve the prompt each time, at every level. CortexKit's own desktop and phone apps, which the daemon recognizes, may confirm it themselves. At Locked, the daemon refuses these operations from a terminal without prompting. |
| `harness_move.translate`, `scenario.copy` | Routine: the daemon can approve without a prompt at Open. At Balanced and Locked, the person must approve the prompt. |

`harness.status`, `harness.install`, `harness.remove` and `agent_streams.choose_folder` answer any program of the person on a
management route without a scope. An app may name itself in its route's identity (`harness` and
`session`). A route with a scope is a chat's, and is refused `caller_forbidden`, like another
module's route.

`harness.status`, `harness.install` and `agent_streams.choose_folder` also answer a paired phone that proved, on its
connection, that it runs the released app. Subconscious stamps who opened a route and that
proof (`peer-build/v1`), so nothing a phone sends counts for it. The person confirms an
install on the phone, as the computer's safety level says: with a tap, or with "Verify it's
you". `harness.remove` stays with the computer.

The app on a paired computer may ask `harness.status` and nothing else here, so that it can show
which agent programs the other computer has. Every other paired device or app gets
`caller_forbidden`.

For a paired phone or computer, `path` and `reason` in a program's row have `~` instead of the
home folder, because its name is that of the person's account on this computer.

A row of these three operations has `switched_off: true` while the user settings switch that
harness off, and lacks the member otherwise. `state` still says what is on the computer, and
an install still installs. The
[samples](../crates/thalamus-harness-module/test-vectors/thalamus-harness-switched-off-v1/)
hold such rows.

`harness.install` has two refusals about the version list whose messages are written for the
person:

| Code | When |
|---|---|
| `list_expired` | The last list ran out more than 90 days ago, or the only one offered has run out, and no newer one could be fetched. The message names the day. |
| `clock_wrong` | The list was signed more than a day after the time of this computer's clock. The message names the day that the clock shows. |

A row of `harness.status` has these members about versions besides `version` and `label`:

| Member | Meaning |
|---|---|
| `update_available` | Whether an install would bring something newer. Never for Pi, which CortexKit doesn't install. |
| `newer_version` | The version that the list advises, when it is newer than `version`; for a person's own Pi, too. When `update_available` is `true` without it, only OpenCode's sign-in plugins are newer. |
| `waits_for_idle` | `true` when `version` came by itself and the running OpenCode still uses the one before it. |

A `failed` row has the `reason_code` `took_too_long` for a program that was started and didn't
answer in time. A program that was just downloaded gets two minutes for its first start, and
20 seconds later on.

`agent_streams.choose_folder` (mutate) takes `{"session_ref":"…","folder":"/absolute/path"}`
and answers `{"result":{"state":"restoring"}}`. It makes that chat due at once and needs no
confirmation. The folder must exist and be usable; the module stores its canonical path. For a
chat of a project, the folder must be approved and bound to that project on this computer.
`folder_missing` also covers a folder that doesn't meet those conditions; `not_waiting` means
the chat is no longer waiting for a folder. [Wire examples](../crates/thalamus-harness-module/test-vectors/thalamus-choose-folder-v1/README.md).

At most one question for each operation, and four in all, wait for the person at a time. A
further request is refused `busy`, and its message says which question to answer first. Its
`detail.reason` is `already_asking` when the same operation waits for its answer, and
`too_many_questions` when others take every place.

A row of `harness.status`, which `harness.install` and `harness.remove` answer too, has the
members that the [samples](../crates/thalamus-harness-module/test-vectors/thalamus-harness-install-v1.6/)
show. On a `failed` row, `reason_code` is the cause for an app's own text: `download_failed`,
`checksum_mismatch`, `disk_full`, `doesnt_start`, `took_too_long`, `unsafe_path` or
`internal`. `reason` is
for logs then, and no contract. A `failed` row of Pi **without `reason_code`** means that the
person's own Pi can't be used, or was changed while it was copied. Nothing was downloaded
that doesn't start, and there `reason` is the sentence to show. Beside `download_failed`,
`connection` says why no connection came to stand, when it was the server's certificate
(`tls_untrusted`, `tls_expired`, `tls_wrong_host`) or the computer's proxy
(`proxy_unreachable`, `proxy_refused`, `proxy_wants_sign_in`), in the words of a run's
`provider_code`. An app that doesn't know a cause or a word treats it like a missing one.

A decline (`operator_declined`) or an unavailable prompt (`operator_presence_unavailable`)
leaves the operation undone. The person has 290 seconds. When the question was shown and
nobody answered it by then, the refusal is `operator_presence_unavailable` with
`detail.reason` `not_answered_in_time`. Where required, confirmation applies to one request,
including previews; an approval does not carry over to a subsequent write. The session-bound
module routes for `harness_move.freeze`, `harness_move.translate`, `harness_move.list_page`
and `harness_move.abort` keep their existing admission and do not ask for confirmation.

### `diagnostics.findings`

A flow asks this query every few minutes and wakes its owner when something is wrong. It
follows the fleet's `diagnostics-findings-v1` contract; the
[samples](../crates/thalamus-harness-module/test-vectors/thalamus-diagnostics-findings-v1/)
hold its requests and replies.

Request: `{"method":"diagnostics.findings","params":{"window_ms":21600000}}`. `window_ms`
may be omitted or null (six hours) and must be from 1 to 604,800,000. A value out of range
and an unknown parameter are refused `invalid_request`.

The caller needs a route from a reserved module whose stamp says `owner_authorized: true`.
It is either a flow's (a `flow_id`, with or without an agent, whichever module owns the
scope) or an agent's own (a head scope of prefrontal with an `agent_id` and no `run_id`).
Workers, runs, and routes without a stamp are refused `caller_forbidden`.

| `check` | `key` | Reported while | `severity` |
|---|---|---|---|
| `turns_failing` | The chat's session reference | A live agent's chat has had two or more failed turns in a row, and the newest ended within the window. | `error` when this module refused the newest turn's model step before it was sent (`compaction_unavailable`, `catalog_withdrawn`), otherwise `warn` |
| `health_degraded` | `health_degraded` | `health.check` answers `degraded`. The window doesn't apply. | `warn` |

A failed turn is a run that ended in the state `error`. A `completed` run clears the row.
Every other ending neither counts nor clears, and neither does an error that says the
person's account or money ran out: `provider_code` `account_limit_exhausted`,
`billing_exhausted`, `insufficient_quota` or `spend_limit_reached`, `routing_code`
`spend_limit_reached`, `provider_detail_code` `usage_limit_reached`, or any `limit_window`.
Chats of workers, chats without an agent, forks, and chats that ended or were erased are
not reported.

For `turns_failing`, `count` is the number of failed turns in the row, and `samples` holds
the newest five, newest first, as `{run_id, ended_at_ms, provider_code, cause}`. A code that
is missing or doesn't have the shape of a code (1 to 64 letters, digits, `_`, `-`, `.` or
`:`) is null. No message or error text is served. For `health_degraded`, the one sample is
`{detail}`: the health report's reason, cut to 400 characters.

Findings come in this order: errors, `health_degraded`, then warnings, each with the most
failed turns first. Whole findings are kept in that order while the response body stays
below 64 KiB, and the rest are left out without a mark.

The store keeps each chat's row in memory beside the `sessions_refusing_steps` tally
([Health](#5-health)),
advances it in the write that ends a run, and reads it back when it opens, so a question
reads no runs. While the module has no runner, because its start was refused or its store
didn't open, only `health_degraded` is answered; if health names nothing wrong, the query
is refused `unavailable`.

### Importing a chat

Thalamus can copy a person's OpenCode or Pi chat into a hosted session without
changing the source. It reads OpenCode's `opencode/opencode.db` under `$XDG_DATA_HOME`
(default `~/.local/share`) or Pi's `sessions/` under `$PI_CODING_AGENT_DIR`
(default `~/.pi/agent`). The caller names the chat by harness and native session id,
not by file path. Import supports main chats written by stable OpenCode releases from 2.4.x through 2.7.x,
and version 3 Pi journals with entry types known to Pi 1.12.0 (unchanged from 1.8.0
through 1.11.0).

OpenCode 2.6 and later can store attachment bytes outside a chat, even in a chat started on
an older release. Thalamus cannot copy those attachments. Listing checks the first
message in OpenCode's attachment index for each chat. Preparation and direct install
check every message in the selected chat. A `media:` attachment reference stops the
import with `unsupported`, detail code `opencode_media_blob` and the message ID in
`entry`. No destination chat is installed.

Import also supports main chats with a stable OpenCode `1.x` writer version. OpenCode 2
converts them into its own tables when it opens the store for the first time, and a chat that
hasn't changed since is read from those. Any other is read from OpenCode 1's tables, and
preparation [converts the chosen chat](#chats-of-opencode-1). Listing marks these chats
`supported: true` based on the writer version, without checking transcript shapes.
OpenCode 2 builds before 2.1.0 stored some members under other names (`recent` on a
compaction, `state` on text and reasoning parts, `providerState` on tool parts).
OpenCode reads them in today's form without rewriting its store, and an import
copies them in that form. `writer_version` reports the original writer, not the
converter. Older history in the hosted session follows Magic Context's import
view; OpenCode's legacy built-in-tool notice is retained in storage but does not
apply to the hosted model request.

| Operation | Who can call it | What it does |
|---|---|---|
| `import.list_sources` | Magic Context or the operator | Lists `opencode2` or `pi` chats, newest first, with their import eligibility and installed status. OpenCode eligibility is provisional until preparation or direct install checks the selected chat. A chat that OpenCode 1 has the newest state of is [listed from its tables](#chats-of-opencode-1); if OpenCode 2 has an older state of it, its row has `"read_from": "opencode1"`. An `after` cursor continues the listing; `limit` is 1–500 (default 200). For Pi, `source.skipped` counts regular `.jsonl` files without a readable session header and id. Files with other extensions, directories and symlinks do not increment it. |
| `import.prepare` | prefrontal | Reads and checks one chat exactly as install does and seals the result in private staging, without writing the destination. Call it with `request_key`, `import_id`, `source` and `tag_floor` before creating anything for the import. It returns `prepared.prepare_id` (`prep_` and 64 lowercase hex digits) and `prepared.expires_at_ms` (UTC epoch milliseconds, one hour after the snapshot was sealed). It refuses as install does (`unsupported` with the same detail, `not_found`, `already_installed`); those refusals are kept as the reply to that key. A second preparation of a source whose earlier one is still unused and unexpired, or any concurrent work on that source, is refused `busy`. A chat of OpenCode 1 can answer `state: "running"` first, see [below](#chats-of-opencode-1). |
| `import.discard` | prefrontal | Releases an unused preparation by `prepare_id`, or by the `request_key` of its prepare request, which also stops a conversion that still runs. Exactly one of the two is given. It returns `discarded: true` for an unused, expired, already discarded or unknown id, and `discarded: false` once an install has taken the preparation, which it never undoes. |
| `import.install` | prefrontal | Copies one chat into Thalamus. A first import preserves OpenCode's session, message and part ids or Pi's journal bytes. It returns the new route and session reference, a list id with the list's byte count and SHA-256, and the highest number assigned to a history part. Numbering starts just above `tag_floor`; `tag_highest` is `null` if nothing was numbered. With `prepare_id` it publishes that preparation's sealed snapshot and never reads the source again; `import_id`, `source` and `tag_floor` must equal the prepare request's (`prepare_mismatch` otherwise), an expired, discarded or unknown id is refused `prepare_gone`. A retry with the same `request_key` replays its stored reply first. Another key naming an id that an install already took gets `busy` while that install is unfinished, `already_installed` once it has installed the chat, and `prepare_gone` after it was refused for good. Without `prepare_id`, a Pi install reads the source itself; `null` is invalid. An OpenCode 2 install needs `prepare_id`: without it the install is refused `invalid_params` with field `prepare_id`, and nothing is written. The one exception is a retry, with the same `request_key`, of an OpenCode 2 install that an earlier build sealed without a preparation; it finishes that install. A claim of that kind that was never sealed is removed before the refusal, so the chat can be prepared. |
| `harness_move.list_page` | Magic Context | On the management surface, reads the installed chat's list by `list_id`, byte `offset` and `limit`. The list gives each mapped message's id, ordinal and numbered part positions. Magic Context checks the assembled bytes against the byte count and SHA-256 from install. This does not require a bound session and does not serve harness-switch lists on the management surface. |
| `import.install_view` | prefrontal | Saves the view that Magic Context prepared for the installed chat, with or without a cut. `tag_checkpoint` must match `tag_highest`, or `tag_floor` if no parts were numbered. |

An installed chat stays staged and makes no model requests. After the view is saved,
prefrontal calls `harness.host_start` with the head's plan and then `session.adopt`.
Host start refuses to proceed before a view is saved and applies it before history is
numbered. The chat starts in the project folder that the scope of this first start names, also
when it was imported from another folder (one that has been renamed or moved since, or a
subfolder or git worktree of the project); a folder that isn't on this computer is refused
`invalid_params` with problem `workdir_missing`. After a lost install or install-view reply,
retry the same request with the same `request_key`; do not
reuse the key for a different request.

A deleted import no longer appears as `installed` in `import.list_sources`. Importing the
same source again copies the original history under a fresh `session_id_new` and
`session_ref_new`; `native_session` still names the source. OpenCode keeps the original
message and part IDs, and Pi changes only the journal header's session ID. While the old
copy is being removed (including OpenCode rows that still own the message IDs), both
`import.prepare` and `import.install` return `busy` without recording that answer against
the key. The new reference has its own backup, so an outstanding discard of the old
backup does not block the import. A preparation from before the deletion cannot be
installed afterward (`prepare_gone`); prepare again with fresh keys.

If the chat was installed but never started, prefrontal can call `session.release` on
its head route without `expect`. It returns `released` (or `absent` if it is already
gone); a cleanup pass retries removal if the harness copy cannot be erased immediately.

Prefrontal prepares before it creates anything for an import: `import.prepare`, then,
only if that succeeds, the new head and its scope, then `import.install` with the
`prepare_id`, a different `request_key`, and the same `import_id`, `source` and
`tag_floor`. On a timeout, lost reply or `busy`, retry the same operation with the same
key. On `unsupported`, stop before creating anything. After `prepare_gone`, or to retry
explicitly, prepare again with fresh keys for both operations; never fall back to an
install without `prepare_id`. Discard an unused preparation on stop or cancellation.
Once an install has taken a preparation its retries finish the same snapshot, even
after the preparation's expiry, and a replayed install reply is answered before the
expiry is checked. Unused preparations are cleaned up a few minutes after they expire.
A preparation's private copy is removed once its install commits or is refused for
good; a removal that fails is retried by a later cleanup pass. Once an install has taken a
preparation, a sealed copy that fails its checksum check makes each retry answer
`unavailable` without writing anything; this is not recovered automatically.
If an OpenCode install retry finds a destination with the same native id, it
publishes the list only if private destination metadata proves that the sealed
snapshot was imported. Otherwise it returns `unavailable` without changing the
destination or rereading the source. Older snapshots without this proof can still
be installed if the destination does not yet exist.

#### Chats of OpenCode 1

OpenCode 2 converts a store once, when it opens it for the first time, and never looks at
OpenCode 1's tables again. So a person who tried OpenCode 2 and went on in OpenCode 1 has
chats that OpenCode 2 doesn't know, and chats of which it has an older state. Opening OpenCode
2 again doesn't change that. The import goes by each chat, not by the store:

| The chat | Read from | Its row in `import.list_sources` |
|---|---|---|
| In a store that only OpenCode 1 has opened, or never converted | OpenCode 1's tables | As every other |
| Converted, then changed in OpenCode 1 | OpenCode 1's tables | With `"read_from": "opencode1"` |
| Changed in both since | The one with the newer last message, whole. Nothing is mixed. | With `read_from` if that is OpenCode 1's |
| Converted, not changed in OpenCode 1 since | OpenCode 2's tables | As every other |

OpenCode 2 keeps the id and the time of each message that it converts. So OpenCode 1 has a chat
newer if its newest message has no row in OpenCode 2's tables and is newer than all of the
chat's rows there. If neither has a newer message, OpenCode 1's later change of the chat, such
as a new title, decides. A chat that ends with a message that OpenCode 2 leaves out when it
converts, such as the summary of a compaction, looks like one that went on. It converts to the
same again, so nothing is lost. If the person undid the end of a chat in OpenCode 2, that end
doesn't come back, unless the chat changed in OpenCode 1 later. A chat that was
deleted in OpenCode 2 alone is still there in OpenCode 1, and is listed as one that was never
converted.

A chat has the same id in both programs. Once it has been imported from one, it is refused
`already_installed` from the other. If a chat goes on in OpenCode 1 while OpenCode 2's tables
are read for it, the preparation is refused `source_changed`, and the next one reads it from
OpenCode 1.

A chat that is read from OpenCode 1's tables needs a conversion. The person needn't have
OpenCode 2 or open it: `import.prepare` copies the chosen chat
out of the store, in one read transaction and also while OpenCode 1 runs, has the OpenCode 2
that Thalamus runs chats with convert the copy, and seals the result. The person's store is
only read, and the copy is deleted. A chat of 30,000 messages takes about 20 seconds.

- **Running.** The conversion is work of its own, and no call has to stay open for it. The
  first call starts it and answers within a few seconds, either as for every other chat or with
  `{"state": "running", "retry_after_ms": 2000, "progress": {"done": 1200, "total": 30000}}`.
  Repeat the identical request, with the same `request_key`, after `retry_after_ms`, until it
  answers with the finished preparation or a refusal. `progress` counts the messages copied so
  far. It is left out while the numbers aren't known, and stands still while OpenCode converts.
- **One at a time.** Further chats wait in line and answer `running` without `progress`.
- **Stopping.** A conversion that nobody has asked about for two minutes stops, and the next
  identical request starts it anew. `import.discard` with the `request_key` stops it at once
  and answers when nothing is left of it. A cancelled call or a closed route doesn't stop it.
  A stop, restart or crash of Thalamus ends it, and the next start deletes what is left.
- **Refusals.** Each refuses only this chat. None is kept as the reply to the key, so the same
  request can be made again:

  | Code | When |
  |---|---|
  | `conversion_failed` | OpenCode couldn't convert the chat. The module's log has the reason, without the chat's content. |
  | `conversion_timed_out` | The conversion took longer than 15 minutes and was stopped. |
  | `not_enough_space` | The disk has less room than three times the chat's size and 200 MB. `detail` has `needed_bytes` and `available_bytes`. Nothing was written. |
  | `harness_not_installed` | There is no OpenCode 2, also if the person has an OpenCode 1. `harness.install` helps. |

OpenCode 1 before 1.2 kept its chats in JSON files. They aren't listed: a later OpenCode 1
moves them into the database when it starts.

Magic Context's plugin for OpenCode 1 set its marker on one of the person's own messages, and
OpenCode 2 converts such a message into a compaction without the person's words. If the plugin
was an older release, whose summary has no time of completion, OpenCode 2 stores nothing of the
message at all. The import makes it the person's message again, at its place, from OpenCode 1's
tables `message` and `part`, which a converted store still has. This holds for a store that only
OpenCode 1 has opened and for one that OpenCode 2 has converted, and only where the summary
begins with `[Compacted by magic-context`. Text that OpenCode 1 had added to that message stays
out, and so does a message of a part of the chat that the person undid in OpenCode 2. In a
converted store, the count in `import.list_sources` leaves out the messages that OpenCode 2
stored nothing of.

The [OpenCode 1 examples](../crates/thalamus-harness-module/test-vectors/thalamus-import-opencode1-v1/)
show a listing, each answer of a preparation, and the installed chat's list. A
[second set](../crates/thalamus-harness-module/test-vectors/thalamus-import-opencode1-v2/) shows a
chat with such a marked message, a [third](../crates/thalamus-harness-module/test-vectors/thalamus-import-opencode1-v3/)
also one that OpenCode 2 stores nothing of. The [fourth](../crates/thalamus-harness-module/test-vectors/thalamus-import-opencode1-v4/)
is of a store that the person went back to OpenCode 1 with: a chat that was never converted, and
one that went on afterwards. See also the [converted-chat listing and install examples](../crates/thalamus-harness-module/test-vectors/thalamus-import-converted-v3/),
the [v2.3 listing examples](../crates/thalamus-harness-module/test-vectors/thalamus-import-samples-v2.3/)
and [v2.2 recorded install, list and view examples](../crates/thalamus-harness-module/test-vectors/thalamus-import-samples-v2.2/recorded/)
for the approved request and reply shapes, captured from Thalamus's handlers. The
[converted-chat v1 examples](../crates/thalamus-harness-module/test-vectors/thalamus-import-converted-v1/)
are historical: listing no longer performs the old-shape check. The
[v1 examples](../crates/thalamus-harness-module/test-vectors/thalamus-import-samples-v1/)
are historical: their lists predate `parts`, `source_parts` and Pi row metadata.

### Other management operations

`operator.repair_hidden_pi_replies` (mutate) admits only an unscoped, unbound operator on
the module's management surface. Send `{session_ref, ordinals, apply?}`. `ordinals` is
a list of 1–256 distinct positive index ordinals on the current line of an unexpired
Pi chat. `apply` defaults to `false`: the check considers only the named rows for
repair and writes nothing. For example, to check ordinals 2 and 5, run:

```sh
ck-thalamus-harness repair-hidden-pi-replies --connection "$connection_file" --session "$session_ref" --ordinal 2 --ordinal 5
```

If the check reports no blocks, rerun with `--apply` and approve the daemon's prompt.
The command prints the JSON reply (or the refusal) and exits 0 on success, 1 on a
module refusal, or 2 on a usage or transport error.

`result` contains the ordinal lists `eligible`, `repaired`, and `already_hidden`,
`blocked` as `[{ordinal, reason}, …]`, `part_rows_to_remove`, `part_rows_removed`,
`history_before`, `history_after`, and `writer_hold_ms`. A check or no-op reports zero
writer time. A blocked apply returns `repair_blocked` with the report in `detail` and
changes nothing. Rows in the current compaction window, at its cut, or still tracked
by the notice cursor cannot be repaired. The apply rechecks the selection in one
store write under the session lock, verifies the repaired bodies and the window's
served bytes, and does not run SQLite's whole-store `quick_check`. It keeps issued
part numbers reserved and wakes display subscribers under the raised history version.
It neither records a history rewrite nor sends a compaction `TranscriptChanged`.

`session.retention_apply` (mutate), which `retention-apply` calls, admits the same
unscoped operator. Send `{owner, policy, sessions, dry_run?}` with up to 500 session
references. `owner` is a principal object; the CLI's `--owner-module` sends
`{"kind":"reserved","module_id":"<id>"}`. `policy` takes the same object as
`retention_policy` on a send, for example
`{"keep":{"days":7},"archive_after_days":0,"backup":false,"request_dumps":false}`.

The result is `{sessions: [{session_ref, outcome, reason?}, ...]}` in request order.
`outcome` is `applied` or `skipped`. A skipped session has a reason: `not_found`,
`expired`, `owner_mismatch` (the stored principal must match exactly), `head`,
`has_policy`, `released`, or `busy` (a pending or active run). `dry_run: true` reports
what would happen without writing. The operation neither changes last activity nor
deletes a session. For `keep: {days: 7}`, the normal retention sweep uses the session's
last activity plus seven days, so an already idle session past that deadline is due at
the next sweep.

Native copies of finished sessions and their payer rows keep their usual retention
times. They need no acknowledgement or watermark if the daemon's watched catalog
confirms `astrocyte` is not installed. An installed but unresponsive Tracker, a catalog
that can't be read, or installation of the Tracker before cleanup leaves the usual
billing wait in force.

`harness_move.translate` (mutate) admits the same unscoped operator. Once the agent
has run `/ctx-wrapup` (so the compaction provider's summaries reach its newest message)
and prefrontal holds the agent (`runner_head.switch_harness` `prepare`), send
`{session_ref, to, through_mid, model: {provider, model}}`. Use `to: "claude-code"`
for an OpenCode 2 head and `to: "opencode2"` for a Claude Code head. Either head can
also move with `to: "antigravity"` when the Antigravity host runs. Give the same
target model to the controller's switch preparation and host start; for Claude Code
it must be an Anthropic model, and for Antigravity a Google model the host routes. `session_ref` is the source head's hosted reference
and `through_mid` is its newest message at wrap-up. Translation freezes writes to
the source (reads still work) and returns `{session_ref_new, session_id_new, move_list}`.
For `to: "claude-code"` pass `session_name` (prefrontal's prepared `session_id`).
It becomes the destination's route name and is returned unchanged as `session_id_new`.
The reply also has `native_session_id` (the separate Claude Code UUID) and `file`
(the native journal). For `to: "opencode2"` omit `session_name`; OpenCode imports
the history into a new session and its ID becomes `session_id_new`.
For `to: "antigravity"` omit `session_name` too: the module creates a new
Antigravity conversation in a private folder named by its UUID, which becomes
`session_id_new`. It writes the history there as Antigravity's own steps: one step for
each prompt, each model reply with its calls, and each call's result. A call left
without a result gets a result saying it was interrupted. Reasoning isn't carried,
because it isn't Google's signed reasoning. Each step is one destination entry,
numbered from 1 in that order.
In every direction the source session stays frozen. With `dry_run: true`,
`through_mid` is optional and the reply is `{move_list, would_refuse?}`; only the
move-list file is written. A disabled destination still produces a preview and a
`would_refuse` explanation. With OpenCode 2 disabled there is no model catalog, so
the preview omits `context_window` and `output_reserve`. Previews are removed on
module startup and after one day. In either direction the newest message must map to a
standalone assistant answer without tool calls, so the first view can cut immediately
before it without splitting a tool round or changing the answer's part numbers.

The JSON is a complete request for Magic Context's `ck-mc move-in` command,
including the destination's Setup facts
and its `source_runner_entries: true`, `tag_floor`, `messages`, and
`newest: {mid, ordinal, digest}`. The `newest` object gives the last mapped entry's
destination message ID, ordinal, and content digest. The destination `session` in
the list uses the route name. A preview uses the supplied `session_name` for
Claude Code and a fresh preview ID for OpenCode 2; its mapped history matches a
real translation of the same unchanged source.
Each ordered row has `source_entry` (source compaction ordinal or null), `entry`
(destination ordinal or null), and `mid` (destination content id, or the source id
for a row without a destination entry). `source_mid` names the source compaction
entry, including where its id is unchanged. `merged_into` names the carrying
entry's ordinal for a merged source entry; a dropped entry omits it. A runner-only
row is omitted unless it becomes a destination entry of its own. Like a Claude Code
destination-only tool result, that entry has `source_entry: null` and `added: true`,
omits `source_mid`, and belongs to the preceding source entry. The runner refuses
`harness_move_added_entry_without_source` if no source entry precedes it.

On OpenCode 2 tool results become parts of their assistant entry. A source row
containing only results maps to that assistant via `merged_into`; a row that also
contains a person's message maps to the separate OpenCode user entry. Repeated
content ids keep their `.<n>` suffix.

Each moved message keeps the run it belonged to, and `session.read` serves it with the same
`run_id`, so an app still shows the agent's earlier answers. The records of those runs stay
with the source: they are over, and the last message of each is its final one. Where several
source messages became one entry, it has the run of the message it names. An `added` entry has
the run of the entry before it. The moved replies aren't counted in the new session's usage. A
chat that changed harness before the module did this has no runs on its moved messages.

Only prefrontal prepares and commits the switch. Between those two steps, the
operator translates the history, runs Magic Context's `ck-mc move-in` with the exact
returned `move_list` bytes, and places the returned first view. A preview file is for
inspection, not for admitting the destination. Handle the move-in response as follows:

- On `move_incomplete` (`{"code":"move_incomplete","detail":{"rerun":true}}` on
  standard error), run the identical request again, with the same bytes. Try a few
  times, a few seconds apart; the operation finishes on replay. Never abort or change
  the request.
- On a reply with `source_advanced: true`, stop and keep everything held. Do not
  commit or abort; a person must decide what to do next.
- Abort only on any other move-in error. Those errors occur before Magic Context's
  first write and leave both stores as they were.
- After success, an identical request returns the same reply while it is saved.
  Rerunning after a lost reply is safe.

After a successful move-in, place its first view with `ck-thalamus-harness
install-moved-view --data <module data folder> --session <session_id_new> --from
<first-view file>`. Then ask prefrontal to commit. It starts the destination with the
same scoped plan and model, then calls `session.adopt`. The runner checks and applies
the waiting view before the destination's next step. Sends are withheld until the
first view installs; a refused view must be corrected and installed before retrying
the send.

The operator or the reserved `prefrontal` module can call `harness_move.abort`
(mutate) with `{session_ref}` to remove an unconsumed translation and lift the
source freeze. It answers `{aborted: false}` when there was nothing to remove and
`{aborted: true}` when it removed the translation. A successful scoped
`harness.host_start` consumes the import; after that, abort returns
`harness_move_committed` and prefrontal rolls forward by retrying `session.adopt` and
finishing the first-view installation instead. The frozen rollback copy stays until its
owner calls `session.release` on that source. The runner erases the released history
after billing has read it, and removes the move list. The live destination is unaffected.
Host start and adoption refuse `harness_move_plan_mismatch` if the destination plan
names a different model or compaction preset than the move-in request.

If the move was aborted just before prefrontal admitted a fresh destination, call
`harness_move.reset_destination` with `{session_ref, source_ref}` as an unscoped
operator. It requires the unreleased local OpenCode 2 source and the destination's
waiting first view, staged before any send. It refuses a pending or consumed import,
an installed view, or evidence that the destination sent a model request, reported
usage, or stored a model reply. It stops the host, ends open runs as interrupted, and
sets aside the native folder under the module's private `harness-move-reset/` directory.
It removes the destination's runner and compaction state without retiring its ref. The
waiting view is left in `moved-views/`: translate under the same name again, then have
prefrontal start and adopt it. A repeated reset before translating again reports `already reset`.

#### Moves that leave sealed messages behind

Agent Coordination can move a chat between harnesses without copying its closed messages.
They stay in the chat's sealed part, and only the messages after the border move. See §9.29
and §9.31.4 of the `cortexkit-role-llm-runner` contract. A request without `move_id` uses the
older call described above.

The module seals in the background and needs the session-storage key from the vault. If the
key is unavailable, a move can copy the whole chat only if the harness still holds it all.
Below 5 GiB free on the archive disk, sealing in the background pauses and health names the
cause. A move that somebody asked for still seals its own chat, down to 512 MiB free. Below that,
a freeze that needs another sealed page or would fall back to a full copy refuses with
`sealed_history_unavailable`, reason `not_enough_space` and the sizes in `free_bytes` and
`needed_bytes`. Free space and retry.

A chat can go from OpenCode 2 to Claude Code and back, and from either to Antigravity. From
Antigravity it can go to OpenCode 2 or Claude Code, and from Pi to any of the three. Out of
Antigravity and Pi the messages in use travel in the package; the calls described above still
refuse these two as a source. A model's signed reasoning is kept only when Anthropic signed it and
the new session uses the same model. All other reasoning, and every part that a harness has no
place for, stays behind and is named in the list with an empty `to`.

A chat also goes to another module's runner and comes from one, always in a package. For a
chat that comes, the module opens its own route to the other one's `llm-runner/v1` role and
reads the package and its media in pages into a private folder. Every page is checked against
its digest, and the whole against the size and digest in the request, which are also the most
that is ever written. A package file has at most 64 MiB. The folder is deleted when the import
is over, however it ended. While the other module is away, the import is refused
`harness_move_source_unavailable` and can be repeated. No session is locked while it is asked.

Both runners' sealed parts can alternate in one chat. After a time at the other runner this
module begins a part of its own.

A chat of which nothing is closed yet has an empty list of parts. Its package holds every
message, its move list has no `sealed_through`, and the new session starts at number 1 with no
part. It doesn't depend on sealed history before its first move with a part. A chat whose view
already cuts, but so early that no message can stay behind, can't be sealed.

| Call | Route | What it does |
|---|---|---|
| `harness_move.freeze` with `move_id` | source | While messages before the border are still to be sealed it answers `sealing: {done, total}` and holds nothing. The first answer without `sealing` takes the hold. `idle: true` comes with the parts and `fits`. When the last request used the current view and its input token count is known, `size` gives that count even without a destination limit. Without a count or a limit, `fits` is false. If the messages can't be sealed, the answer omits `sealed`. A chat that already depends on its parts is then refused `sealed_history_unavailable`, and stays held until the abort. |
| `harness_move.export` | source | Writes the move's package. For another runner as `reader` it holds the messages after the border and their media. For this module it does so when the chat is on Antigravity or Pi. From OpenCode 2 and Claude Code it is then a header with the parts and no entries, because the import reads the source itself; its `through` is then the border. With an empty list of parts it holds every message for every reader. The header names the session (`source.session`), the highest part number the chat ever gave (`tag_floor`), and the compaction provider with its preset and the view that applies now (`compaction`). |
| `harness_move.package_page`, `harness_move.media_page` | any | Read the package in pages. Only the module that the export named as `reader` and the chat's owner may. |
| `harness_move.import` | destination | Checks the package, opens every part, then stages the destination as `harness_move.translate` does. The messages come from the harness when the chat leaves OpenCode 2 or Claude Code here, and otherwise from the package. A package or photo that isn't as it was exported is refused `harness_move_package_invalid`. `session_name` is required for every harness and is the route's session; the harness's own id for the session is another one. `list` still has the form described above, for the messages after the border. For a package of another runner the route needs the scope of the agent with its folder, because this module has no record of the old session. Without a compaction provider in the package the answer has no `list`, and the new session starts without a first view. |
| `session.install_view` | destination | Installs the first view, version 1, on the staged session, and answers its `{version, checksum}`. `tag_checkpoint` may be left out; otherwise it has to be the highest part number the chat ever gave. The view cuts where the translation did, at the last message, or at the border: then every message that moved is in use. It needs no cut when the chat has no part. The same view gets the same answer again. |
| `harness_move.abort` with `move_id` | both | On the source's route it drops the staged chat, the package and the hold. On the destination's it drops the staged chat only. After the start it is refused `harness_move_started`. |
| `harness_move.release_package` | any | Deletes a package. One that nobody releases is deleted after 24 hours. |
| `sealed_history.leave` | source | Answers `{}` once the destination has started. For a chat that went to another runner, whose start this module doesn't see, the call itself leaves the session. It has to name the move that exported the package. |
| `sealed_history.release_part` | any | Deletes a part and every session whose messages it holds, once the chat has left them all. |

A final answer is kept under its `request_key`, so a repeated call gets it again, also after a
restart of the module. A refusal that can pass isn't kept.

Only these calls take a chat to Pi; `harness_move.translate` refuses it. The import writes
Pi's own session file where an on-demand session of that name keeps it, and
`harness.host_start` opens that file. Other Pi sessions don't take that call, except imported
ones. Each tool result is a message of its own there, and a call without a result stays
without one, because Pi answers it in every request. Reasoning goes along only with
Anthropic's signature and only to a model of Anthropic's. The import is refused
`unavailable` until the module has read Pi's model catalog. An abort first makes sure that no
Pi still runs on the file, and is refused `unavailable` while one might.

The destination's start leaves the source for good. From then on it refuses every operation
as `session_left`, except `session.send_status`, `run.status`, `run.result` and
`role.describe`, and it doesn't expire. `session.release` is refused `sealed_part_in_use`
while the part holds messages of the session. A session that left no message in a part can be
released.

A closed message is served as Model Runner serves its own. `session.read` and raw
`session.history` follow the asked `media` mode for it too, and every member that names a part
of it says `m7#0`: the message's number minus one, then the block's position. That name stays
when the chat changes its runner again. `session.entries` says `0`, the position alone.

A message in use keeps what stood beside it before the move, whatever the new harness's file
says: `written_at` and the other times, its `run`, how and by whom it was sent, its calls with
their keys and times, its notices, `rich_ui` and `reply_method`. Every read answers these alike
on both sides, also after further moves. Members that name a part name the one of the new row,
and one whose part didn't move is absent. Where one message became several rows, each has
its sender and time, only the first has `send_id` and `client_message_id`, and only a run's
last row has `final: true`.

The sealed files have Model Runner's storage format. Its crate `broca-neutral` turns a closed
message into stored rows and back, for this module and for Model Runner alike, so a message
doesn't depend on which of them stored it. This module leaves each result where the harness has
it, and stores no provider signature. `thalamus-harness-archive` adds what that crate doesn't
carry yet: what was cut from a result for the model, and the runner of a call that has no key.

`scenario.copy` (mutate) takes `{session}`, the native id of an idle session on the
shared OpenCode 2 server. It admits the same unscoped operator as
`agent_streams.restore`. It requires OpenCode 2 to be enabled and installed, and
starts the server if necessary. OpenCode's native fork
copies the whole settled history to a fresh session without writing the source;
unfinished rows are not copied. It replies `{session_id, messages}`, counting the
rows actually copied. Before replying, the module durably records the copy and
atomically publishes its billing item with `imported_through_seq`, the copied
session's maximum message sequence. Astrocyte skips those frozen rows but bills
later turns normally. Bring the copy into the runner with `harness.host_start`,
then `session.adopt`; until adoption its billing owner is the operator's module,
and afterwards it is the adopter. The operator must wait until Astrocyte can use
`imported_through_seq` to skip copied rows before using this operation on the live
server. Scenario copies cannot be moved with `move-sessions`, so their billing
boundary cannot be lost during a move.

The `llm-runner/v1` ops are served on session-bound routes beside it (see
[the llm-runner surface](harness-llm-runner.md)), and the `compaction-runner/v1` ops on
the routes a session's compaction provider opens. Any other method is refused as
`invalid_request`.

If an OpenCode 2 server needs to start and machine-wide OpenCode configuration is present,
`session.send` for a new session and `harness.host_start` refuse with `host_unavailable`.
The detail contains `reason: "machine_opencode_config"` and the `path` to the nonempty
system directory or macOS managed preferences file. A send to an existing session is
still recorded. If its run cannot start for this reason, the run error also names the
path. Already-running servers are unaffected.

Before Antigravity starts, the module reads the settings a company can put on the computer
for it: `/etc/antigravity/admin_settings.json` on Linux,
`/Library/Application Support/Antigravity/admin_settings.json` on macOS and
`%ProgramData%\Antigravity\admin_settings.json` on Windows. A proxy, a gateway or a rule
against the plan's tools there comes before everything the module sets, and the chat's
requests would go to the company. The module then refuses with `host_policy_refused` and names
the file. It refuses settings it can't read as well.

## 5. Health

While the process can answer, `health.check` says `Ok` or `Degraded`, and `Failing` only when
its database is damaged. The fixed entries in `metrics.components`, in component order, are `store`,
`lease`, `settings`, `migration`, `preflight`, `restore_retention`, `engram_catalog`,
`scan_cache`, `high_water`, `control`, `daemon_features`, `bus`, `host_readiness`, `bridge_handshake`,
`observation_quality`, `routing_outbox`, `vault_relay`, `held_settings`,
`opencode_billing`, `held_runs`, `refusing_steps`, `opencode_sign_in`, `moved_rows`.
Most report `{ready, reason}`.
The aggregate detail uses a separate priority: a settings error comes first, and
step refusals come last. An unavailable vault relay is reported with
`components.vault_relay.ready: false` but does not by itself degrade health.

An OpenCode 2 server launch blocked by machine-wide configuration makes health
`Degraded`. Its `metrics.host_errors.opencode2` entry names `machine_opencode_config`
and the path; a later successful launch clears that server's error. Thalamus also refuses
to launch if it cannot check the machine-wide configuration locations. Pi and Claude Code
do not use these locations.

If the module has not reached the bus for at least 60 seconds, health is
`Degraded` with reason `bus_unreachable`. The module keeps serving. The first
outage starts when the process does; after the first connection, the bus client
reports when a disconnect starts. Rebuilding the client does not reset the
clock, and a deliberate idle disconnect does not start it. The top-level
`bus_unreachable_age_ms` metric is the outage age in milliseconds, even during
the first 60 seconds. It is `null` while connected or idle without an outage.
Reconnecting clears the age and the bus reason, not any other health reasons.

The module checks the daemon's `HELLO_ACK` declarations, not its version.
Missing `route.open`, `catalog.list`, `catalog.watch`, `claim.mint`, or
`claim.present` degrades health and names the missing operations in
`components.daemon_features`. The module needs them to open routes, find
providers, and authenticate its supervised connections. A resumed control
connection is checked again.

The daemon declares `config.declare`, `config.get`, and `config.applied` together
through the `config.gate` capability, not as individual entries in `subc_ops`.
Without that capability the module reads its settings files directly. In-place
upgrade (`live-upgrade/v1`) is advertised by the module; the daemon issues a resume
token when it supports resuming this connection. Without resumption the process
can still exit and restart normally. `server.describe` is advisory for route
close reasons, and the module handles Goodbye and connection close even without
`route.closed` pushes. Missing optional features are logged once at start and
do not degrade health.

`components.settings` reports `{ready, reason, warnings}`. An invalid user file,
an invalid deployment file or a stopped conversion gives `Degraded`. The reason
names the file, JSON pointer and problem without including a setting's value. The
module completes HELLO, starts no host and refuses runner requests as `transient`
rather than holding them. It reads the settings again when one of the files changes, and
every 30 s, and starts once they are valid. Through the config gate the reason has the
daemon's code and message, and what this module's own check of the user file finds.

`components.preflight` names every other reason why a start can't go on yet: hosts of
another version still running, a store that a newer version wrote or that doesn't open, a
vault that is away or refuses a key, or a file error while the runner opens. The report's
`summary` says it in a sentence for the person, runner requests are refused `transient`
with the same sentence, and the start tries again every 30 s. If SQLite reports damage to the
runner's database, at startup or while serving, the status is `Failing` and the refusal is
`host_unavailable` with `detail.host_error: "store_damaged"`, which nobody
tries again, and the damaged file stays as it is: only a backup can bring the chats back. Non-fatal warnings, such as a provider without a matching login or
an unused user variable, are logged at start and name the affected setting by
pointer (for example, `/pi/env/SHARED_DIR`). Warnings alone do not degrade health.

`sessions_refusing_steps` counts live sessions whose three newest ended runs all
ended because a model step could not be sent, with the same refusal reason. Two
refusals do not count; any other ending clears the streak. The stored encodings counted are
`error` / `step_refused` with `error.reason`, `error` / `compaction_unavailable`,
`error` / `catalog_withdrawn`, and `error` / `host_relaunch_failed` (including Claude Code rejecting the first request's
tool list because it differs from the tools the session is configured to expose).
All but the first use their provider code as the reason. A positive count degrades
health with `N sessions cannot take a model step (reason)`, naming the most common
reason (lexicographically first on a tie). Any other degraded component takes
precedence for the aggregate detail; `components.refusing_steps` retains its `{ready, reason}` even when
another component supplies the aggregate detail. The tally is rebuilt at runner
start and maintained with committed run endings and session retirement; health
reads it from memory. Endings follow commit order while running; restart rebuilds
them by end timestamp, breaking a same-millisecond tie by run creation order.
Entry logs one WARN with the session, host session, harness
and reason; leaving the state logs one INFO. Proven by
`runner::store::refusal_health::tests::three_refused_runs_degrade_health_and_a_completed_run_clears_it`
and `runner::store::refusal_health::tests::refusing_steps_count_survives_restart_without_relogging_entry`.

When the runner is ready, the metrics also report `carry_containment` as a boolean
beside `placement_live_runs`, for example `{"carry_containment":true}`. It is the
module's setting read at start, not a readiness component: `false` is valid and never
degrades health. It does not confirm the daemon's matching setting in `subc.jsonc`
(§2.1).
Proven by `health::tests::carry_containment_true_is_reported_without_degrading_health`
and `health::tests::carry_containment_false_is_reported_without_degrading_health`.

When the runner is ready, the metrics also report `message_numbers_differ`: how many
messages, since the module started, held part numbers in the runner's index that
differ from the ones a read of the session's entries mapped for them. Each such message
is also logged once per module run, as a WARN `message numbers differ` with the
session, the message id and both lowest/highest pairs, and no content. The check
compares numbers within the window; reads before the window use the index's
numbers. A difference never degrades health. Proven by
`health::tests::message_numbers_differ_is_reported_without_degrading_health` and
`runner::compaction::numbers_tests::a_row_that_differs_from_the_mapped_numbers_is_logged_and_counted_once`.

Beside it the metrics report four measures of the background task that indexes older
messages' part numbers and the reads that use its work. These are the numbers a
[compaction provider](harness-llm-runner.md#compaction) uses to name message parts below
the session's current compaction window:

- `numbers_unfillable`: how many sessions the fill found history below the window whose
  part numbers can't be placed. It counts each old message's numbered parts down from
  the session's window, and at the session's first message the count must arrive at
  number 1 (after a move's cut: one above the move's checkpoint). When it doesn't, or
  when one of its old messages is no longer stored by its host as it was taken in (that
  message can't be counted), that history is fixed as a stretch with unknown numbers
  (`runner_number_unknown`), its rows are deleted, and the session is logged once as a
  WARN `numbers_unfillable` with the cause. Reads serve that history without numbers to a
  provider that takes such entries and refuse it to any other.
- `read_refusals`: reads before a window refused without reading the whole transcript:
  `waiting`, how many sessions have a read the store or the host failed waiting to be
  tried again; `refused`, how many reads were refused, by the cause logged; and
  `index_mismatch_sessions`, how many sessions had a read refused because the index and
  the host's history disagree.
- `message_numbers_refilled`: how many times a read found a row that didn't fit its
  message and had the rows from there down filled again.
- `number_fill_page_fallbacks`: how many OpenCode 2 fill reads fell back from a list
  page to reading the still-missing message ids. The host lists every row; the index
  holds only the rows making up the model's transcript. Other rows, including rows
  past the wanted range, are ignored. Pages continue after their last host row in
  sequence order, not lexical id order, with at most 72 rows requested (missing ids
  plus eight). An empty page, more rows than requested, no progress, a refused cursor
  or host error triggers the fallback, as does wanted ids arriving in another order
  than the index records (named in the reason). A last row lacking its continuation
  id is unusable too. Every used body still passes the intake digest check. Each
  fallback logs a DEBUG with the session and reason; the first per session and module
  run also logs a WARN.

None degrades health. Proven by
`health::tests::message_numbers_differ_is_reported_without_degrading_health` and
`runner::compaction::number_fill_tests`.

With hosted Pi configured, `pi_billing_kept_folders` counts finished on-demand session
folders still retained for billing. A folder is removed after the retention delay and,
unless the catalog confirms there is no Tracker, an Astrocyte acknowledgement for its
owner session at or after `done_at_ms`. If a required
finished folder's acknowledgement is overdue, health is Degraded: the reason is
recorded as `metrics.host_errors.pi_billing` and makes
`metrics.components.host_readiness` not ready. `pi_billing_kept_folders` stays a
separate metric and never degrades health by itself.
`released_pi_heads` names each listed head that isn't started because its chat was
released, with the command that unlists it. It never degrades health.
An invalid shared `pi-sessions-agent` folder also degrades health, under that folder's
name, with `pi_sessions_agent_invalid`. The module leaves the invalid folder untouched
and refuses new on-demand launches until the folder is repaired.

When the runner is ready, the metrics also report `hook_times`: for OpenCode 2 and Pi,
how long the plugin's or extension's hook took before each model request, as the hook
itself reported after the request went out. Each host that reported a request since the
module started has an object named after its harness:

```json
{"opencode2": {"requests": 2048, "asked": 180,
  "hook_ms": {"p50": 1, "p95": 70, "p99": 240},
  "asked_hook_ms": {"p50": 66, "p95": 310, "p99": 570},
  "unasked_hook_ms": {"p50": 1, "p95": 2, "p99": 4}}}
```

`requests` is how many of the host's newest requests are counted (at most 2,048) and
`asked` how many of them asked the module what to send. The percentiles are whole
milliseconds by the host process's clock: of all counted requests, of those that asked,
and of those that went out without asking. Both OpenCode 2 and Pi send such requests:
a request that had nothing to ask the module for goes out without asking when the
module's last answer allowed that, and its report afterwards says so. A group with no
request is left out, a host with no report is absent, and a module restart starts the
count again. The values are kept in memory only and never degrade health.
Proven by `health::tests::hook_times_are_reported_per_host_without_degrading_health`
and the tests in `runner::hook_times`.

`opencode_sign_in` degrades when a configured sign-in failed at the shared OpenCode 2
server's last start. Its reason lists every failure, naming the sign-in's optional
`plugin` config field (or `(unspecified)`), provider and method, for example
`auth plugin antigravity-auth failed to sign in (google, antigravity-vault) on the OpenCode 2 server`.
A later start with no failed sign-ins clears the reason. Reading health never starts
a server or signs in. Pi loads its auth plugins in-process and has no separate sign-in
step, so it is not included. Proven by
`opencode2::tests::failed_sign_ins_degrade_health_until_an_all_good_start` and
`vault_relay::real_tests::real_opencode2_a_login_reaches_the_vault_through_the_accessor_plugin`.

When the payer store is open, `payer.steps_without_cache` counts live
`step.finished.v1` hints queued for publication since module start on the harnesses
whose reports it matches (OpenCode 2 and Pi). `no_report_yet` means no billing report
was matched when the hint was built; `report_without_cache` means a report matched but
gave no usable `cache`. These counters do not degrade health. Matching is independent
of `payer.declare`, which controls only session declarations to Astrocyte. A late
report never republishes a hint or changes these counters.

`lease` is brought up to date as each report is built, with no timer: it reads the
store's writer fence, bounded to one second, and reports the lease lost once a newer
writer has stamped a higher epoch. Proven by
`health::tests::health_report_reads_the_writer_fence_without_a_timer`.
