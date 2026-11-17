# Module surface

`ck-thalamus-harness` runs as one daemon module, `thalamus-harness`, which hosts
OpenCode 2 sessions, Pi heads and Claude Code sessions. The subconscious daemon starts
it and appends `--subc <connection-file>`. It is not meant to be run by hand except for
the offline commands below.

Requests reach a module through the daemon as `{"method": "<op>", "params": {...}}`. A
successful reply is `{"result": ...}`; a refusal is an error frame whose body is
`{code, message, detail?}`.

## 1. Command line

| Invocation | Effect |
|---|---|
| `ck-thalamus-harness --subc <connection-file>` | Run as `thalamus-harness`. |
| `ck-thalamus-harness --version`, `-V` | Print `ck-thalamus-harness <version> (commit <sha>)` and exit. A build from a modified tree prints `(dirty)`; one whose commit could not be read prints `(commit unknown)`. |
| `ck-thalamus-harness --migration-chains` | Print every store migration chain this build applies, as `{"<namespace>": <highest version>}`, and exit without opening a store. See [data model](data-model.md). |
| `ck-thalamus-harness --help`, `-h` | Print usage and exit. |
| `ck-thalamus-harness restore-install <restored-db> [--into <dir>]` | Place a store Engram restored over the stopped module's store; see [the module README](../crates/thalamus-harness-module/README.md#operator-placing-a-restored-store). |
| `ck-thalamus-harness session-rows --holder <holder-record> --session <id> [--head]` | Print every row of an OpenCode 2 session on the module's server, read through the server's holder (`<holder-record>` is `holders/opencode2.json` in the module's data folder; the holder's secret beside it proves the command, which may only read), as JSON lines `{"id", "number", "compaction"}`. With `--head`, print one line: the session's model, the facts the runner sends its compaction provider at Setup (context window, output reserve, provider rules) and its newest entry. |
| `ck-thalamus-harness session-rows --harness pi --file <journal> --session <id> [--head]` | Read a Pi session journal, read-only, and print its active branch as JSON lines `{"mid", "entry", "pi"}`. With `--head`, print the newest entry and the branch's latest model with its provider rules; a journal holds no context window. |
| `ck-thalamus-harness session-rows --rows <rows.jsonl> [--head --holder <holder-record> --model <provider>/<id> --directory <folder>]` | Print the same lines as the server source for a moved OpenCode 2 session's rows file (one message per line, oldest first, as the server's API serves them), read as a stream, with no server. With `--head`, print the head line; the file holds no session record, so `--model` and `--directory` name the session's model and folder, and the holder is asked only for that folder's model list. |
| `ck-thalamus-harness install-moved-rows --data <module data folder> --session <id> --from <rows.jsonl>` | Check a moved OpenCode 2 session's rows file (every line one JSON message with an `id`, no id twice, at least one line), read as a stream, and put an owner-only copy in the module's `moved-rows` folder, never replacing one waiting or already taken. Works with the module running or stopped. The first time the module reads the session's new messages from its OpenCode 2 server (when its owner starts the session on the runner, or at a server event before that), it checks the file against the server (its newest page and 32 lines read by id, spread over the file) and takes it in through the ordinary intake, a batch at a time, instead of listing the session from the server; a file the server disagrees with is refused, the session is named on health (`moved_rows`), and the session is not listed instead. |
| `ck-thalamus-harness install-moved-view --data <module data folder> --session <id> --from <file>` | Put the first view of a session moved onto this runner into the module's `moved-views` folder; the runner checks and applies it before the session's next step. |
| `ck-thalamus-harness pi-head add --data <module data folder> --name <head> --session-file <file>` | List a Pi head for the module to run headless (§3). |
| `ck-thalamus-harness pi-head remove --data <module data folder> --name <head>` | Unlist a head; a running module stops it. |
| `ck-thalamus-harness pi-head list --data <module data folder>` | Print each listed head as one JSON line. |
| `ck-thalamus-harness move-sessions --from <store> --to <store> --runner-from <module> --session <id>... [--harness <name>] [--dry-run]` | Copy sessions another runner hosted into this module's store, with both modules stopped (§3.3). |
| `ck-thalamus-harness restore-agents --connection <connection-file> [--session <session-ref>]... [--dry-run]` | Have the running module rebuild streamed agent sessions whose harness data is missing, from their Engram streams (§4). It prints what the module would rebuild before anything runs. |
| `ck-thalamus-harness reclaim-lines --data <module data folder> [--dry-run]` | Delete the dead history lines of every live session in the stopped module's store, then compact the file (§3.4). |

Exactly one command is accepted. The whole argument list is parsed first, so an
unknown argument is refused before the launch nonce, the connection file or the daemon
is touched. Proven by `unknown_flag_is_refused_before_any_io` and
`version_and_migration_chains_are_offline` in `crates/thalamus-harness-module/tests/cli.rs`.

The module has one mode. Which hosts it runs follows its configuration (§2.1): the
OpenCode 2 server with an `opencode2` section, Pi heads with a `pi` section.

## 2. `thalamus-harness`

### 2.1 Configuration

The module reads the file named by `THALAMUS_HARNESS_CONFIG`, or `config.json` in its
data folder. The `opencode2` section configures the OpenCode 2 server and the `pi`
section Pi heads (§3). Without an `opencode2` section, the module hosts no OpenCode 2
sessions and refuses a send naming that harness as `invalid_params {field: "harness"}`.
The `opencode2` section's fields:

| Field | Meaning |
|---|---|
| `executable` | The OpenCode 2 executable. Required. |
| `plugin` | The plugin folder loaded into the server (`opencode2-plugin/thalamus`). Required. |
| `providers` | Provider configuration written into the server's own config. Defaults to `{}`. |
| `hosts.plugins` | Further plugins loaded before the Thalamus plugin, such as auth plugins. |
| `hosts.env` | Variables those plugins read. |
| `hosts.auth` | Entries written to the server's `auth.json` when it does not exist yet. |
| `hosts.logins` | Unattended logins run before a fresh server first starts. |

Any other field in the section is refused by name. The server runs with a private home,
configuration and temporary folder, with project configuration and external skills
switched off and every built-in tool removed.

The top-level `carry_containment` (`true` or `false`, off when missing) mirrors the
operator's `carry_containment` for this module in `subc.jsonc`, and is set together
with it. It is read at start. Before every stop the daemon sends a drain notice naming
its reason. With the setting on, a `restart` leaves the OpenCode 2 server, the hosted Pi
heads and their sessions' runs as they are: the module neither seals those runs nor
stops those hosts. Only Claude Code's active runs end `interrupted`/`runner_shutdown`,
and each `claude` is stopped. Every other reason, an
unknown one, and a control connection that closes with no notice, end every active run
`interrupted`/`runner_shutdown` and then stop every host, within 20 seconds of the end
of the control connection. After sealing the runs, the hosted Pi heads and the shared
OpenCode 2 server are asked to stop at the same time, so one that does not answer cannot
use up the other's opportunity to stop. The deadline a drain notice names is not that limit: it is
how long the daemon waits for the module's routes to go quiet before it ends the
connection.

The `payer` section configures the payer store Astrocyte reads who paid for each model
request from ([data model](data-model.md#6-the-payer-store)). Its one field:

| Field | Meaning |
|---|---|
| `declare` | The hosts whose sessions are declared in the payer store, by the step feed's names: `claude-code`, `opencode`, `pi`. Defaults to `["claude-code"]`. |

A declared session makes Astrocyte hold each of its calls for up to ten minutes, waiting
for its payer row, so a host belongs here only once its requests produce payer rows:
Claude Code's gateway writes them itself, while OpenCode 2 and Pi need auth plugins that
send `billing` reports. Rows that do arrive from an undeclared host are still written. A
host added to the list has its live sessions declared at the next start, before their
next request. Any other field, or a name that isn't one of the three, is refused by name;
the module then serves without payer rows and logs why.

The `agent_streams` section, `{"enabled": true}`, turns on per-agent chat history
streams to Engram's `session-door`: each agent head's harness history is streamed into a
container of its own, so `restore-agents` can rebuild it. It is off when the file or the
section is missing, and any other field is refused by name.

### 2.2 Data folder

The store's folder, which the daemon's storage descriptor names; by default
`<data home>/cortexkit/thalamus-harness/`, where `<data home>` is `$XDG_DATA_HOME`, or
`~/.local/share` when that is unset:

| Path | What it holds |
|---|---|
| `store.db` | The store, at the path the daemon's descriptor names. |
| `store.high-water`, `removals/` | Restore detection and the removals journal; see [data model](data-model.md). |
| `engram-catalog.json` | What Engram backs up. |
| `config.json` | Operator configuration (optional). |
| `host-supervisor/` | This build's pinned executable, on platforms that need one. |
| `logs/` | The module's log files. |
| `opencode2-server/`, `hosts/` | The shared server's private state and its process record, which names the server's holder as its owner. |
| `holders/` | Owner-only, one set per held host (`<host id>` is `opencode2` for the shared server and `pi-<name>` for a hosted Pi head): `<host id>.json`, the holder record (the holder, keeper and host identities, the holder's control endpoint, the generation it was last attached at, and how the host ended); `<host id>.secret`, which a module instance proves itself with; `<host id>.stop-report`, the host's direct children before each signal of a stop; `<host id>.holder.log` and `<host id>.host.log` (the host's output, with its secrets masked, at most 1 MiB per launch), each with `<host id>.holder.log.prev` and `<host id>.host.log.prev`, the previous launch's copy, which each launch replaces. For the shared server only, while an ended server's runs are still to end: `opencode2.ending` (JSON `{"holder", "reason"}`: the ended holder's identity and the reason its runs end with), written before the next server is launched, since that server's holder replaces `opencode2.json`, and removed once those runs have ended; it has no `.json` ending, so no reader takes it for a holder record. It lives outside the store and changes nothing in it, so an older build a store is rolled back to opens that store unchanged. |
| `opencode-sessions/roots.json` | The sessions Astrocyte reads for billing. |
| `vault-relay/` | Owner-only, while the vault relay is on: `relay.sock`, the relay's socket, at the same path on every start; `token`, the token a host's plugins name to it. A start keeps the token while any holder record is not proven Gone (by pid and start time), since that holder's host carries it, and makes a new one when every record is Gone or there are none. |
| `claude-code/roots.json` | Claude Code billing roots, including the runner's `owner_session` name from the build that sends request-id step keys; see [Claude Code notes](harness-llm-runner.md#claude-code-notes). |
| `payer/payer.db`, `payer/store.high-water` | The payer store Astrocyte reads who paid for each request from, and its restore detection; see [data model](data-model.md#6-the-payer-store). |
| `moved-views/` | First views placed by `install-moved-view`. |
| `moved-rows/` | Owner-only. Moved sessions' rows files placed by `install-moved-rows`, as `<session id>.jsonl` while they wait, renamed `<session id>.jsonl.taken` once taken in. |
| `pi-heads.json` | The Pi attach endpoint's discovery file (§3.1). |
| `hosted-heads/<name>.json` | One owner-only record per listed Pi head. |
| `pi-heads/<name>/agent/` | A hosted head's Pi agent folder. Pi's stderr goes to `pi-heads/<name>/pi.stderr`. |
| `hosted-heads-processes/` | Process records of running hosted heads. |
| `pi-extension-<commit>/` | The Pi extension placed for a build, named by the first nine hex digits of its commit. |

## 3. Pi heads

### 3.1 Identity and attach

The module hosts Pi heads when its configuration has a `pi` section: it registers the
Pi host, listens on the Pi attach endpoint and runs the hosted-head supervisor. Without
the section, none of those start. `{}` hosts heads but starts no listed head; heads
start only when the section has `hosted_heads` (§3.2). Any other field is refused by
name. Session references use runner `thalamus-harness` and harness `pi`, and every route
a Pi head's session opens attests `thalamus-harness`.

The module publishes a discovery file holding its loopback address and a token,
owner-only, as `pi-heads.json` in its data folder. Every head the module starts is given
its path in `THALAMUS_HEAD_DISCOVERY_FILE`; without that variable, the extension looks
in the default data folder, `<data home>/cortexkit/thalamus-harness/pi-heads.json`. The
Thalamus extension in each head's Pi reads it to attach. A head attaches only from
Pi 1.5.2, and only with Pi's compaction and cache warming switched off.

A Pi tool call the module keys is keyed `<Pi session id>/<assistant entry id>/<call id>`,
by the module and the extension alike. A call a session moved in from another runner
held keeps that runner's key and is served with `call_carrier` naming it (§3.3).

### 3.2 Hosted heads

Pi heads run headless under the module. A head is listed with
`ck-thalamus-harness pi-head add --data <module data folder> --name <head> --session-file <file>`,
and the module runs it and keeps it running.

`pi-head add` checks that the session file is a Pi session file whose header names a
working directory, and that the head's agent folder `pi-heads/<name>/agent/` exists, with
a `settings.json` that turns Pi's compaction and cache warming off
(`"compaction": {"enabled": false}`, `"cacheWarming": "off"`) and an `auth.json` that
holds only anthropic-auth's vault placeholder as its `anthropic` entry. It refuses,
naming the file and setting, when any of that fails, and also refuses a name already
listed or a session file another head runs. A name is up to 40 lowercase letters, digits, `-` and
`_`, starting with a letter or digit. The command works whether the module runs or
not; a running module reads the list every two seconds, starts added heads and stops
removed ones through their holders. Pi's polite phase closes stdin and allows up to
5 seconds for Pi to exit. Only if Pi still runs does its keeper send SIGTERM to Pi's
own process, wait 500 ms, send SIGKILL and reap it.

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
<pi> --mode rpc --session <session file> --no-extensions -e <data>/pi-extension-<commit>/index.ts -e <anthropic-auth>
```

in the working directory the session file's header records, under a holder: the
module's own image in its holder mode, which keeps Pi's stdin and stdout, records Pi
and its keeper in `holders/pi-<name>.json` (with the SHA-256 of Pi's launch token, never
the token) and writes Pi's process record. A module start that finds a head's holder
running adopts it and starts no second Pi; one whose holder doesn't answer leaves the
head Unknown, named on health and asked again. A build that names no
commit (a modified tree), or one with no extension folder placed for it, starts no head
and logs why. `<anthropic-auth>` is the single entry ending in
`@cortexkit/pi-anthropic-auth` in the `packages` of the person's
`~/.pi/agent/settings.json`, read again at every start; none, or more than one, starts
no head. The environment is built from nothing: `PATH` (the configured Node folder,
then `/usr/bin:/bin`), `HOME` (the module process's own), `PI_CODING_AGENT_DIR` (the head's
agent folder), `THALAMUS_HEAD_DISCOVERY_FILE`, `PI_ANTHROPIC_AUTH_FILE`
(`~/.pi/agent/anthropic-auth.json`) and the configured `env`; the holder adds
`THALAMUS_MANAGED_HEAD` (the head's name) and `THALAMUS_HOLDER_ENDPOINT` (its plugin
listener, which takes no token yet: the extension doesn't use it).

A head whose Pi exits is started again after one second, doubling with each start that
fails or exits within a minute, to at most a minute, and only once the old holder, keeper
and Pi are proven gone. A Pi this module instance started whose attach doesn't come
within 30 s is stopped and started again; a refused attach never stops a Pi. An attach of
a held Pi the module hasn't adopted yet is answered `503 recovering`. Pi's output is read
while it runs, and an extension question is answered as cancelled, since no person is
there to answer it: by the module, or by the holder while no module is attached. Pi is the
only writer of its session file. Hosted heads run on Unix only.

Heads start only when the `pi` section has `hosted_heads`:

```json
{
  "pi": {
    "hosted_heads": {
      "pi": "/opt/pi/node_modules/.bin/pi",
      "node": "/opt/node/bin",
      "env": { "CLAUSTRUM_SUBC_CONNECTION": "/run/claustrum.json" }
    }
  }
}
```

| Field | Meaning |
|---|---|
| `pi` | The Pi executable, an absolute path. |
| `node` | The folder holding the Node binary Pi runs on, an absolute path. |
| `env` | Variables for the extensions Pi loads. It may not set `PATH`, `HOME`, `PI_CODING_AGENT_DIR`, `THALAMUS_HEAD_DISCOVERY_FILE` or `PI_ANTHROPIC_AUTH_FILE`, which the launch sets, nor any `THALAMUS_BRIDGE_*` or `THALAMUS_PI_*` name: those prefixes are reserved for a module-launched Pi, and the extension takes that path instead of attaching when it finds such a launch variable. |

Refusals name the field: a relative `pi` or `node`, an unknown field, or a forbidden
`env` name.

### 3.3 Moving sessions in from another runner

`ck-thalamus-harness move-sessions --from <store> --to <store> --runner-from <module>
--session <id>...` copies the named sessions, which the runner `<module>` hosted, from
that runner's store into this module's store. `--harness` names their harness (`pi`
unless named); `--dry-run` reports what would be copied and every refusal, and writes
nothing. Both modules must be stopped. The source is only read; nothing is moved out of
it.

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

## 4. Management operations

The module declares four management operations: `events_get` (query), described in
[session events](harness-session-events.md#events_get), and `agent_streams.restore`
(mutate), which `restore-agents` calls. `agent_streams.restore` answers only an unscoped
direct caller, the operator, as `ck` reaches the module; every module is refused
`caller_forbidden`, and while agent streams are off it is refused `unavailable`. Its
params are `{dry_run?, sessions?}`; it answers each streamed session with `action`
(`present`, `rebuild` on a dry run, `rebuilt`) or `refused {code, message}`.

`scenario.copy` (mutate) takes `{session}`, the native id of an idle session on the
shared OpenCode 2 server. It admits the same unscoped operator as
`agent_streams.restore`, and starts the server if necessary. OpenCode's native fork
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


## 5. Health

`health.check` answers `Ok` or `Degraded`, never `Failing`, while the process can
answer. The detail is the first component that is not ready, in this order: `store`,
`lease`, `migration`, `control`, `host_readiness`, `bridge_handshake`,
`observation_quality`, `opencode_billing`, `opencode_sign_in`, `routing_outbox`, `agent_streams`, `refusing_steps`. The
metrics report each as
`{ready, reason}`, together with `engram_catalog`, `scan_cache`, `high_water`,
`session_events`, `native_tools` when configured, the sessions, recovery and the
routing relay. Proven by `health::tests::health_separates_components_and_never_fails`.
A stopped agent stream degrades the module with the detail `agent stream stopped:
<session_ref>: <code>`, proven by
`health::tests::a_stopped_agent_stream_degrades_naming_its_session_and_code`.

`sessions_refusing_steps` counts live sessions whose three newest ended runs all
ended because a model step could not be sent, with the same refusal reason. Two
refusals do not count; any other ending clears the streak. The stored encodings counted are
`error` / `step_refused` with `error.reason`, `error` / `compaction_unavailable`, and
`error` / `host_relaunch_failed` (including Claude Code rejecting the first request's
tool list because it differs from the tools the session is configured to expose).
The latter two use their provider code as the reason. A positive count degrades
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
degrades health. It does not confirm the daemon's matching setting. Enable both as
described in [the placement steps](deploy-and-rollback.md#31-host-code-and-configuration).
Proven by `health::tests::carry_containment_true_is_reported_without_degrading_health`
and `health::tests::carry_containment_false_is_reported_without_degrading_health`.

When the runner is ready, the metrics also report `message_numbers_differ`: how many
messages, since the module started, held part numbers in the runner's index that
differ from the ones a read of the session's entries mapped for them. Each such message
is also logged once per module run, as a WARN `message numbers differ` with the
session, the message id and both lowest/highest pairs, and no content. The index's
numbers answer no read yet, so a difference never degrades health. Proven by
`health::tests::message_numbers_differ_is_reported_without_degrading_health` and
`runner::compaction::numbers_tests::a_row_that_differs_from_the_mapped_numbers_is_logged_and_counted_once`.

Beside it the metrics report three counts of the background fill that gives the messages
below a session's compaction cut their part numbers in that index, all since the
module started:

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
and of those that went out without asking (only OpenCode 2 has such requests today). A
group with no request is left out, a host with no report is absent, and a module restart
starts the count again. The values are kept in memory only and never degrade health.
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
