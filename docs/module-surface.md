# Module surface

`ck-thalamus-harness` runs as two daemon modules, `thalamus-harness` (OpenCode 2
sessions) and `thalamus-pi` (Pi heads). The subconscious daemon starts both from the
same executable and appends `--subc <connection-file>`. Neither is meant to be run by
hand except for the offline commands below.

Requests reach a module through the daemon as `{"method": "<op>", "params": {...}}`. A
successful reply is `{"result": ...}`; a refusal is an error frame whose body is
`{code, message, detail?}`.

## 1. Command line

| Invocation | Effect |
|---|---|
| `ck-thalamus-harness --subc <connection-file>` | Run as `thalamus-harness`. |
| `ck-thalamus-harness --pi-heads --subc <connection-file>` | Run as `thalamus-pi`. |
| `ck-thalamus-harness --version`, `-V` | Print `ck-thalamus-harness <version> (commit <sha>)` and exit. A build from a modified tree prints `(dirty)`; one whose commit could not be read prints `(commit unknown)`. |
| `ck-thalamus-harness --migration-chains` | Print every store migration chain this build applies, as `{"<namespace>": <highest version>}`, and exit without opening a store. See [data model](data-model.md). |
| `ck-thalamus-harness --help`, `-h` | Print usage and exit. |
| `ck-thalamus-harness restore-install <restored-db> [--into <dir>]` | Place a store Engram restored over the stopped module's store; see [the module README](../crates/thalamus-harness-module/README.md#operator-placing-a-restored-store). |
| `ck-thalamus-harness session-rows --attach <attach-file> --session <id> [--head]` | Print every row of an OpenCode 2 session on the running module's server, as JSON lines `{"id", "number", "compaction"}`. With `--head`, print one line: the session's model, the facts the runner sends its compaction provider at Setup (context window, output reserve, provider rules) and its newest entry. |
| `ck-thalamus-harness session-rows --harness pi --file <journal> --session <id> [--head]` | Read a Pi session journal, read-only, and print its active branch as JSON lines `{"mid", "entry", "pi"}`. With `--head`, print the newest entry and the branch's latest model with its provider rules; a journal holds no context window. |
| `ck-thalamus-harness install-moved-view --data <module data folder> --session <id> --from <file>` | Put the first view of a session moved onto this runner into the module's `moved-views` folder; the runner checks and applies it before the session's next step. |
| `ck-thalamus-harness pi-head add --data <thalamus-pi folder> --name <head> --session-file <file>` | List a Pi head for `thalamus-pi` to run headless (§3). |
| `ck-thalamus-harness pi-head remove --data <thalamus-pi folder> --name <head>` | Unlist a head; a running module stops it. |
| `ck-thalamus-harness pi-head list --data <thalamus-pi folder>` | Print each listed head as one JSON line. |

Exactly one command is accepted. The whole argument list is parsed first, so an
unknown argument is refused before the launch nonce, the connection file or the daemon
is touched. Proven by `unknown_flag_is_refused_before_any_io` and
`version_and_migration_chains_are_offline` in `crates/thalamus-harness-module/tests/cli.rs`.

The command line alone chooses the module: the daemon's entry for `thalamus-pi` runs
the same executable with `args: ["--pi-heads"]`, and no environment variable, including
`SUBC_MODULE_ID`, changes the mode.

## 2. `thalamus-harness`

### 2.1 Configuration

The module reads the file named by `THALAMUS_HARNESS_CONFIG`, or `config.json` in its
data folder. Only its `opencode2` section is read; without one, the module hosts no
OpenCode 2 sessions and refuses a send naming that harness as
`invalid_params {field: "harness"}`.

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
| `opencode2-server/`, `hosts/` | The shared server's private state and its process record. |
| `opencode2-attach.json` | The running server's address and password, owner-only, so a person can attach a terminal to a session. |
| `opencode-sessions/roots.json` | The sessions Astrocyte reads for billing. |
| `moved-views/` | First views placed by `install-moved-view`. |

## 3. `thalamus-pi`

### 3.1 Identity and data folder

`thalamus-pi` validates that the daemon's storage descriptor names its own module id
and folder before opening the store, never reads `THALAMUS_HARNESS_CONFIG`, and pins its
executable only inside its own folder after taking its store lease. Session references
use runner `thalamus-pi` and harness `pi`. Its folder is
`<data home>/cortexkit/thalamus-pi/`, and the store must be `store.db` in it:

| Path | What it holds |
|---|---|
| `store.db`, `store.high-water`, `removals/` | As for `thalamus-harness`. |
| `config.json` | Operator configuration (optional): `{}` or a `hosted_heads` section. |
| `host-supervisor/`, `logs/`, `engram-catalog.json` | As for `thalamus-harness`. |
| `hosted-heads/<name>.json` | One owner-only record per listed head. |
| `heads/<name>/agent/` | A hosted head's Pi agent folder. Pi's stderr goes to `heads/<name>/pi.stderr`. |
| `hosted-heads-processes/` | Process records of running hosted heads. |
| `pi-extension-<commit>/` | The Pi extension placed for a build, named by the first nine hex digits of its commit. |

The module publishes a discovery file holding its loopback address and a token, owner-only:
`$THALAMUS_HEAD_DISCOVERY_FILE`, else `$XDG_RUNTIME_DIR/thalamus-pi-heads.json`, else
`~/.local/share/cortexkit/thalamus-pi-heads.json`. The Thalamus extension in each
head's Pi reads it to attach. A head attaches only from Pi 1.3.0, 1.4.0 or 1.5.0, and
only with Pi's compaction and cache warming switched off.

### 3.2 Hosted heads

Pi heads run headless under `thalamus-pi`. A head is listed with
`ck-thalamus-harness pi-head add --data <thalamus-pi folder> --name <head> --session-file <file>`,
and `thalamus-pi` runs it and keeps it running.

`pi-head add` checks that the session file is a Pi session file whose header names a
working directory, and that the head's agent folder `heads/<name>/agent/` exists, with
a `settings.json` that turns Pi's compaction and cache warming off
(`"compaction": {"enabled": false}`, `"cacheWarming": "off"`) and an `auth.json` that
holds only anthropic-auth's vault placeholder as its `anthropic` entry. It refuses,
naming the file and setting, when any of that fails, and also refuses a name already
listed or a session file another head runs. A name is up to 40 lowercase letters, digits, `-` and
`_`, starting with a letter or digit. The command works whether the module runs or
not; a running module reads the list every two seconds, starts added heads and stops
removed ones (stdin closed, then SIGTERM, then SIGKILL).

For each listed head, `thalamus-pi` runs

```
<pi> --mode rpc --session <session file> --no-extensions -e <data>/pi-extension-<commit>/index.mjs -e <anthropic-auth>
```

in the working directory the session file's header records. A build that names no
commit (a modified tree), or one with no extension folder placed for it, starts no head
and logs why. `<anthropic-auth>` is the single entry ending in
`@cortexkit/pi-anthropic-auth` in the `packages` of the person's
`~/.pi/agent/settings.json`, read again at every start; none, or more than one, starts
no head. The environment is built from nothing: `PATH` (the configured Node folder,
then `/usr/bin:/bin`), `HOME` (the module process's own), `PI_CODING_AGENT_DIR` (the head's
agent folder), `THALAMUS_HEAD_DISCOVERY_FILE`, `PI_ANTHROPIC_AUTH_FILE`
(`~/.pi/agent/anthropic-auth.json`) and the configured `env`.

A head whose Pi exits is started again after one second, doubling with each start that
fails or exits within a minute, to at most a minute. Pi's output is read while it runs,
and an extension question is answered as cancelled, since no person is there to answer
it. Pi is the only writer of its session file. Hosted heads run on Unix only.

Heads start only when `config.json` has a `hosted_heads` section:

```json
{
  "hosted_heads": {
    "pi": "/opt/pi/node_modules/.bin/pi",
    "node": "/opt/node/bin",
    "env": { "CLAUSTRUM_SUBC_CONNECTION": "/run/claustrum.json" }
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

## 4. Management operations

Both modules declare one management operation, `events_get` (query), described in
[session events](harness-session-events.md#events_get). The `llm-runner/v1` ops are
served on session-bound routes beside it (see
[the llm-runner surface](harness-llm-runner.md)), and the `compaction-runner/v1` ops on
the routes a session's compaction provider opens. Any other method is refused as
`invalid_request`.

## 5. Health

`health.check` answers `Ok` or `Degraded`, never `Failing`, while the process can
answer. The detail is the first component that is not ready, in this order: `store`,
`lease`, `migration`, `control`, `host_readiness`, `bridge_handshake`,
`observation_quality`, `opencode_billing`. The metrics report each as
`{ready, reason}`, together with `engram_catalog`, `scan_cache`, `high_water`,
`session_events`, `native_tools` when configured, the sessions, recovery and the
routing relay. Proven by `health::tests::health_separates_components_and_never_fails`.

`lease` is brought up to date as each report is built, with no timer: it reads the
store's writer fence, bounded to one second, and reports the lease lost once a newer
writer has stamped a higher epoch. Proven by
`health::tests::health_report_reads_the_writer_fence_without_a_timer`.
