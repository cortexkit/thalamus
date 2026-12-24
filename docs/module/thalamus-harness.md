# Third-Party Harnesses

Third-Party Harnesses lets CortexKit run agent sessions inside coding harnesses that CortexKit does not own: OpenCode 2, Pi, Claude Code and Antigravity. CortexKit decides what each session sees (its system text, tools, model and context management), and the harness runs the model loop. The module itself is a program called Thalamus, which runs under the CortexKit service as the module `thalamus-harness`.

## What it does

For you, the module turns an installed harness into a place where CortexKit's agents can work. It starts the harness when a session needs it, hands it each message you or another agent send, and serves the conversation back to the apps. Every model request the harness makes follows the session's plan: the harness's own system text, built-in tools and automatic compaction are switched off, and if the module can't plan a request, the request is refused rather than sent with the harness's own material in its place.

It also:

- keeps each session's context in shape with Context and Memory Manager (Magic Context), which decides what to summarize or drop as a conversation grows;
- takes the account for each run from AI Model Routing and the Credential Vault, so a harness never needs its own copy of a provider key;
- answers quick questions about an agent's conversation without adding them to it;
- declares sessions for billing, so their usage is counted;
- backs up each agent head's history, so it can be rebuilt or moved to another computer;
- keeps OpenCode 2 and hosted Pi running across a module restart, when that is allowed, so work in flight isn't cut.

Several CortexKit modules work with it. Agent Coordination sends each session its plan and turns, and supplies the plan for a Pi head when it attaches. Context and Memory Manager manages each session's context. AI Model Routing chooses the account for each run, and the Credential Vault holds the credentials. Tool providers serve the tools a plan names, and Model Catalog tells the module each model's limits and how it treats its prompt cache. Spending Tracker reads the sessions to count usage. Backup and Restore keeps the backups of agent heads' history, and Agents and Projects moves heads between computers.

## How to use it

### Turn a harness on or off

A harness runs only when it is both installed and enabled in the module's settings, and all four are enabled by default. Claude Code needs no deployment: the module runs the copy it finds on this computer, or one it installed itself. The other three run only when your CortexKit deployment names them. To stop CortexKit from starting one of them, set its `enabled` setting to `false` in `<config home>/cortexkit/thalamus-harness.jsonc`, where `<config home>` is `$XDG_CONFIG_HOME`, or `~/.config` when that is unset:

```json
{
  "claude_code": { "enabled": false }
}
```

Changes take effect when the module restarts. A missing file, or `{}`, uses every default, and any setting you leave out keeps its default. Unknown fields and explicit `null` values are refused.

When your computer requires settings approval (it carries an approval stamp), a changed settings file applies only after you approve it on your approving device. Until then the last approved settings stay in force.

Enabling a harness doesn't install it. A session that names a harness that is disabled or not installed is refused.

### Give a harness extra environment variables

OpenCode 2 and Pi can each get extra, non-secret environment variables:

```json
{
  "pi": { "env": { "TZ": "UTC" } }
}
```

Don't use this for credentials: names that look like credentials are refused, and so are variables that select executable code, belong to the launcher or name vault connections.

### Choose which OpenCode 2 providers are offered

By default OpenCode 2 offers the providers your installed sign-ins name. To offer exactly a list of providers, in that order, set `opencode2.enabled_providers`:

```json
{
  "opencode2": { "enabled_providers": ["anthropic"] }
}
```

Remove the setting to go back to automatic selection.

### Keep hosts running across restarts

With `carry_containment` on (the default), a module restart can leave the OpenCode 2 servers and hosted Pi processes running, with their turns in flight, for the next instance to take over. The CortexKit service must also be configured to keep them, in its own settings for the module in `subc.jsonc`, and the next build must be able to take over every running host. Claude Code sessions always stop on a restart; a run cut that way resumes its cut step when the module is back.

### List a Pi head

A Pi head is a long-lived Pi session the module runs headless and keeps running. List one with:

```sh
ck-thalamus-harness pi-head add --data <module data folder> --name <head> --session-file <file>
```

The session file must be a Pi session file whose header names a working directory. The head's agent folder, `pi-heads/<name>/agent/` in the module's data folder, must already exist, with a `settings.json` that switches Pi's compaction and cache warming off (`"compaction": {"enabled": false}` and `"cacheWarming": "off"`) and an `auth.json` with anthropic-auth's vault placeholder as its `anthropic` entry, and no credentials. The only other entries allowed are the exact non-secret placeholders that Antigravity writes for `google` and Claustrum Auth writes for its supported Pi providers. A name is up to 40 lowercase letters, digits, `-` and `_`, starting with a letter or digit.

The command works whether the module is running or not; a running module picks up the change within about two seconds. Use `pi-head list` to see listed heads and `pi-head remove` to unlist one, which stops it.

When a head's chat is released, the module stops its Pi, keeps your session file as it is, and doesn't start the head again until the chat is adopted again. `pi-head list` names such a head; use `pi-head remove` if you no longer want it listed.

### Check which version is installed

```sh
ck-thalamus-harness --version
```

It prints the version and the commit it was built from.

## Features

### On every harness

- Sessions run on the plan CortexKit gives them: its system text, its tools and its model. The harness's built-in tools are removed, and the plan's tools run inside the module through the providers that serve them.
- Context and Memory Manager manages each session's context. The harness's own automatic compaction is switched off, and where it cuts the history, the harness writes its own compaction marker.
- A quick question is answered against the request the agent had sent when the question was prepared, and nothing is added to the agent's history. Reusing that request lets the provider serve it from its prompt cache, though a cache hit isn't guaranteed; ask a newly prepared question to include what the agent did since. The module saves that request on disk, in the OpenCode 2 server's state folder or beside a Pi or Claude Code session's own files, so the question survives a restart. Treat those files like the conversation itself. When enabled, a quick question that asks for it may use read-only tools; write tools are never available to it.
- Each run's account comes from AI Model Routing and the Credential Vault. When routing doesn't answer, the module never picks an account for the run itself.
- A run whose model step is cut by a restart keeps its identity, waits, and continues from the stored history without the half-written reply. It ends instead when a tool call was in flight, when the same step is cut a third time, or after an hour without continuing.
- An agent head's history is backed up, and heads can be moved between computers.

### OpenCode 2

Use the checksummed OpenCode 2.5.1 executable for new Linux deployments or rollback. OpenCode 2.6.7, 2.6.6, 2.6.5, 2.6.4, 2.6.3, 2.6.2, 2.6.1 and 2.6.0 can be staged explicitly. OpenCode 2 sessions share one server, except that new worker sessions get a server of their own (`opencode2.worker_server`), which starts when needed and stops after two idle minutes. A session stays on the server it started on.

Both servers keep attachments inline and disable OpenCode 2.6's built-in Claude context cap so the model catalog remains authoritative. Thalamus does not select OpenCode's `persistent` model variant. OpenAI Responses images add `detail: "auto"` on the supported 2.6 releases; that change does not apply to Chat Completions. In 2.6.4, Chat Completions can place a filename before media from a tool result.

Each server runs with a private home, configuration, data and temporary folder, with project configuration and external skills switched off. Auth plugins listed by your deployment make the model requests, reading their accounts from the vault through the module. A model chosen in OpenCode's own interface is honoured.

### Pi

Pi runs headless, one process per session. Listed heads start with the module and are kept running; a head that exits is started again after one second, waiting longer each time while starts keep failing, up to a minute. When your deployment configures hosted heads, the module also starts Pi on demand for new sessions, up to `pi.sessions_max` at once, and stops an on-demand Pi after `pi.idle_stop_minutes` without work. The next message starts it again on the same session journal.

Hosted heads use Pi 1.11.0, with 1.10.0 for rollback, and still accept 1.9.1, 1.9.0, 1.8.0, 1.7.0, 1.6.1 and 1.6.0.

### Claude Code

Each Claude Code session runs as its own headless `claude -p` process, with a private configuration folder and no user or project settings. Every model request goes through a gateway in the module, which fetches the run's credential from the vault just before forwarding the request, so Claude Code never holds a provider credential. Sessions can use Anthropic models, through a subscription or through a company gateway account that serves Anthropic models. The deployment pin is Claude Code 2.1.357, with 2.1.356 accepted for rollback.

A deployment that names a Claude Code executable and its version runs exactly that one. Without one, each process starts the first copy found: your own, on `PATH` or in the usual install folders, then the copy the module installed with `ck harness install claude-code`, or with the button in Alfonso Desktop. A copy the module's version list calls broken is skipped. A new or updated copy is used from the next process on, without a restart. With no usable copy, a message is refused with `harness_not_installed` or `harness_broken`, and existing chats can still be read.

Claude Code sessions stop on every module restart and start again on their session file.

### Antigravity

Antigravity runs as a session-scoped agent over the Agent Client Protocol (ACP). The deployment pin is the publisher's Antigravity CLI 1.6.1. The module also accepts the ACP registry's 1.5.32 and the previous pin, 1.5.29, for rollback. The module's gateway builds model requests from the session's compacted context and forwards them to Google's Cloud Code backend. The module serves the tools approved for the session over the Model Context Protocol (MCP). For the plan in effect, `session.plan_view` lists those tools in the order they appeared in the latest forwarded planner request, when one is available. Antigravity is enabled by default. Without an `antigravity` section in the deployment file, the module runs the copy it finds on this computer: the person's own, else the one `harness.install` put in the module's data folder. A found copy may be a release this list doesn't name; one that the signed version list calls broken is refused. A section in the deployment file wins, and has to enable Antigravity and name one of the releases above. Native sign-in is not available.

After a change of release, in either direction, an existing chat goes on under the new one. Before the module starts the agent, it reads the chat's newest stored steps with the new release and compares them with its own record. If they differ, it refuses the start and logs which step differs.

When running the offline agent tests with a build other than 1.6.1, set `THALAMUS_ANTIGRAVITY_VERSION` alongside `THALAMUS_ANTIGRAVITY_BIN` to select the matching pin. The test of a release change also needs the other release in `THALAMUS_ANTIGRAVITY_OTHER_BIN` and `THALAMUS_ANTIGRAVITY_OTHER_VERSION`.

### Linux, macOS and Windows

All four harnesses run on Linux, macOS and Windows. On Linux and macOS the module can also reconnect to an upgraded CortexKit service in place, keeping its hosts and sessions, unless its settings changed.

On Windows, the module keeps each harness process and everything it starts in a Windows Job Object, so closing the job ends them even if the module exits. Claude Code runs as its native Windows executable, and OpenCode 2 as its Windows build. Pi runs through `node.exe` and Pi's npm package (`dist\bundle\cli.js`), and needs Node 22.19 or newer for Pi 1.11.0. The vault connection the harnesses use is a named pipe on Windows instead of a socket.

## Security

The module runs on one computer, as the user who runs the CortexKit service, and handles that user's conversations. It is not a sandbox against a compromised account: protect the CortexKit service, the module, its data folders and your user account as one trust boundary.

**What it can reach.** The module reads provider credentials from the Credential Vault under its own identity. OpenCode 2 and Pi auth plugins get their accounts through a relay in the module, over a socket only your user can open, and each server or Pi process gets its own token limited to the plugins configured for it. The Claude Code gateway leases a credential just before each request, keeps it in memory for at most 60 seconds, and sends it upstream in place of Claude Code's own key. Every endpoint the module and its hosts open listens only on `127.0.0.1` and needs a token of its own, because any local process can connect to a loopback address. The module calls tool providers, routing and the compaction provider under the identity the CortexKit service vouches for, so another program can't call them in its name.

**What it stores, and where.** Settings are in `<config home>/cortexkit/thalamus-harness.jsonc`. Everything else is in the module's data folder, by default `<data home>/cortexkit/thalamus-harness/`, where `<data home>` is `$XDG_DATA_HOME`, or `~/.local/share` when that is unset. The stores are owner-only. Conversation content lives in the harnesses' own stores: the OpenCode 2 databases under `opencode2-server/` and `opencode2-worker-server/`, each Pi head's session journal, each Claude Code session's journal under `claude-code/sessions/`, and each Antigravity chat's folder under `antigravity/`, which holds the agent's database and the module's copy of the steps the agent later empties. `antigravity/step-layouts/` holds one file for each Antigravity executable that wrote a chat: the field names and numbers the executable describes its stored steps with, so a chat can still be read after that executable is updated or removed. The module's own store keeps message indexes and digests, uploads, compaction views (which include summaries of the conversation), published event bodies, and message bodies Pi reported before its journal held them. A separate payer store records who paid for each model request. Keep all of these out of diagnostic bundles, along with OpenCode's private data folder, where its own sign-in methods can save login state.

Host logs in `holders/` have the module's launch secrets masked, but other credentials and conversation content a harness prints can remain in them; review a log before sharing it.

**What it asks approval for.** On a computer with an approval stamp, a settings change applies only once approved on your approving device. Nothing in a running session waits for you to approve it: the model is offered only the plan's tools, Claude Code refuses disallowed calls without a permission prompt, and a question a Pi extension asks is answered as cancelled, since no person is there to answer it.

**Known limits.**

- Any process running as your user can read the module's owner-only files and, where the system allows, the memory of the module, its harnesses and Claude Code, including tokens and any credential held at that moment. It cannot act as the module towards the CortexKit service just by claiming its name.
- An auth plugin can act for every session on its own OpenCode 2 server, and can read the credentials the vault allows any other plugin on the same launch's list to read.
- On Windows, a plugin can't check who owns the vault relay's pipe before sending its token, so a local user who learns the pipe name may be able to impersonate the relay while it is down.
- A company gateway reached over plain HTTP gets its credential in clear text. The module allows plain HTTP only to a loopback address; run such a proxy as the same user.
- On macOS, and on Linux without process handles, stopping a host checks its identity and signals it in separate steps, so a process id reused in between could be signalled.
- On macOS, a same-user debugger can attach to a binary without hardened runtime, so placed binaries should be signed with hardened runtime.
- These measures keep the module's secrets away from the tools the model runs; they don't limit what those tools can do as your user.

To report a vulnerability, use GitHub's private vulnerability reporting for the `cortexkit/thalamus` repository, never a public issue.

## Settings

You can change these settings in the desktop app's Settings screen, or in `<config home>/cortexkit/thalamus-harness.jsonc`. Every setting takes effect when the module restarts. On a computer with an approval stamp, a change applies at the first restart after it is approved.

### `/carry_containment`

Keep hosts across restarts. Lets OpenCode 2 servers and hosted Pi processes keep running through a module restart, with their turns in flight, so the next instance can take them over.

Default: `true`. Valid values: `true` or `false`.

Hosts are kept only when the CortexKit service's own setting for the module in `subc.jsonc` also allows it and the next build can take over every running host. Claude Code sessions always stop on a restart. Set it to `false` when a restart should stop every host; a run cut that way can still resume its cut step on the next start. The module's health report shows the value it read at start. Takes effect at module restart.

### `/payer`

Session billing declarations. Groups the setting that controls which hosts' sessions are declared to the billing feed.

Default: sessions from all four are declared. Takes effect at module restart.

### `/payer/declare`

Declared billing hosts. Chooses the hosts whose sessions CortexKit declares to the billing feed. It doesn't switch a host on or off.

Default: `["antigravity", "claude_code", "opencode", "pi"]`. Valid values: a list without repeats of `antigravity`, `claude_code`, `opencode` (OpenCode 2) and `pi`.

A declared session makes the billing reader wait up to ten minutes for each request's payer record. Claude Code's gateway writes those records itself, while OpenCode 2 and Pi need auth plugins that send billing reports. Remove a host if its sessions should not be declared. A host added to the list has its live sessions declared at the next start, before their next request. This setting doesn't change how long billing records are kept. Takes effect at module restart.

### `/opencode2`

OpenCode 2. Groups the settings for how CortexKit runs OpenCode 2 sessions.

The Settings screen shows the other OpenCode 2 settings only while `/opencode2/enabled` is true. Hiding them does not remove their saved values.

Default: OpenCode 2 is enabled, quick-question tools are on, a kept server may drain for up to 10 minutes, worker sessions share the usual server, providers are chosen automatically, and no extra environment variables are set. Takes effect at module restart.

### `/opencode2/enabled`

Run OpenCode 2. Allows CortexKit to run OpenCode 2 when it is installed. It doesn't install OpenCode 2.

Default: `true`. Valid values: `true` or `false`.

Set it to `false` if you don't want CortexKit to start OpenCode 2 sessions. A server kept across the restart is then stopped at the next start, ending its runs. Takes effect at module restart.

### `/opencode2/worker_server`

Separate server for workers. Uses a separate OpenCode 2 server for new worker sessions instead of sharing the usual one.

Default: `true`. Valid values: `true` or `false`.

The workers server starts when a worker session needs it and stops after two idle minutes, keeping its sessions. Existing sessions stay on the server they started on, even after you turn the setting off. Takes effect at module restart, for sessions started after it.

### `/opencode2/fork_tools`

Quick-question tools. Lets a quick question that explicitly asks for it make read-only tool calls in an isolated branch of its OpenCode 2 session. It never allows write tools.

Default: `true`. Valid values: `true` or `false`.

Set it to `false` to stop OpenCode 2 quick questions from using tools. Takes effect at module restart.

### `/opencode2/drain_max_minutes`

Host drain time. How long an OpenCode 2 server kept across module restarts may finish its current work before a planned replacement, for example after its launch settings change. `0` replaces it immediately.

Default: `10` minutes. Valid values: a whole number from `0` to `60`.

Raise it to give running turns more time to finish, or lower it to make replacements happen sooner. Takes effect at module restart.

### `/opencode2/enabled_providers`

Enabled providers. Limits OpenCode 2 to an explicit list of provider IDs, offered in that order. When the setting is left out, the providers your installed sign-ins name are offered.

Default: not set. Valid values: a list without repeats; each ID uses lowercase letters, digits and hyphens, and starts with a letter or digit. An empty list is allowed.

A listed provider with no matching sign-in stays in the list, and the module logs a warning. Remove the setting to go back to automatic selection. Takes effect at module restart.

### `/opencode2/env`

Environment variables. Adds environment variables to OpenCode 2 processes.

Default: `{}`, no extra variables. Valid values: names of uppercase letters, digits and underscores that start with a letter, with string values.

Names that select executable code, belong to the host launcher, look like credentials, or name vault connections or enrollment files are refused. Values can't contain a NUL character or `{env:` or `{file:` expansion tokens. When your deployment sets the same variable, the deployment's value wins and the module logs a warning naming your entry. Use it only for non-secret configuration. Takes effect at module restart; a running server kept across the restart is generally drained and replaced when its launch settings change.

### `/pi`

Pi. Groups the settings for how CortexKit runs Pi sessions.

The Settings screen shows the other Pi settings only while `/pi/enabled` is true. Hiding them does not remove their saved values.

Default: Pi is enabled, quick-question tools are on, a kept Pi process may drain for up to 10 minutes, at most six on-demand Pi processes run at once, an idle one stops after two minutes, and no extra environment variables are set. Takes effect at module restart.

### `/pi/enabled`

Run Pi. Allows CortexKit to run Pi when it is installed. It doesn't install Pi.

Default: `true`. Valid values: `true` or `false`.

Set it to `false` if you don't want CortexKit to start Pi sessions. A Pi kept across the restart is then stopped at the next start, ending its runs. Takes effect at module restart.

### `/pi/fork_tools`

Quick-question tools. Lets a quick question that explicitly asks for it make read-only tool calls in an isolated branch of its Pi session. It never allows write tools.

Default: `true`. Valid values: `true` or `false`.

Set it to `false` to stop Pi quick questions from using tools. Takes effect at module restart.

### `/pi/drain_max_minutes`

Host drain time. How long a Pi process kept across module restarts may finish its current work before a planned replacement. `0` replaces it immediately.

Default: `10` minutes. Valid values: a whole number from `0` to `60`.

Raise it to give running turns more time to finish, or lower it to make replacements happen sooner. Takes effect at module restart.

### `/pi/sessions_max`

Concurrent Pi sessions. The most on-demand Pi processes that run at once. Listed Pi heads don't count.

Default: `6`. Valid values: a whole number from `1` to `4,294,967,295`.

At the limit, the module stops the Pi process of the session that has been idle longest, keeping the session itself, to make room. When no process can be stopped, the new start is refused and can be retried. Lower it to use fewer resources, or raise it to allow more Pi sessions at once. Takes effect at module restart.

### `/pi/idle_stop_minutes`

Pi idle timeout. Stops an on-demand Pi process after this many minutes with no active run or waiting message.

Default: `2` minutes. Valid values: a whole number from `1` to `4,294,967,295`.

The session stays available: its next message starts Pi again on the same session journal. Raise it to keep idle processes ready for longer, or lower it to free resources sooner. Takes effect at module restart.

### `/pi/env`

Environment variables. Adds environment variables to Pi processes.

Default: `{}`, no extra variables. Valid values: names of uppercase letters, digits and underscores that start with a letter, with string values.

The same names and values are refused as for OpenCode 2. In addition, `PATH`, `HOME`, `PI_CODING_AGENT_DIR`, `PI_ANTHROPIC_AUTH_FILE` and any name starting with `THALAMUS_` belong to the launcher, and on Windows so do `USERPROFILE`, `SystemRoot`, `TEMP` and `TMP`, in any letter case. When your deployment sets the same variable, the deployment's value wins and the module logs a warning. Use it only for non-secret configuration. Takes effect at module restart.

### `/claude_code`

Claude Code. Groups the settings for how CortexKit runs Claude Code sessions.

The Settings screen shows the quick-question tools setting only while `/claude_code/enabled` is true. Hiding it does not remove its saved value.

Default: Claude Code is enabled and quick-question tools are on. Takes effect at module restart.

### `/claude_code/enabled`

Run Claude Code. Allows CortexKit to run Claude Code when it is installed. It doesn't install Claude Code.

Default: `true`. Valid values: `true` or `false`.

Set it to `false` if you don't want CortexKit to start Claude Code sessions. Takes effect at module restart.

### `/claude_code/fork_tools`

Quick-question tools. Lets a quick question that explicitly asks for it make read-only tool calls in an isolated branch of its Claude Code session. It never allows write tools.

Default: `true`. Valid values: `true` or `false`.

Set it to `false` to stop Claude Code quick questions from using tools. Takes effect at module restart.

### `/antigravity`

Antigravity. Groups the settings for how CortexKit runs Antigravity sessions.

The Settings screen shows the quick-question tools setting only while `/antigravity/enabled` is true. Hiding it does not remove its saved value.

Default: Antigravity is enabled and quick-question tools are on. Takes effect at module restart.

### `/antigravity/enabled`

Run Antigravity. Allows CortexKit to run Antigravity when it is installed on this computer. It doesn't install Antigravity.

Default: `true`. Valid values: `true` or `false`.

Set it to `false` if you don't want CortexKit to start Antigravity sessions. Takes effect at module restart.

### `/antigravity/fork_tools`

Quick-question tools. Lets a quick question that explicitly asks for it make read-only tool calls in an isolated branch of its Antigravity session. It never allows write tools.

Default: `true`. Valid values: `true` or `false`.

Set it to `false` to stop Antigravity quick questions from using tools. Takes effect at module restart.

## Commands

`ck harness` shows, installs and removes the agent programs that chats run on. It asks the running module:

- `ck harness status` prints one line per program: its version, where it comes from, and for a missing one the command that installs it.
- `ck harness install claude-code` (or `antigravity`) installs a program after you confirmed that it's you, and shows the progress. Ctrl-C ends only the command; the install goes on.
- `ck harness remove claude-code` (or `antigravity`) removes the copies CortexKit installed. Your own copy stays.

With `--json`, each prints the module's own replies, one per line. The exit code is 0 on success, 1 when it didn't work, and 2 for wrong arguments.

The module's other commands run through its program, `ck-thalamus-harness`. Most work offline; `restore-agents` asks the running module.

- `ck-thalamus-harness --version` prints the version and the commit it was built from. `--help` prints usage.
- `ck-thalamus-harness pi-head add --data <module data folder> --name <head> --session-file <file>` lists a Pi head for the module to run (see How to use it).
- `ck-thalamus-harness pi-head remove --data <module data folder> --name <head>` unlists a head; a running module stops it.
- `ck-thalamus-harness pi-head list --data <module data folder>` prints each listed head.
- `ck-thalamus-harness restore-agents --connection <connection file> [--session <session-ref>]... [--dry-run]` asks the running module to rebuild missing harness data from the agents' backups.
- `ck-thalamus-harness restore-install <restored-db> [--into <dir>] [--from-backup or --rollback-snapshot]` places a restored copy over the stopped module's store.
- `ck-thalamus-harness reclaim-lines --data <module data folder> [--dry-run]` deletes the history that live sessions no longer use from the stopped module's store and compacts the file. Try it with `--dry-run` on a copy first.
- `ck-thalamus-harness launch-digests --data <module data folder>` prints the configured kept hosts' launch digests without launching or writing anything.
- `ck-thalamus-harness stage-compatibility --holders <holder folder> --data <candidate configuration folder>` reports whether a build can keep the running hosts when it is placed, without contacting them.
- `ck-thalamus-harness move-sessions --from <store> --to <store> --runner-from <module> --session <id>... [--harness <name>] [--dry-run]` copies sessions another runner hosted into this module's store, with both modules stopped.
- `ck-thalamus-harness install-moved-rows` and `install-moved-view` place a moved OpenCode 2 session's messages and first context view for the module to take in.
- `ck-thalamus-harness session-rows --harness pi --file <journal> --session <id> [--head]` reads a Pi session journal without changing it and prints its active branch.
- `ck-thalamus-harness --migration-chains` prints the store's migration versions without opening the store.

Only one command is accepted at a time, and an unknown argument is refused before anything is touched.

## Troubleshooting

The module has no `ck doctor` checks of its own. `ck doctor` still checks that its program is installed and that the module is running and healthy. For the detail of each part, run `ck health thalamus-harness --verbose`, described below.

### What the health report checks

The module reports its health as `Ok` or `Degraded`, and keeps answering either way. The report has a component for each part it checks: among them its store and the store's writer lease, its settings, migrations, the CortexKit service features it needs, the message bus, host readiness, the vault relay, OpenCode 2 sign-ins, sessions that keep failing to take a model step, and moved sessions. A degraded report names the reason; for a settings problem it names the file, the setting's JSON pointer and the problem, never the value.

### The module starts no harness

An invalid settings file or deployment file leaves the module degraded: it starts no host and refuses messages until the file is fixed, then starts by itself within a few seconds. You don't need to restart it. The health reason names the file and the setting, for example `/pi/env/SHARED_DIR`. Warnings, such as a provider with no matching sign-in or a variable your deployment overrides, are logged at start and don't degrade health.

On a computer with an approval stamp that has no approved settings for the module yet, the module starts on the defaults, ignoring the file, and reports `NoApprovedConfig` until you approve the settings.

### The module waits before it starts

When something keeps the module from starting, it stays up, says why in its health report, and answers each message with the same sentence. It tries again by itself about every 30 seconds:

- **Waiting for the Credential Vault:** unlock it.
- **The disk is full, or your account can't open the module's data:** free some space, or give your account the rights to the folder.
- **Another copy is still using the data:** wait until it has ended.
- **A newer version last used this computer's chats:** update the module again.

### A session is refused for its harness

A session naming a harness that is disabled in settings or not installed by the deployment is refused, naming `harness`. Check the harness's `enabled` setting and that your deployment installs it.

A Pi session that needs a new Pi process is refused with `pi_sessions_not_configured` when the deployment doesn't configure hosted heads. A refusal with `host_unavailable` means the host can't start sessions until it is fixed: its configuration is invalid, its version or platform is unsupported, or its executable is missing. The refusal names which.

### OpenCode 2 sign-in failed

When a configured sign-in fails at the OpenCode 2 server's start, health names each failed sign-in, its provider and method. A later start with no failed sign-ins clears it. When an account needs a new sign-in, the run ends asking you to sign in; send again once you have.

### An OpenCode 2 server stops responding

A server that hasn't answered for 120 seconds is kept running and named degraded on health, because stopping it would end every session's turn in flight. To recover, disable the module and enable it again.

### Sessions can't take a model step

When a live session's three newest runs all ended because a model step couldn't be sent, for the same reason, health is degraded with the number of such sessions and the most common reason. Any other ending clears the count.

### The vault relay is unavailable

If the relay can't open, OpenCode 2 and Pi still start but their auth plugins can't reach the Credential Vault through it. Health shows the relay as not ready, without degrading the module on its own.

### Pi heads don't start

`pi-head add` refuses a head, naming the file and setting, when the session file, the agent folder, its `settings.json` or its `auth.json` isn't as described above, or when the name or session file is already listed. The module loads the sign-in packages listed in the deployment file's `pi.plugins`. Only if that list is missing does it look for exactly one `@cortexkit/pi-anthropic-auth` in your `~/.pi/agent/settings.json`; without that entry in an older deployment, Pi doesn't start. An invalid shared agent folder for on-demand Pi processes degrades health with `pi_sessions_agent_invalid`, and new on-demand starts are refused until it is repaired.

### A run shows as waiting after a restart

A run cut by a restart waits with reason `restart` until the module and its host are back, then continues its cut step. If the host had already finished the turn before the cut (the run's newest reply in the host's stored history is the turn's final answer or its error, with nothing after it), the run ends from that history instead, and the host is sent nothing. It ends `interrupted` when a tool call was in flight, when the same step was cut three times (`restart_loop`), or after an hour (`restart_expired`).
