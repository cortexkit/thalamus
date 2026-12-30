# Deploy and roll back

This guide replaces a running `ck-thalamus-harness` with a new build, and puts the
previous build back if needed. The executable runs as one module, `thalamus-harness`.
Paths are placeholders: `<placed binary>` is the `program` path in the daemon's module
entry, and `<store>` is the module's main `store.db`, by default
`<data home>/cortexkit/thalamus-harness/store.db`.

The checks below read the binary that will actually run and the store it will open. A
check against a copy proves nothing about the placed file.

## GitHub releases

The [Release workflow](../.github/workflows/release.yml) uses
[`scripts/release/release-build.sh`](../scripts/release/release-build.sh) to build
`ck-thalamus-harness` from a clean commit. The build excludes code that lets test
rigs stop the runner or its host supervisor. Each supported target runs its native
tests in a job beside its build, and the version's files count only when both are
green. On Linux, x86-64 and arm64 each build on their own
architecture with pinned cargo-zigbuild and Zig, targeting glibc 2.28. Before
packaging, the workflow rejects binaries that require a newer glibc. Both macOS packages
build on Apple silicon; the tests for Intel run on `macos-15-intel`. The build refuses links
to libraries outside `/usr/lib` and `/System`, including Homebrew libraries.
The shared `macos-module-app` action signs `Agent Foundational Toolkit.app` (`io.cortexkit.code-tools`)
with a Developer ID Application certificate, the hardened runtime and no
entitlements. It notarizes the app, staples the ticket and checks the finished ZIP.
The workflow checks third-party notices and runs the extracted executable on every
target. The Intel macOS ZIP must start on `macos-15-intel` before assembly. The workflow
loads the separately packaged host code on Linux and Windows. Each ZIP
has a SHA-256 sidecar. The installer reads `release-manifest.json`, whose `requires_core`
comes from `THALAMUS_REQUIRES_CORE` in the Release workflow's top-level `env`.
The workflow also attaches the module's page for the documentation site,
`docs/module/thalamus-harness.md` as committed, under the
name `module-thalamus-harness.md` with its own SHA-256 sidecar.

A version is built once. Push its commit to the branch `release/v<version>`: the workflow
builds, signs and tests the final files of all six targets and keeps them for 30 days as
the run's `release-assets`. Install and try exactly those files. Then land the commit on
`main` and push the tag `v<version>` on it. The tag builds nothing. It takes the files of
the newest green run of that branch for the same commit, checks them against their
checksums and publishes them. Without such a run, or without a green push CI run for the
commit on `main`, it publishes nothing.

The release's title and text come from the `release-text` action that all CortexKit
modules share: the name and first sentence of that page, the oldest CortexKit version
from the manifest and a link to the documentation. From the second version on, write
what changed for people who use the module into
`.cortexkit/release-notes/v<version>.md`; without that file, or while the page isn't
public, a tag publishes nothing.

The Linux and Windows ZIPs have the executable at the root alongside
`opencode2-plugin/thalamus/`, `pi-extension/thalamus/` and `claude-code-plugin/thalamus/`. The OpenCode and Pi
trees include their vendored Wasm. You can stage these folders as overrides (§3.1);
if configuring a loader, copy it from the plugin's nested `loader/` folder
(`opencode2-plugin/thalamus/loader/` or `pi-extension/thalamus/loader/`) to the
configured loader path. No `node_modules` or test data ships in the ZIP.

The macOS ZIPs (`ck-thalamus-harness-darwin-arm64.zip` for Apple silicon and
`ck-thalamus-harness-darwin-x64.zip` for Intel) each contain only `Agent Foundational Toolkit.app`. Its executable
is at `Agent Foundational Toolkit.app/Contents/MacOS/ck-thalamus-harness` and its notices at
`Agent Foundational Toolkit.app/Contents/Resources/THIRD-PARTY-NOTICES.md`. The executable carries
the three host trees. All builds write their bundled trees under `host-plugins/` in
the module's data folder, including when a deployment file is present.
Use the intact app to stage, install or roll back the macOS release: copying out,
renaming or hard-linking just the executable breaks the signature. A path in `bin/`,
including `ck-harness` for the `ck harness` command, can be a symbolic link into the app.

To rehearse without publishing, manually dispatch the workflow. To publish,
use a `v<crate version>` tag on a commit that landed on the default branch (`main`) and passed push
CI. The workflow uploads a draft, checks the uploaded bytes against its assets,
then publishes. A tag publishes the six targets built by the release branch. A run started by hand
publishes nothing, and builds and tests both Windows targets only with its `windows`
choice on.

The Intel macOS release also needs a public signed harness version list that offers
the Intel Antigravity artifact so the fresh-install test can pass. Publishing the
module package does not enable Intel installs in CortexKit Setup.

## 1. Build

This native build targets the local system. Use the GitHub release build for a
Linux binary that must run on glibc 2.28 and newer.

```sh
cargo build --locked --release -p thalamus-harness-module   # target/release/ck-thalamus-harness
target/release/ck-thalamus-harness --version
```

The version line names the commit (`ck-thalamus-harness <version> (commit <sha>)`). A
build from a modified tree prints `(dirty)`; do not deploy it. A build without a
commit uses the bundled Pi extension.

## 2. Two checks

A build is placed only after two separate checks, because each answers a different
question and neither answers the other's:

- **The store's migration chains** (§2.1): can the staged build open the store, and can
  the rollback copy still open it afterwards?
- **The live hosts' compatibility** (§2.2): can the staged build take over the hosts the
  running module keeps alive across a restart (the OpenCode 2 heads server, the optional
  workers server, and hosted Pi processes, each kept by its own holder), or must they
  be stopped first?

A build that passes the first can still be unable to serve the hosts that are running,
and a build that can serve them can still migrate the store past the rollback copy.
Neither check alone makes a placement, or a rollback, safe.

A rollback build can also lose session facts that only newer builds store. An older
build reads a session's record but writes it back without the members it doesn't know,
and rolling forward again can't recover them. A rollback to a build that predates
[cut-step recovery](harness-llm-runner.md#runs-cut-by-a-restart) has two effects:

- **During the rollback:** the older build doesn't understand restart waits or the list
  of native entries excluded from history, so a run waiting to resume isn't resumed, and
  an excluded partial reply can reach the model.
- **After rolling forward again:** an OpenCode 2 session the older build rewrote no
  longer excludes those entries. On Pi, OpenAI reasoning indexed before the rollback can
  be marked as signed again rather than encrypted, which changes how a compaction view may
  edit around it. A session whose record lost its rule for which earlier reasoning a
  request may still carry (its signed floor) falls back to the legacy rule. Each costs
  that session one prompt-cache rewrite. Claude Code reads its exclusions from the
  session file again.

The rollback executable for Claude Code 2.1.358 is 2.1.357. An older rollback from
2.1.335 to 2.1.332 renames a historical message carrying text sent while the turn
was running. The delivery receipt still points at the old name.

A rollback to 0.1.2 or older does not honor a session hold. The chat can start work, and
the older build drops the hold if it rewrites the session. Set the hold again
after updating. A move to an older receiver likewise leaves the chat awake; set
the hold after arrival on a receiver that supports it.

### 2.1 The store's migration chains

The store's schema is a set of migration chains, each a namespace with its own version
that only moves forward; a build refuses a store that records a version above the one it
knows. `--migration-chains` prints the chains a build applies.

The schema squash replaces the old 59 chains with `thalamus_ledger`,
`thalamus_high_water`, and `thalamus`. The current build also applies the independent
chains listed in the [data model](data-model.md#2-migration-chains). On an existing
installation that has not crossed the squash point, first run
build `fed625f31` and keep it as the rollback copy. That commit is the last release with
all 59 old chains;
see the [migration chains](data-model.md#2-migration-chains). The squash build refuses to start or install a
backup if any of those 59 chains is present but their set or versions don't match the
squash point. The refusal
`store_before_squash_point` names the build to run first and the mismatched records.
For an older backup, open the backup with the squash-point build in a separate data
directory before installing it. The rollback-floor probe compares reported chains;
its `SAFE` verdict does not replace this startup and restore requirement.

The squash keeps the old records and doesn't rewrite the schema. Build `fed625f31`
can reopen the upgraded store and ignores the new records. A store created fresh by
the squash build has no old records and is not a rollback target for a pre-squash
binary. The separate payer store is unchanged.

A rollback to 0.1.0 can reopen a restored chat's stale local copy without checking which
computer has it. Before rolling back, list those held copies on a consistent store backup
with `SELECT session_ref, state, reason FROM harness_runner_bring_back WHERE held_files = 1;`.

**Payer schema 2 has a separate rollback floor.** The rollback-floor probe does not
measure `payer.db`. Before placement, use Astrocyte to read an isolated SQLite payer
database migrated from schema 1 with the new build. Compare the reader result against the
[payer schema 2 sample](../crates/thalamus-harness-module/test-vectors/payer-schema-v2/):
the schema-1 row has `NULL` admission, and the held row retains its placement admission.
The JSON is the expected projection, not the database input. Take a consistent copy of the
schema-1 `<module data folder>/payer/payer.db`. Use SQLite's backup mechanism rather than
copying a live database file. Keep that copy with the rollback build. The new build
adds `payer_record.admission_id` when it opens the store. A build that knows only schema
1 then refuses the store as `payer store schema ahead`. The restore procedure is in
[Spending limits and payer schema 2](#spending-limits-and-payer-schema-2).

**Payer run and turn IDs do not change the payer schema version.** The `payer_runs` chain
adds nullable columns without advancing the `payer` chain or the schema marker.
A schema-2 rollback build reads and writes the same database, leaving the new columns
NULL on rows it writes. Before placing a build that writes those columns, check Astrocyte's
join with the [payer Runs sample](../crates/thalamus-harness-module/test-vectors/payer-runs-v1.1/).

Keep the currently placed binary as the rollback copy (the whole app for a bundled
macOS release), then run, for the module's live store:

```sh
python3 probes/rollback_floor_check.py \
  --staged target/release/ck-thalamus-harness \
  --store <store> \
  --rollback <rollback copy>
```

- Exit `0`: the chain, removals-journal and pruned-history checks all passed. This is
  a preflight, not a trial open of the store by either binary.
- Exit `1`: refused. The report names each namespace, and ends with one line per
  refusal, `REFUSAL <namespace> <required version> <code>`. Do not deploy: a migration
  chain is incompatible, the removals journal is missing or incomplete, or a binary
  cannot handle the store's pruned runner history.
- Exit `2`: could not measure. Treat it as refused. This includes a rollback copy that
  can't report its chains: missing, not runnable, too slow, or printing something else.

A rollback copy built before `--migration-chains` existed can't report its chains. Only
when you know that is the reason, add `--rollback-predates-chains` to let the check
continue without measured rollback chains. It does not infer the rollback's versions
from the store. An advancing shared chain is refused as `rollback_unknown`, and pruned
runner history is refused as `rollback_runner_window_unsupported`.

The check opens the store read-only, so it is safe against a live store. Its rules are in
[data model](data-model.md#5-the-rollback-floor).

### 2.2 The live hosts' compatibility

First place any plugin overrides the staged build should use (§3.1), then
ask the staged build what it would do with each host the running module keeps:

```sh
THALAMUS_HARNESS_CONFIG=<deployment file the staged build will start with> \
  target/release/ck-thalamus-harness stage-compatibility \
  --holders <module data folder>/holders --data <module data folder>
```

For a bundled macOS candidate or rollback, pass the path to the executable inside
the intact app to either check.

The compatibility check reads the holders' records and the configuration: the deployment file that
`THALAMUS_HARNESS_CONFIG` names (`config.json` in the `--data` folder without it), and
the user settings file `<config home>/cortexkit/thalamus-harness.jsonc` as it is on disk,
not the settings the daemon's config gate ([module
surface](module-surface.md#user-settings)) delivers to a running module. It checks process
identities to skip records whose processes are gone, and reads the configured host assets
for their digests. It never contacts a holder, opens the store or starts a host. It prints
one JSON object whose `placement` is:

- `restart`: the staged build serves every kept host's protocols, so a restart keeps the
  hosts (§3.2). It compares, by content, the folder each host loaded and the settings it
  was launched with against what the staged build would launch it with:
  - Hosts whose loaded content differs from the staged build's, or whose digests were
    computed with another digest algorithm, are listed in `replaced`: at the restart the staged build
    stops each of them alone, through its holder, and starts it fresh. Those hosts' turns
    end at the restart (their runs end `interrupted` with `plugin_replaced`); every
    other host's turns go on. The loaded folder is the loader folder when one is
    configured (`opencode2.loader`, `pi.hosted_heads.loader`), and otherwise the plugin
    itself. The check uses the same plugin as startup. Moving identical files to a
    different folder does not replace a host.
  - Hosts whose loaded folder matches but whose launch settings differ (a newer auth
    package, Pi or Node, say) are listed in `flagged`, with the prefix
    `drains, then replaced: `. The staged build adopts each of them, holds every send
    that would start a new turn on it, and lets its running turns finish for up to its
    `drain_max_minutes` (user settings, default 10). Once no turn runs, or at that
    bound, it stops the host through its holder, interrupting any turn still running,
    and starts it fresh with the new settings; the held sends then go to the new host.
    This build drains every OpenCode 2 server and listed Pi head whose launch settings
    changed. A change limited to the OpenCode 2 server's sign-in plugins is the
    exception: when the module recorded the server's launch settings beside its holder
     record, adoption does not wait for a separate trial server to prove the new
     configuration loads. A successful trial applies the change only if the same
     holder is still attached. The host is not listed.
  - If a carried host needs a per-launch vault relay grant and its record lacks the
    marker, the check can list it in `replaced` with the prefix `drains, then replaced: `
    instead of keeping it or draining it for another reason. At startup the module can
    also check saved grants. It does not replace a host for a missing grant if the
    relay itself could not start.
  - A `flagged` entry without that prefix is a host adopted as it runs: it keeps its
    settings until its next start, and the module names it in its health detail without
    being degraded.

  When a Pi head loads its extension directly (no `pi.hosted_heads.loader`), a build that
  changes only the Pi extension restarts the module, replaces the Pi processes and keeps
  the OpenCode 2 server and its turns. With a loader configured, the same build changes
  neither digest: Pi has loaded the loader, which is unchanged, so the Pi processes are
  kept, and each switches to the new extension version at the start of its next run.
  The OpenCode 2 plugin under `opencode2.loader` works the same way: the server is kept,
  and each project folder switches to the new plugin version at its next hook call. Only
  a change to a loader folder's own content replaces the hosts that load it.
- `terminal`: the hosts must be stopped before the staged build starts (§3.3). The
  reasons are listed: in `protocols`, a protocol of a kept host that the staged build
  doesn't serve, or a kept host whose record names no protocols; in `digests`, a host its
  configuration no longer names. An on-demand Pi session holder need not be named in
  the configuration: the check still verifies its recorded protocols, and startup
  recovery decides what to do with it.
- `refused` (exit `1`): the staged build can't measure, for a kept host, the folder it
  would have that host load or, for the OpenCode 2 server and listed Pi heads, the
  launch it would start it with (listed in `unmeasured`), usually because the host code
  isn't placed. Fix that and run the check again. A configuration the staged build can't
  read also exits `1`, with the error printed instead of the JSON object.

Exit `2` means the holders' records couldn't be read; treat it as refused.

A build from before hosts were kept across restarts has no `stage-compatibility`
command. Placing such a build, or placing this kind of build over one, is always
terminal (§3.3).

## 3. Place the build

### 3.1 Host code and configuration

1. Enable restart survival in both layers. They are separate settings in separate
   files:

   - The daemon's: set `carry_containment: true` in the module's entry for
     `thalamus-harness` in the daemon's `subc.jsonc`. The daemon has to read the changed
     file (a rescan is enough; it needs no restart), and the setting then applies from
     the module's next start.
   - The module's own: `carry_containment` in the module's user settings file,
     `<config home>/cortexkit/thalamus-harness.jsonc` ([module
     surface](module-surface.md#user-settings)). It defaults to `true`, so it is on
     unless that file sets it to `false`; a settings file the module wrote when it
     converted a legacy combined configuration says `false` unless that configuration
     set it. Where the daemon offers its config gate, the module runs on the settings the
     daemon delivers, so on a computer with an approval stamp a change to the file
     applies only once it is approved on the approving device (see the same section). The module reads the setting at start: the
     restart that places a build keeps the hosts only if the running module started
     with it on, which its `health.check` shows as `metrics.carry_containment: true`
     (§4).

   Never put `carry_containment` in the deployment file (`config.json` in the module
   data folder, or the file `THALAMUS_HARNESS_CONFIG` names): a format-2 deployment file
   holds only what is installed, and the module refuses a file with any other key and
   doesn't start. Never enable the module's setting alone: it would leave hosts for the
   daemon to stop while their turns are still recorded as running.
2. No separate Thalamus plugin placement is required. If you want to override a
   bundled plugin, place the override beside what the running module uses, never
   over it: a running OpenCode 2 server reloads its plugin when the files change.

   - The OpenCode 2 plugin: a new folder, named in `opencode2.plugin` of the deployment
     file the staged build will start with.
   - The extension for hosted Pi processes: `pi-extension/thalamus/` as `<module data folder>/pi-extension-<first
     nine hex digits of the commit>/`. It must contain both `index.ts` and `catalog.ts`.
   - In `pi.plugins`, list the absolute paths to the installed Pi sign-in packages, in
     the order they should load after Thalamus. For each sign-in release listed in
     `opencode2.hosts.plugins`, use its sibling `@cortexkit/pi-<name>` package when
     present. Use `[]` if none is installed; omission opts into the legacy Anthropic
     lookup in the user's Pi settings. A binary older than `pi.plugins` rejects the
     key, so restore its matching deployment file when rolling back to that binary.
     After stopping the new Pi processes and before starting that older build, remove
     Antigravity's non-secret `google` placeholder (`{"type":"api_key", "key":"antigravity-vault-custody"}`)
     from `<module data folder>/pi-sessions-agent/auth.json` if present. The old build
     accepts only the `anthropic` placeholder there.
   - For a Claude Code override, stage `claude-code-plugin/thalamus/` and name its
     absolute path in `claude_code.plugin`. Claude Code loads its plugin at process
     launch; the held-host compatibility check does not cover it.

   If a named OpenCode 2 or Claude Code folder does not exist, the module uses the
   bundled plugin and names the missing folder in health.

   OpenCode 2 and Pi load their plugin or extension directly when no loader is
   configured. With a loader configured (`opencode2.loader` for OpenCode 2,
   `pi.hosted_heads.loader` for the Pi heads), the host loads the loader folder's
   `index.ts` instead, and the loader loads the plugin the module selects. If you
   stage an override, give each version its own folder. Leave the loader folder as it is,
   since a change to its content replaces the hosts that load it (§2.2).

For held hosts, the build compares the content of Thalamus's own plugin or extension,
not its folder path. Pi's sign-in package paths, order and contents are launch inputs:
changing them replaces the process rather than switching an extension version in place.
The deployment file itself is put in place with the binary (§3.2, §3.3): the running
module read its own at start.

### 3.2 When §2.2 answers `restart`

1. Put the deployment file §2.2 judged in place, and copy the staged binary to
   `<placed binary>`. For a macOS app, place the whole app and replace the link at
   `<placed binary>` to point into it; do not copy the executable over the link.
2. Have the daemon restart the module. The hosts stay up, and the new instance adopts
   them, only while both settings say the daemon carries the module's containment
   across a restart (§3.1): `carry_containment: true` in the daemon's module entry in
   `subc.jsonc`, and the module's own `carry_containment` setting, as the running module
   read it at its start. With either off, a restart stops the hosts as any other stop
   does.

When the control connection ends on that restart, the outgoing module checks that the
instance the daemon starts next can take over every kept host. The check comes out of
the stop budget, the 20 seconds the module has from the end of the control connection
to seal its runs and stop or leave its hosts, not out of the drain notice's deadline: it
gets at most 10 seconds, and never more than half of what is left of that budget. It
takes one of two paths:

- If `<placed binary>` is the image the outgoing module runs (the same file, or a file
  with the same content), the next instance is this build, and the module checks
  locally, without running any command: it keeps the hosts unless one of them speaks a
  holder, keeper or plugin protocol this build doesn't serve. A host whose loaded folder
  or launch settings changed is kept for the next start to replace or drain, as §2.2
  describes.
- Otherwise it runs `<placed binary> stage-compatibility --holders <module data
  folder>/holders --data <module data folder>`, the same question as §2.2, with its own
  environment (so the same `THALAMUS_HARNESS_CONFIG`, if one is set) and the user
  settings file as it is on disk. It keeps the hosts only if that build answers
  `restart`.

A different answer, an error, a build without the command, or no answer within the
bound stops every host instead, ending its runs `interrupted`/`runner_shutdown`, so a
build placed by mistake never starts beside hosts it can't serve. The module logs what
becomes of each kept host at the restart, one line per host. That is a safety net, not a
substitute for §2.2.

A module that keeps running across the copy still launches hosts from its own build:
on Linux it re-executes its running image, and elsewhere it pinned its executable in
`host-supervisor/` at start.

### 3.3 When §2.2 answers `terminal`, or the build is from before kept hosts

A terminal placement ends every turn in flight, so it waits for them first, and the new
build starts with no host left from the old one:

1. Wait until no run is active, at most two minutes: the module's health metrics report
   `placement_live_runs`, which must be `0`. Past the bound, go on: the stop below seals
   the runs it ends.
2. Stop the module with a terminal stop: disable it in the daemon, rather than restart
   it. A terminal stop ends every run and stops every host, and the daemon ends the
   module's whole containment, holders and hosts included.
3. Prove that nothing of the old module is left: each record in
   `<module data folder>/holders/*.json` names its holder, keeper and host by pid and
   start time, and none of those processes may still be running.
4. Place the build while the module is stopped: copy the staged binary to
   `<placed binary>` (or place the intact app and its link as in §3.2), with its
   configuration and any manually configured host code (§3.1). Don't restart the
   module in between.
5. Enable the module again. It starts fresh and launches new hosts.

## 4. Verify

- `<placed binary> --version` names the new commit.
- The daemon's `health.check` for the module answers `Ok`, or `Degraded` with a detail
  you expect (see [module surface](module-surface.md#5-health)). `store`, `lease` and
  `migration` must be ready.
- The module's log in `<data home>/cortexkit/thalamus-harness/logs/` records the start.
- Restart survival is enabled: the start log says `a restart keeps this module's hosts`
  with `carry_containment=true`, and `health.check` reports `metrics.carry_containment`
  as `true`. These report the module's setting; also check the daemon's setting from
  §3.1. A start with the module's setting off logs `a restart stops this module's hosts`
  with `carry_containment=false`.

Signing or otherwise rewriting a placed file changes its bytes, so compare `--version`
output, never file digests.

## 5. Roll back

A rollback is a placement of the rollback copy, with the same two checks:

1. The store: §2.1 must have passed for the deployment being undone. If a chain was
   migrated past the rollback copy's version anyway, the rollback copy refuses to open
   the store and serves no sessions from it. Migrations have no reverse, so recovering
   from that state means deploying a build that knows the store's versions.
2. The hosts: run §2.2 with the rollback copy in place of the staged build, and the
   configuration and host code it expects. Place it as §3.2 says only if it answers
   `restart`. If it answers `terminal`, or has no `stage-compatibility` command because
   it predates kept hosts, place it as §3.3 says: a terminal stop, no process of the
   old module left, the copy placed while the module is stopped, then a fresh start.
3. Verify as in §4, with the earlier commit in `--version`.

Once `opencode2.worker_server` has been on, the rollback floor is the first build
that knows the OpenCode 2 workers server, even if the setting is off again. An
older build relaunches a workers-server session empty on the original shared
OpenCode 2 server (the heads server) and lists its billing under that server's
store. If the setting has never been on, it does not raise the rollback floor.

### Spending limits and payer schema 2

Use this procedure to roll back to a build that knows only payer schema 1. It cannot
open the schema-2 `payer.db`.

1. While the current build is still running, cancel every run paused with reason
   `spend_limit`. Use `run.cancel` at `now`, or `session.stop_all`. Do not leave a
   spend-paused run for the older build. It could resume the stopped step without the
   spending checks.
2. Let pending hold releases drain. A run's end queues its hold in
   `harness_runner_budget_release` in the main store. The current build retries each
   release until the budget owner answers or the hold expires. Wait for this queue to
   empty, on a best-effort basis through hold expiry.
3. Stop the module with a terminal stop. Replace `<module data folder>/payer/payer.db`
   with the consistent schema-1 copy taken before placement. Keep the live payer
   store's `store.high-water` sidecar in place. On the next start, the restore check
   compares the copy with the sidecar. With the intact sidecar from a terminal stop,
   detected row loss gives the restored payer store a new incarnation. The repair also
   advances an existing `payer_record` SQLite sequence. A copy made before the first payer
   row has no sequence to advance; readers must key their cursor by incarnation and
   sequence. A copy with no loss keeps its incarnation.
4. Place and start the rollback build as above. **Payer rows written since the copy are
   lost.**

### Agent moves and backup backfill

On the first start of the move-enabled build, Thalamus writes each existing head's
history to a new Engram container named by its session reference. The backup producer
uses the existing 8 MiB per-pass budget, 1 GiB per-head and 2 GiB aggregate first-fill
windows, and resumes from its separate cursor after a restart. To estimate the time on
a computer, divide its history bytes by its observed sustained first-fill rate; those
windows limit bytes ahead of Engram, not bytes per second. Inspect `head backup
first-fill progress` for the covered offset and completion of each head.

Before reverting to a build without moves, finish or abort in-flight cuts (sealed move
snapshots) while both ends still serve `agent-data/v1`. Do not roll back a machine that
must continue hosting a moved head or reopening a released cut: a build without moves cannot resume these
cuts. Older snapshot decoders can also reject the `source` field, which identifies the
agent and the harness version that wrote the moved conversation. Rolling back an
ordinary, unmoved head does not convert its backup; the older build uses its hashed
container and cursor, and the new containers remain in Engram. Rolling forward resumes
the session-reference backfill at its own cursor. A store upgrading from before the
`thalamus_agent_data` migration namespace, which tracks the store schema for move
state, applies its existing version 1. The move-enabled build does not revise that chain.

A chat that switched its harness keeps the closing word of each earlier turn with the other
display facts of its imported messages. A build from before those words goes on with such a
chat after a rollback, but can refuse to move it to another computer. Move the chat after
rolling forward again.

### Rolling back sealed history to 0.1.4

Sealing uses the same store tables and archive format as 0.1.4. No store conversion is
needed for this change. Finish or abort any in-flight move carrying parts before rolling
back. 0.1.4 can open the store, but it does not carry parts to another computer.

With 0.1.4's defaults, a chat still serves the messages held by its current harness. A read
that seeks sealed messages is refused: the default reader does not accept `include_sealed`.
A reader that needs both to fill one page, such as Chat Views up to 0.1.4, then shows nothing.
It also will not let the chat change harness without the parts it needs. Keep the archive
and vault key when restoring a backup or rolling back. Rolling forward enables access to
sealed messages again.
The new build does not rewrite the old deployment section.

Before reverting to a build without `thalamus_import_deletion`, leave the current module
running until re-imports and releases of never-started imports finish, then retry the
check. Completed imports do not prevent rollback.

A same-computer harness switch is a separate cut, created by `harness_move.translate`,
not an `agent-data/v1` computer move. Abort an unconsumed translation with
`harness_move.abort`; do not prepare or abort it through `agent-data`. Scoped
`harness.host_start` commits the switch. Abort an unconsumed move to Pi before rolling back to
a build that can't move chats there: such a build doesn't find the move's record. After that, finish destination adoption and
first-view installation on a build that supports the translated head. The original source
is retained read-only until its owner releases it, and is not an abort route after commit.
A later computer move of the translated head carries a version 2 runner snapshot so a
receiver that cannot keep its translated numbering seed refuses the import.

When running `restore-agents`, `retention-apply`, or `harness-move` from a
terminal, leave the command running and have the person at the machine review
the Subconscious prompt. The prompt names the operation and its target. A
decline or unavailable prompt leaves that request undone. `restore-agents`
first asks about previewing the restore and, if there is data to rebuild, asks
again before writing. `retention-apply` asks separately for each batch. At Open
the daemon can approve translation and `scenario.copy` without prompting; at
Balanced and Locked they still prompt. At Locked the daemon refuses restore,
retention apply, terminal abort and destination reset without prompting. The
session-bound module routes for a chat's move do not need terminal confirmation.

### Saved fork bases

Before reverting to a build that does not remove saved fork bases, stop preparing and
asking Pi and Claude Code forks. Let in-flight asks settle and end the forks while the
current build is still running. Wait for retention to remove their private sidecars
(`.thalamus-fork_*.json` and its `.tmp` staging file beside a Pi journal, and
`fork_*.base-v1` in a Claude Code session folder). Verify removal without reading or
copying those files. Do not rely on the rollback build to delete them when the fork
records expire. On upgrade, the watcher scans recorded head folders in bounded batches
for orphan sidecars, including ones whose fork record already marks cleanup complete.

A Pi fork used by an older extension needs a fresh fork after upgrading: a used fork
cannot rebuild a missing base or use a saved model object from an older format.

Putting the rollback build at `<placed binary>` and restarting, without these checks,
is not a planned rollback: the store may be past what the copy can open, and what
happens to the hosts is left to the outgoing module's check when its control connection
ends (§3.2): the copy is another image, so the check runs the copy's
`stage-compatibility` within its bound, and stops every host when the copy can't answer
`restart` in time, has no such command, or answers anything else.

Placing an older `store.db` is a separate operation from rolling back a build; use
[`restore-install`](../crates/thalamus-harness-module/README.md#operator-placing-a-restored-store).
For an Engram capture, use `ck-thalamus-harness restore <folder>`, or
`restore-install --from-backup <restored-db>` for its store alone. The next start ends what
the copy still had open, so that nothing runs a second time, and completes the journaled removal of sessions with a frozen `backup: false`
policy before serving anything; any host copy still present is cleaned up after its log
reader permits it. For a local pre-deploy snapshot, use `--rollback-snapshot` instead:
those sessions are kept. A plain local snapshot copy-back also keeps them; opening an
older store never authorizes backup-policy removal. A store containing such sessions
cannot be placed with `restore-install` unless you specify one of the two flags.

A whole `restore` carries this computer's non-expired chats into the staged store. On
the first start the `kept` list in `restore-from-backup` distinguishes them from the
backup: their waiting sends and existing history numbers are not reset. Start with the
build that placed the restore before rolling the binary back. A build that ignores the
list treats those chats as restored, ending their open work without deleting the saved
messages. Builds that reject unknown marker fields cannot complete that first start;
start with the placing build, or undo the restore before rolling the binary back.

The policy and release marker on a session record require no migration. A rollback
binary ignores both fields: it can serve a released session again and won't expire a
head using the days policy. If the rollback binary rewrites a record, its older
serializer also drops the new fields. A deletion that already committed stays deleted
through the removals journal.

After a `--from-backup` restore has removed an excluded session, a pre-restore
snapshot needs a build that understands the `backup_restore_session` journal
records. An older build refuses to open that snapshot before serving anything;
it does not apply those records by session name and delete a later incarnation.

The placement command refuses while the module holds its store (`module-running`), and also while any
holder record names processes not proven gone (`hosts-may-be-alive`, exit `1`), even
if the module itself has stopped. An unreadable holder record, including one written
by a newer build, also refuses the restore and is named by file. The command checks
holders before taking the store lease and again after it takes the lease. Neither refusal
replaces the store; the second can leave the lease epoch advanced. Stop the module with
a terminal stop (`ck module stop thalamus-harness`), which ends its hosts, then run the restore again;
a restart-mode stop is not enough. There is no override: kept hosts may have runs and
messages newer than the restored store.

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
