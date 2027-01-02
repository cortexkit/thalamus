# Architecture

## What Thalamus is

Thalamus runs agent sessions inside coding harnesses that CortexKit does not own
(OpenCode 2, Pi, Claude Code and Antigravity), and serves them to the rest of CortexKit as an
llm-runner: the `llm-runner/v1` role defined by `cortexkit-role-llm-runner`. Core sends
a session its plan (system text, tools, model, compaction provider) and its turns; the
harness runs the model loop; Thalamus makes every model request follow the plan, runs
the plan's tools, and serves the session's history back. It applies Magic Context to
those sessions through the compaction contract defined by `cortexkit-role-compaction`.

Each host's own store supplies message bodies: OpenCode 2's database, Pi's journal,
Claude Code's session file or Antigravity's step journal. Thalamus indexes the messages and keeps the runner's own
state, including sends, runs, tool calls and compaction state. When Pi reports a message
before writing it to its journal, Thalamus holds that body until the journal has it.

`STRUCTURE.md` maps the folders and says where new code goes.

One binary, `ck-thalamus-harness` (crate `thalamus-harness-module`), runs as one
module, `thalamus-harness`, under the subconscious daemon (`ck-subc`), started as
`ck-thalamus-harness --subc <connection file>`. A host runs only when it is enabled in
the user settings and installed by the corresponding section of the deployment
`config.json`. Each session is served by the host its harness names:

| Harness | Hosts | Settings and deployment section |
|---|---|---|
| `opencode2` | OpenCode 2 sessions on the shared heads server by default, with a separate workers server when enabled. Each session stays on its recorded server. | `opencode2` |
| `pi` | One headless Pi process per session, on Unix and Windows. With `pi.hosted_heads` configured, the module starts listed heads at startup and can start other sessions on demand when `session.send` admits them. | `pi` |
| `claude-code` | Claude Code sessions on Linux, macOS and Windows (below). | `claude_code` |
| `antigravity` | One Antigravity agent process per session, driven over the Agent Client Protocol (ACP). On by default when the program is found on the computer. | `antigravity` |

The module has one daemon identity and data folder
(`<data home>/cortexkit/thalamus-harness/`), with stores and logs shared by every host. What
it declares to a session (its `role.describe`, ops and capability groups) follows the
session's harness.

## Parts

The host-neutral code is in the `thalamus-harness-runner` crate; hosts and process
wiring are in `crates/thalamus-harness-module/`. `src/` paths below are in one of the two.

- **Wire** (`src/wire.rs`, `src/wire/`): the daemon handshake and manifest, the frame loop,
  `health.check`, `events_get`, `diagnostics.findings`, the runner's routes, and the control connection's
  reconnect across an in-place daemon upgrade (`live-upgrade/v1`).
- **Runner** (`src/runner/`): the llm-runner role, shared by every host. It admits
  plans, records sessions, sends and runs, hands prompts to the host, indexes and reads
  history, serves subscriptions and expires sessions. It reaches hosts only through traits
  such as `runner::host::Host`.
- **Hosts**, each behind that trait. OpenCode 2 is `src/opencode2.rs`
  and `src/opencode2/`, over the `v2` client in `thalamus-harness-opencode`. Pi heads
  are `src/pi_head.rs`, `src/pi_head/` and `src/pi_hosted.rs`, over
  `thalamus-harness-pi`. Claude Code's process host, session-file reader, and the MCP
  (Model Context Protocol) server that serves the plan's tools are in `src/claude_code/`.
  Antigravity is `src/antigravity/`: its gateway renders the plan and compaction view into
  each model request and forwards it to Google's Cloud Code with the routed account, plan
  tools are served over MCP, and history is read from the agent's SQLite step journal. The
  agent takes a `/word` in a message for a command of its own, so the host puts a mark
  before each one, and the journal reader and the gateway take it off again
  (`prompt_text.rs`).
- **Plugin and extension**: code that runs inside the host process and renders model
  requests: `opencode2-plugin/thalamus/` and `pi-extension/thalamus/`. The hook asks the
  module when it needs a fresh plan. If the module has pre-authorized reuse and the held
  request can be joined, the hook renders locally and reports the step afterwards.
  Claude Code has no such hook, so its requests go through a
  gateway in the module instead, which renders them. `claude-code-plugin/thalamus/`
  strips the prompt material Claude Code adds to each request, answers a `/compact`
  carrying the module's marker with that marker alone (and refuses any other
  compaction), and applies the run's model and effort to its main-thread steps.
- **Vault relay** (`src/vault_relay.rs`, `src/vault_relay/`): gives the auth plugins
  inside a host the vault accounts they may use, through the module's own vault grant,
  over a socket only this user can open. A data folder whose path is too long for a
  socket gets one in a private folder with a short path. Each OpenCode server, hosted Pi and sign-in
  update check gets its own token, limited to the plugin families it loads. Adopted
  hosts keep their access across module restarts; once a host is proven gone, the relay
  revokes its token and closes its connections. If the relay cannot open, hosts start
  without relay access to the vault. The module retries opening the relay in the
  background; later launches get access, and health says that hosts started without the
  relay need another launch.
- **Agent streams and moves** (`src/agent_streams/`, `src/agent_data/`): back up every
  agent head's harness history to Engram's `session-door`, with its session reference
  as the container name. The internal `agent-data/v1` service lets Entorhinal move
  heads between computers. Engram seals the move at a byte offset and records the
  history's SHA-256 digest. The receiver verifies both, then spools the native history
  privately before rebuilding the journal or streaming an OpenCode 2 import. A stream
  holds OpenCode 2's messages, the bytes of Pi's or Claude Code's session file, or the
  rows of the database that Antigravity keeps a chat in, each table as the agent declares
  it. The host answers what those rows mean (`src/agent_streams/journal.rs`).
  `agent_streams.restore` remains the operator-only operation for rebuilding missing
  harness data. See [agent moves](docs/module-surface.md#agent-moves). Separately,
  a chat can switch harnesses on the same computer. The source freezes, closed messages
  stay in sealed history, and the destination imports only the messages still in use.
- **Compaction** (`src/neutral/`, `src/runner/compaction.rs`): the runner's side of the
  compaction contract.
- **Tool lane** (`src/head_tools.rs`, `src/native_tools.rs`): runs plan tool calls
  through the tool providers that serve them.
- **Delivery ledger** (`thalamus-harness::ledger`): a receipt for every message handed
  to a host. See the [delivery receipt contract](docs/delivery-receipt-contract.md).
- **Store**: a main SQLite store for runner state and a separate SQLite payer store.
  See the [data model](docs/data-model.md).

## What the module offers and uses

The module:

- serves the `llm-runner/v1` ops on session-bound management routes. The ops and
  capability groups differ by host; see [the llm-runner surface](docs/harness-llm-runner.md);
- declares `compaction-runner/v1` and serves each session's compaction provider
  `session.entries`, `session.apply_view` and `session.applied_view`;
- publishes session events and serves `events_get`; see
  [session events](docs/harness-session-events.md);
- declares a `routing/v1` runner entry and asks routing for an account
  (`route.account_for`). By default it reuses an eligible choice
  for the same provider and model for the life of the run;
- calls tool providers (`tool-provider/v1`) for the plan's catalogs and tool calls,
  step-transform providers for `pre_user`, `pre_tool` and `post_tool` hooks, and Fusiform (`catalog.get`,
  `catalog.status`) for whether a model keeps its prompt cache across effort changes
  and whether its provider checks earlier reasoning against everything sent before it,
  so that reasoning must be left out once that earlier part changes;
- serves operator operations that say which harnesses are available (`harness.status`) and
  install or remove private copies of Claude Code, Antigravity and OpenCode. A launch runs
  what `config.json` names, else the person's own copy, else the private one. OpenCode comes
  with its four sign-in plugins, as one installed version: each plugin has its own folder
  under `sign-ins/` with whole npm packages of itself and of what it loads. Another set of
  them is another installed version. A newer OpenCode comes with the version list, which
  says when it needs a newer CortexKit. A person's own OpenCode
  (`src/opencode2/installed/own.rs`) gets the plugins alone, and runs from a copy of its
  program, so that an update of theirs never touches a running chat. Nothing of it starts until somebody needs OpenCode here. Pi is only ever the
  person's own (`src/pi_program.rs`): its npm package is copied with the packages it needs,
  its plugins come from the list's `sign_ins` of `pi`, and it waits for a need in the same
  way. Which version is installed, and from where, comes from a signed list that the module
  fetches about once an hour from `models.cortexkit.io` (`src/harness_versions/`). The build
  carries the one key that may sign it. Once the computer has accepted the fleet's own
  signed list of keys, that list alone says who may sign, for good. Programs come only
  from their publishers' own places (Claude Code's, OpenCode's and CortexKit's npm
  packages, npm's `jsonc-parser`, `xdg-basedir`, `xxhash-wasm` and `zod`, and Google's
  releases of its
  agent) and are checked against the size and SHA-256 in the list before anything is
  unpacked.

Spending limits join routing, the runner and the Spending Tracker's `budget/v1` service.
Routing can attach a budget hold to a pay-per-use run, and the runner checks later main
steps before they go out. A denied step
[pauses the run](docs/harness-llm-runner.md#runs-paused-at-a-spending-limit) instead of
ending it. An allowance uses ordinary restart recovery, and the run's end releases the
hold. Claude Code's gateway makes the last check before forwarding. A matched held
step's payer row stores the hold's `admission_id` for spend matching.

For a Pi head, it also asks Prefrontal core for the head's plan when the head attaches
(`runner_head.attach`). Flags, configuration and health are in the
[module surface](docs/module-surface.md).

## One turn on OpenCode 2

The Linux staging script defaults to OpenCode 2.5.1. It also accepts 2.6.7 and 2.7.0.

1. **Send.** The session's owner calls `session.send` on a route bound to the session.
   The session is named by its `session_ref`, derived from the module id, the harness
   and the session id in the route binding, which can differ from the host's native id.
   The first send admits it: the runner checks the plan,
   fetches each tool item's catalog (`tool.catalog`) and the system text from the
   providers the plan names, under the route's scope, checks the step-transform
   declarations, and freezes the result in the session record. A later send carries
   the same plan or none; a plan change goes through `session.refresh`.
2. **Handoff.** The runner runs the plan's `pre_user` hooks, records the send, its run
   and a ledger delivery, and the host posts the prompt to the session's server
   (`POST /api/session/{id}/prompt`) under a message id the module chose and recorded
   first. The server starts the first time a session needs it. OpenCode runs the model
   loop.
3. **Model request.** When the plugin's `context` hook needs a fresh plan, it asks the
   module via `POST /oc2/surface` on the holder's loopback listener, with a token the
   holder passed on an inherited pipe. The module answers
   from its in-memory copy of the session's window, which the driver keeps current from
   OpenCode's event stream, so a step makes no request to the server. It answers the
   session's system text and tools from the frozen plan and, when the plan names a
   compaction provider, the render plan from the applied view. The plugin replaces the request's
   system text and tools, renders its messages from the render plan, and lets OpenCode
   send it. If the module has pre-authorized reuse and the held request can be joined,
   the hook renders locally and reports the step afterwards. If a fresh answer is
   needed and the module can't provide it, the request is refused.
4. **Tools.** The server's built-in tools are removed. The module supplies the plan's
   tools and adds `submit_result` for a structured-output run in `submit_tool` mode.
   A plan tool call goes to the module (`/oc2/tools/execute`, then
   `/oc2/tools/wait` while it is pending), which runs it through the provider that
   serves the tool, under the session's scope. Provider routes open on demand for
   tool calls and late-results reads. Background-command notices arrive as ordinary
   `session.send` calls; tool-route pushes are drained and dropped, with one warning
   per route. A handed-back call's result reaches its session through the late-results
   feed as a provider notice, keyed by the call so retries do not repeat delivery.
5. **Stored messages.** OpenCode stores every message in its own database. The module's
   driver follows the server's event stream, reads what is new from that database, and
   records each finished message's id, number and digests, not its body. A delivery's
   receipt lands when its message appears.
6. **Reads.** `session.read`, `session.history` and `session.head` page through the
   runner's index and read each body from OpenCode's database, checking it against the
   digest taken when the message arrived. The server is one process that runs the turns of
   all its chats, so it is asked only for what the database doesn't hold as it was taken
   in. Bodies read lately are kept in memory for repeat reads. A body that no longer
   matches is refused, never served in its place.

A **fork** answers a side question against the request that was a head's newest when
the fork was prepared, in an empty child session of the head that shares its prompt
cache. The fork's request starts with that request as the plugin kept it (the same
objects, so the same bytes) and the head's finished answer, and the question follows.
The module only says when the fork was prepared; the plugin keeps each session's last
few requests with the time they went out and picks the one. What the head sends
afterwards never moves the base, and a base once taken is written to the server's state
folder, so the fork keeps it when the server is replaced. The plugin keeps requests only
in memory, and OpenCode unloads a session folder's plugins after an idle hour, so a head
it keeps no request of (idle that long, or not run since the server was replaced) has
its base rendered in full from its stored messages and the plan its last request went
out under, as that head's own next request is. Tools are refused unless `fork_tools` is
enabled and the ask allows read-only head tools, and nothing is written to the head.
For Claude Code and Antigravity the module's own gateway keeps the last few requests and
sends the fork's request itself, without an agent process.

## A Pi head

A Pi head runs the same runner with a different host:

- **Versions.** Pi 1.6.0 and every later 1.x runs, named by `config.json` or found as the
  person's own (`src/harness_versions/pi.rs`, and the same rule in the extension). The
  tested ones are listed in `pi-extension/thalamus/test/pi-versions.ts`; all write version 3
  session journals.
  Network session moves still require matching Pi releases with proven move support.
- **Start.** `ck-thalamus-harness pi-head add` lists a head. The module starts each
  listed head headless, as `pi --mode rpc` on its session file with the Thalamus
  extension loaded, under a holder (`<data>/holders/pi-<name>.json`) that alone holds
  Pi's stdin and stdout. A later module instance adopts the holder rather than starting
  a second Pi; a holder that doesn't answer leaves the head Unknown (named on health,
  asked again). The module starts Pi again once its holder reports Pi's end and the old
  holder, keeper and Pi are proven gone, unless the head's chat was released: then the head
  stays stopped until its owner adopts the chat again. On Windows the keeper starts `node.exe`
  with Pi's npm CLI entry and keeps the process tree in a Job Object, using the
  same holder and keeper code as OpenCode 2.
- **Attach.** The extension opens the session through its holder (`POST /pi/open`)
  with Pi's session file, folder, version and model. For a listed head the module asks
  Prefrontal Core for the head's plan, admits and freezes it, and answers with a
  session-scoped token.
- **On demand.** With `pi.hosted_heads` configured, a send to a new session starts a
  separate Pi under its holder with the tools and system text admitted for the send,
  not a plan fetched from Prefrontal Core on attach. The module waits for Pi to report its
  installed tools, then hands over the prompt. Pi writes the session journal under
  `<data>/pi-sessions/`; after an idle stop, the next send starts Pi on that same file.
  A Pi session's compaction Setup names another hosted harness for summarizers when
  available (OpenCode 2 first, then by name), or Pi itself in a Pi-only deployment.
- **Sends.** The owner sends turns with `session.send`. The module gives each message
  to Pi over Pi's RPC (`prompt` starts a turn, `steer` joins the running one), one at a
  time, and the delivery lands when Pi's journal holds it.
- **Control.** The module drives each hosted Pi over Pi's RPC, carried by its holder:
  Pi's records come in as the holder's events, and each command goes out as one `mutate`
  line whose id carries the module instance's generation. It reads run state
  (`get_state`), stops a turn (`clear_queue`, then `abort`), and sets a run's model
  (`set_model`, `set_thinking_level`). A listed head that hasn't attached within 30 s
  of launch is stopped through its holder (stdin closed first) and started again. An
  on-demand Pi has 60 s from launch to attach and report its installed tools; on timeout
  the module stops it and refuses the send. A refused attach can stop only the matching
  on-demand launch, not a listed head. An attach names the Pi's launch token, checked
  by its hash, which the holder's record keeps; before the
  module has adopted the holder it is answered `503 recovering`. The extension attaches in
  the background, each attempt bounded at 25 s, and waits out an outage on its holder's
  link for up to 5 minutes; an attach that fails for good (refused, or still unanswered
  then) shuts its Pi down, since the module may have bound it.
- **Model request.** When the extension's `context` hook needs a fresh plan, it asks
  the module (`POST /pi/step`). The module reads the session's journal before it answers,
  so the plan covers everything Pi wrote before the request. The hook renders the messages
  from Pi's own entries and returns them to Pi. If the module has pre-authorized reuse
  and the held request can be joined, the hook renders locally and reports the step
  afterwards. If a fresh answer is needed and the module can't provide it, the request
  is refused.
- **History.** Pi writes its session journal. The module reads it without writing to
  it: when a step asks for a fresh plan, when the extension says a turn ended
  (`POST /pi/wrote`, which names no entry), when Pi's run state changes, and at attach.
  Ordinary catch-up takes new entries after the last cursor in bounded store writes.
  The first read after attach rechecks the newest stored entries. When the journal
  changes an entry the module already holds (Pi's `context_edit`, written to hide a
  reply whose stream failed, say) or its active path moves to another branch, the stored history is cut
  back in place to the last entry both agree on, which can require reading older
  entries. The journal's entries after that point are stored again. A journal that shares
  no entry with the stored history is refused,
  never used to replace it. The extension sends live text deltas separately; journal
  intake reads entries from the file rather than from the extension's turn-end notice.
- **Tools and bodies.** Plan tools run in the module (`/pi/tools/execute`). The module
  keeps each entry's id, number and digest, and reads its body back from the journal.

## A Claude Code session

- **Process.** Each session runs as its own headless `claude -p`, with a private config
  folder and no user or project settings (`--setting-sources ""`). Machine-managed
  policy still applies; the module [checks it before launch](docs/claude-code-gateway-upstreams.md#managed-policy).
  A process starts when a turn needs it, with `--session-id` until its session file
  exists and with `--resume` after that. On Windows, the module owns the process and its
  descendants in a Job Object; closing the job ends them even if the module exits.
- **Model requests.** Claude Code sends every request to a loopback gateway in the
  module (`ANTHROPIC_BASE_URL`). The gateway renames the plan's tools to their plain
  names, takes the account routing chose for the run from the vault, and forwards the
  request to that account's upstream: Anthropic itself for a subscription, or the
  company gateway serving Anthropic that the account names (see
  [Claude Code gateway upstreams](docs/claude-code-gateway-upstreams.md)).
  A provider HTTP 400 the gateway recognizes as a length refusal (or as a media
  refusal when media limits are enabled) goes upstream only once per run. Further
  main-thread attempts in that run get the same status and body from the gateway,
  without another billing record. Forks and new runs are not answered from that refusal.
  Claude Code can still make its two feature repairs for an unrecognized 400. The host
  disables Claude Code's extra passes that retry without deferred tools or earlier thinking.
- **Tools.** The plan's tools are served by an MCP (Model Context Protocol) server in the
  module, through the same tool lane as the other hosts. Claude Code's built-in tools
  are off (`--tools ""`). The MCP server also serves `submit_result` for a
  structured-output run in `submit_tool` mode. Disallowed calls are refused without
  a permission prompt.
- **History.** Claude Code's session file, including its request journal, is the
  history the runner reads; the module keeps no copy of it.
- **Compaction.** Claude Code's own compaction never runs by itself
  (`DISABLE_AUTO_COMPACT=1`). On a session whose plan names a compaction provider, the
  gateway renders every main-thread request from the session's compaction view: each
  message is found as its entry by Claude Code's content hash (the newest ones waited
  for up to 2 s), the plan is rendered over them, and the gateway places its own cache
  markers on the messages. At a view's cut the host writes `/compact <marker>` on stdin;
  the module's Claude Code plugin (`claude-code-plugin/thalamus`) answers the command's
  compaction hook with the marker alone, so Claude Code
  stores a boundary and the marker with no model call, and its next request starts from
  them. The gateway takes the marker and the three records Claude Code merges after it
  out of that request and puts back, from the session file, the messages the view still
  keeps, so a request after a marker is byte for byte the one without it, apart from
  the short hash at the end of the billing line Claude Code writes in its first system
  block, which Claude Code changes on its own. If the gateway can't place a message or
  read a marker, it refuses the step with HTTP 400. Claude Code can resend the
  request despite `x-should-retry: false`. If every attempt is refused, nothing reaches
  the model and the run ends `compaction_unavailable`. A session whose plan names no
  provider is forwarded as before.
- **Release and rollback.** New deployments use Claude Code 2.1.358, with 2.1.357
  kept for rollback. An older rollback from 2.1.335 to 2.1.332 can rewrite the cached
  conversation prefix once. An agent-data move exports the session journal with the
  version that wrote it. A destination can import a Claude Code 2.1.332, 2.1.335,
  2.1.336, 2.1.337, 2.1.341, 2.1.346, 2.1.347, 2.1.348, 2.1.349, 2.1.350,
  2.1.351, 2.1.352, 2.1.353, 2.1.354, 2.1.355, 2.1.356, 2.1.357 or 2.1.358
  journal only if it runs that exact release.
- **Keep-warm.** When a session's cache request asks for warming, the gateway keeps its
  prompt cache alive between turns, as anthropic-auth does on the other hosts. It
  resends the last real request with no answer requested, on the same account, before the
  cache would expire. It saves that request in the session's folder, so warming survives
  a module restart (see [session cache policy](docs/harness-llm-runner.md#session-cache-policy-cache_policy)).
  A run asking `keep_warm: tool_waits` is warmed only while it is in progress between
  model requests (waiting on a tool call or for an account for its next request), and
  warming stops once the run ends.
- **Billing.** Each session's folder is listed for Astrocyte in `claude-code/roots.json`
  before Claude Code first starts, and a finished session's folder is deleted only after
  Astrocyte has read it.

## Compaction

Across all three hosts, a view's tool-result `output` and `attachments` replacements
are one edit of the stored result, in either order: replaced output occupies the first
text item's place (the front if none) and removes the other text items, while an
attachment edit keeps only the listed stored ids; an unedited field stays as stored,
so output alone keeps every attachment in its stored position.
Unknown attachment ids are refused, and each applied view retains its host's original
render epoch across restarts, so these rules reach only newly applied views and never
change the bytes of a request already sent under an older view; an epoch newer than a
host knows uses that host's newest rules, so a rollback or an older host process does
not stop the session.

Magic Context is the compaction provider a plan names in its `compaction_item`. For
each such session the runner:

- sends **Setup** when it starts serving the session, including when a plan change
  gives a session already under way its provider, and again at the session's first step
  after every module start: the model and its limits, the route's rules, the newest
  entry, the applied view and the most one page of a read holds (512 entries, 1 MiB),
  with no content. An OpenCode 2 or Claude Code session names no `child_harness`:
  the provider's child sessions (its summarizers) run on the session's own harness.
  Pi's summarizers run off the Pi host when they can: its Setup names another hosted
  harness that can start sessions, OpenCode 2 first, then any other in name order, or
  else Pi itself when Pi can start sessions (`pi.hosted_heads` configured). Antigravity's
  do the same, because each of its sessions is an agent process of its own. If
  no harness can, Setup names none and the runner logs a warning without refusing the
  session;
- sends a **notice** after each durable change to the transcript, one at a time, with
  the entries written or changed since the last one. The first notice after a Setup
  carries only what is newer than the entry Setup named or changed since: the provider
  reads the rest itself, a page at a time;
- marks every Setup, notice and ride, for a provider that declares it, with a statement
  **epoch** and **stamp**. Each Setup mints a new epoch, kept in memory only, and the
  statements after it carry that epoch with a stamp that only rises. The provider drops
  a statement from an earlier epoch, such as one built before a restart or a store
  restore, and among the rest takes the runner's state from the highest stamp;
- asks the provider for a new view before a model request that would rewrite the
  prompt cache anyway (a **ride**), and waits up to a deadline for it. The runner's own
  size estimate does not trigger an `over_limit` ride or refuse a request. A provider's
  length refusal or Claude Code's own context guard ends the run `error`
  (`context_overflow`) and triggers a ride with the request's token count if the refusal
  supplied one. The next run rides again if that ride brought no view;
- checks each **view** the provider hands over (`session.apply_view`) with the same view
  library the provider uses (`cortexkit-compaction-view`, its view-aware `plan_view`),
  and applies it at the next step boundary. A new view that no longer fits by then is
  dropped, and the applied one is kept. An applied view that stops fitting (a revert
  removed what it names) is dropped too. Either way the provider is told
  (`view_refused`). `session.applied_view` reads the applied view back with
  `applied_by`, the module that handed it over;
- on a session moved here from another host, takes only views that cut through the
  move's own cut or a later message (rule MV7): the moved history is numbered by
  position, and the messages after the move's cut from above the checkpoint the provider
  gave at the move, so an earlier cut would number them a second way. A view with no
  cut, or with an earlier one, is refused when it is handed over, when a ride brings it
  and at each step boundary, and the view in force stays;
- renders every model request from the applied view. A view that says
  `new_signed: "strip"` may leave out signed reasoning its edits invalidate in replies
  newer than its `built_through` message (a reply that landed mid tool loop after the
  provider built it); every other view renders from its edits alone;
- has the host write its own compaction **marker** where an applied view cuts history:
  OpenCode 2 through its compact operation, with the plugin's `compaction` hook taking
  the summary from the module, Pi through a `compaction` entry the extension appends,
  and Claude Code through a `/compact <marker>` line on stdin, which the module's Claude
  Code plugin answers with the marker as the whole compaction, without a model call. The
  hosts' own automatic compaction is switched off. A host may write the marker long
  after it was asked for (OpenCode 2 waits until the session's turn is over), so the
  module hands it over only while the applied view still cuts where it was asked for;
  otherwise it refuses that compaction and asks for a marker at the cut applied by then.
  No marker is asked for at a cut before a moved session's own.

Contract entries are mapped from the host's messages whenever they are needed, never
stored. A step whose plan names a compaction provider never sends a history no view
manages: such a turn ends `compaction_unavailable` before any model call when

- the provider doesn't manage the session: its Setup was refused or went unanswered, and
  no view is applied;
- no view is applied and the session moved here from another host, or its host wrote a
  compaction marker: the moved history is the old host's whole session, and a host
  past its marker loads only the messages after it. The provider is told why its view
  was dropped, and the next step that brings a view goes out.

Otherwise, once Setup answers `ready`, a session with no view yet renders its history
unreduced until the provider's first view applies.

## Storage and rollback

The module opens its main SQLite store at the path the daemon gives in `HELLO_ACK`,
through `cortexkit-store` under the daemon's single-writer lease. The separate payer
store records who paid for each model request.
The main store has one migration chain for the runner schema, one for the delivery ledger and
one for the restore high-water state. Each group of tables or indexes that came later has a
chain of its own, which an older build ignores; the
[data model](docs/data-model.md#2-migration-chains) lists them all.
`--migration-chains` prints them, and a test requires a fresh store to record exactly
those chains. In-place upgrades require all versions from the last build before the squash.
Migrations only go forward, and a migration that has shipped is never edited: a test starts a
store from the committed schema of an earlier build, one of them the first public version, and
requires the same schema a fresh store gets.

When the runner cuts a tool result for the model (llm-runner §11.3.1), it records
the two omitted counts. These are runner-owned metadata, kept apart from the provider's
JSON, in `harness_runner_tool_result` under the call's durable key. They are written in
the same transaction that applies the call's first answer. Display rows serve them as
`ToolResultPart.cut`. If a call and its result share a part, the call key identifies
the result. Otherwise the host identifies the result's message and part at intake,
or reserves that location at dispatch and checks the stored response on read.
Neither path scans history. See [tool-result cut facts](docs/data-model.md#stored-data).

Before a build is placed, `probes/rollback_floor_check.py` compares the chains it
reports with the live store and refuses a build that the rollback build could not
follow. Deletions that must outlive a restore go through a removals journal beside the
store, and `store.high-water` detects an older copy put back in place. Details are in
the [data model](docs/data-model.md) and [deploy and roll back](docs/deploy-and-rollback.md).

## Lifecycle

- **Start.** Handshake with the daemon and read the deployment file and the user
  settings: through the daemon's config gate when it offers one (a stamped computer with
  no approved settings starts on the built-in defaults with `Degraded` health, and one whose
  approved settings hold something that this version doesn't know leaves only that out),
  otherwise from the user settings file. With valid settings, read the hosts' keys from the vault, open the store (replaying
  the removals journal, checking high-water, then opening the ledger); pin the executable
  for host launches; write the backup catalog; open the runner, session events, routing and compaction
  (sessions a restore affected start a new history line, so no cursor or number handed
  out before the restore is used again); set up the sealed-history archive and open the vault
  relay. One background worker copies closed messages into the archive. It pauses for the
  vault key or when the archive disk has less than 5 GiB free. Start the enabled,
  installed hosts: the Pi attach endpoint, after registering every hosted Pi head an
  earlier instance left under its holder as recovering (its attach waits, `503 recovering`,
  until its holder is adopted), then OpenCode 2, whose server is adopted from its holder
  when one was left, then Claude Code's MCP server and gateway. An OpenCode 2 server that
  has to be started anew starts in the background: only its own chats wait for it, and they
  take up none of the places for recovering chats meanwhile. An OpenCode 2 server
  found ended (a stop that ended the hosts, a crash, a lost holder) has its end recorded
  beside its holder record first (`holders/opencode2.ending` for heads or
  `holders/opencode2-workers.ending` for workers, since the next server's holder
  replaces that record), and its runs end only through the next server, launched
  once the ended holder is proven gone (or adopted, when an instance died between the
  launch and the ending), before that server is handed to anything else: each prompt the
  ended server was handed and never stored is withdrawn from its session's inbox, where
  the next server would otherwise run it later as a run no send owns, and handed over
  again, once, in order (a steer whose turn ended starts a run of its own); only a
  delivery the next server can't prove it never stored keeps an unknown outcome. An ending recorded for a
  holder not proven gone ends nothing, and leaves the server Unknown. Only then does the
  restart sweep mark every in-flight delivery `outcome_unknown`, except one handed to a
  host a holder kept, which settles from that host. Start the agent streams producer and
  serve the restore operation. If the `store.high-water` check found an older or replaced
  store, the producer checks its cursors against Engram before admitting bytes. An
  unavailable door delays only the producer, not runner requests. Recovery runs in the
  background, and a session on a held host resumes on it, never launched again. A holder
  that doesn't answer within 10 s leaves its host Unknown: named degraded on health,
  never signalled, no second host, and asked again every 30 s. If Claude Code's
  servers can't start, only Claude Code sessions are refused.
- **A start that can't go on** (`wire/start_hold.rs`): settings that are invalid or can't
  be fetched, a vault that hasn't answered for 3 s or refuses a key, a store that doesn't
  open, or a file error while the runner opens. The process stays up, because the daemon
  restarts a module that ends only a few times. Health is `Degraded` with a sentence that
  names the cause, and a runner request is refused at once as `transient` with the same
  sentence. The failed step is tried again every 30 s, and within a second or so of a
  change to a settings file; the vault is asked all the time. An error after the hosts
  have started still ends the process, with the reason in the module's log.
- **Hosts.** A host disabled since the last start is stopped through its holder if
  it was carried across the restart. What waited in the chats of a harness that the person
  switched off ends and names the switch.
   When changed launch settings require a replacement, the carried host drains its current
   turns first. Other launch changes can wait until the next launch. If the vault relay
   starts, a host whose per-launch grant cannot be restored also drains and is replaced,
   with no relay access while it drains. If the relay could not start, a missing grant
   alone does not trigger replacement. Placement checks report launches with no grant
   marker; startup also verifies the saved grant in Claustrum.
  Each OpenCode 2 server has its own holder (`opencode2` for heads and
  `opencode2-workers` for workers). The module reaches a server only through its
  holder's host-call listener and never learns the server's address or password. A
  later module instance can adopt the holder. The heads server starts when a session
  needs it or when startup finds recorded live sessions. The workers server starts
  on demand and stops after two idle minutes, keeping its session store. An unexpected
  exit ends only the runs of that server. An agent's chat on Claude Code or Antigravity
  has a process of its own, which the runner stops after 30 idle minutes
  (`Host::stops_idle_heads_after`). When more stand idle than one for every 2 GiB of
  installed memory, the ones idle the longest go sooner, down to one minute
  (`runner/idle_processes.rs`). The next message starts the process again; reads don't,
  and keeping the provider's cache warm goes on without it. A server that has answered no
  liveness probe for 120 s (at least 8 in a row) is kept and named degraded on health,
  because stopping it ends every session's turn in flight; the operator's remedy is to
  disable the module and enable it again. A hosted Pi that exits is started again after
  one second; while starts keep failing or ending within a minute, the wait doubles, to
  at most a minute. A run on a host a holder keeps ends only from that host's evidence:
  its turn's end, its holder's `exit` notice (`host_exited`, `keeper_lost`, or
  `runner_shutdown` for a stop this module sent), the holder lost with the host proven
  gone (`holder_lost`), or a start that finds every process the holder recorded gone
  (`host_gone_at_start`). If a held Pi's stdin fails partway through a command, the
  module stops it through its holder and ends its runs with `host_stdin_broken`. When a
  person stops a run while the model is writing, the unfinished reply is left out of the
  session on every harness: only its usage is counted, and neither a read
  nor a later request has it (`runner/stopped_reply.rs`).
  Neither the delivery reconcile deadline (an unsettled delivery
  given up after 120 s) nor the idle backstop (a run ended after its idle host stored
  nothing new for five minutes) ends one: a held host that goes quiet on a run keeps it
  open and is named on health. A prompt handed to a held host before a module restart is
  the exception (llm-runner §14.4 R5): the evidence about it is gathered only until the
  first complete read after reattach, and at most 120 s after reattach. The runner checks
  its own rows, the host's stored messages, and prompts held to run later. That includes
  OpenCode 2's inbox and Pi's steers (prompts sent to a running turn) that Pi still has
  queued or the module is replaying to Pi. A read that
  neither shows the prompt nor proves the host never took it settles the send
  `outcome_unknown` then: it is never handed again, its pending run ends `interrupted`
  (`outcome_unknown`), and the sends queued behind it go ahead. A landing the host shows
  later appears in the transcript only; the send's receipt stays unknown. A held Pi that
  doesn't know the session yet starts the 120 s once it is read again.
- **Retention.** An idle session expires at its last activity plus its retention or its
  retention policy, or when its owner releases it (`session.release`). The removal is
  journaled before its rows are erased. A restore from the backup (`restore`, or
  `restore-install --from-backup`) also marks for removal, at the next start, every
  restored session whose policy says `backup: false`. That start also ends every message,
  run and call the copy still had open (`runner::from_backup`).
  The harness's own copy of a finished session (its rows on the OpenCode 2 server, its
  Claude Code folder, or a send-started Pi session's folder) normally waits for Astrocyte
  to read it for billing. If the daemon's watched module catalog confirms Astrocyte is
  not installed, those copies and the finished session's payer rows are erased at their
  usual retention times without waiting for a reader. An unreadable catalog or an
  installed but silent Astrocyte does not waive the wait. If Astrocyte is installed later,
  cleanup that has not happened yet waits for it again. A head is kept until it is
  released or given a bounded policy. A released head's
  Engram history is discarded only when Entorhinal confirms retirement (`deleted`)
  twice at least a minute apart. The runner stops that head's stream producer first;
  releasing a merged head leaves its history in Engram.
- **Daemon upgrade.** On Linux and macOS the module declares `live-upgrade/v1`. When the
  daemon announces an in-place upgrade, the module reconnects its control connection
  with its resume token and keeps its hosts and sessions; it restarts instead if its
  settings changed. Daemon-routed calls cut off by the gap are held and recovered as at
  a restart (`runner/daemon_upgrade.rs`).
- **Stop.** Before a `restart`, the daemon goes on serving the module until the turns of Claude
  Code and Antigravity have finished the step they are in and their next model request is held
  in the gateway (`runner/restart_pause.rs`, `accepting-drain/v1`). OpenCode 2 and Pi go on
  working.
  The stop itself: stop the agent streams producer before closing the store. The daemon's drain
  notice says why the module stops. On a `restart`, the user setting `carry_containment`
  allows the module to keep its held hosts for the next instance. The daemon must also
  be configured to keep the containment, and the next build must be able to adopt every
  held host. When those conditions hold, the active runs of Claude Code and Antigravity
  are sealed as cut and their programs stopped, neither waiting for the other's; every
  other session's runs stay open, and the OpenCode 2 servers
  and the hosted Pi heads are let go to their holders for the next instance to adopt
  with their turns in flight. A restart that cannot keep its hosts, or any other stop,
  ends the hosts: the Pi heads are closed to new runs and dispatch, every active run is
  sealed as cut (the seal takes at most 5 s), and only then is each host stopped, for a
  held host through a stop its holder accepts only from the newest module instance; a
  run the seal didn't reach is sealed at the next start, from the holder's record of
  that stop. A run sealed as cut, here or when its host ends under it, keeps its run id
  and shows as waiting on the runner (`restart`); the next instance replays its cut
   step from the stored records, without the half-written reply. It ends `interrupted`
   instead when the host never recorded a result for a dispatched tool call, when the
   same step is cut a third time (`restart_loop`) or after a wait of 14 days, or an hour in a session that isn't a person's chat (`restart_expired`), and
  `cancelled` when its owner had asked to cancel it. Either way the module gives the
  stop at most 20 s from the end of the control connection, whatever deadline the notice
  named (that deadline bounds the daemon's wait in that phase of the drain); then the
  ledger is swept again (as at a start for a stop that keeps the hosts, every in-flight
  delivery otherwise) and high-water closed. A daemon shutdown or any other terminal end
  kills the whole containment, holders and hosts included, even when the module itself
  is gone. This module declares `drain-daemon-shutdown/v2` and keeps v1 for older
  daemons. On an accepting `daemon_shutdown` notice, the daemon keeps provider routes
  open for up to 20 s. The module refuses new plan tool calls as not run, lets running
   calls finish, and gives providers their full hand-back window for eligible calls
   that are still running. A hand-back records the interim answer and takes the real
   result from the late-results feed. At the end of settlement the module answers
   remaining keyed calls with `outcome_unknown`, so the host can journal that result
   before the cut and resume without re-dispatching the call. It waits up to 2 s for
   these journal entries, then sends `module.drain_ready` on channel 0, keeping 6 s
   of the notice for teardown. A v1 notice has only the ordinary drain window and no
   readiness exchange; the module tries to finish or hand back calls within that window.
  A cut run resumes only if the host's own history contains the result of every dispatched
  call. A result stored by the runner but not recorded by the host is kept, but the run
  stays interrupted: replay without the result could repeat the tool. Older daemons can
  still send `restart` inside a declared shutdown window. If the shutdown leaves a run
  open, recovery uses the holder's end
  evidence at the next start: it can resume a cut step whose prompt reached the host,
  or end the run as `host_gone_at_start` when its delivery is uncertain.
- **Health.** While the process can answer, `health.check` says `Ok` or `Degraded`, and
  `Failing` only when its database is damaged (`wire/start_hold.rs`).

## Refusals

- **Never substituted.** When the module cannot plan a model request, the request is
  refused; the host's own system text, tools or history are never sent in its place.
- **Named refusal.** A role refusal carries a code and can name the field or subject it
  concerns. A refused session start does not admit a session or send, but can have
  contacted the host or a plan provider before the refusal.
- **A withdrawn model list stops requests.** Every host checks whether Model Catalog still
  trusts the list behind a session's models (`catalog_trust.rs`), and sends nothing new that
  was built from a withdrawn or replaced one (`catalog_withdrawn`); see
  [trust](docs/model-facts.md#trust).
- **A spending limit pauses the step's run.** Routing's `spend_limit_reached`, or the
  budget owner's `refuse` or `pending`, stops the main step before sending or billing.
  The run stays open as `paused` with reason `spend_limit`.
- **Uncertainty is never resent.** A delivery whose landing can't be established is
  `outcome_unknown`. Host history can prove it landed; confirmed host exit and no
  matching history after the recorded anchor can prove it was not sent. Receipts only
  move forward; see the [delivery receipt contract](docs/delivery-receipt-contract.md).
- **A newer store is refused.** A chain recorded above the binary's version stops the
  store from opening.
- **No host built-in tools.** The model is offered the tools the plan names, plus the
  module's `submit_result` when the run requests structured output in `submit_tool` mode.
