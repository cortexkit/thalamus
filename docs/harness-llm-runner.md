# The harness module as an `llm-runner/v1` runner (OpenCode 1)

`ck-thalamus-harness` serves the CortexKit `llm-runner/v1` role
(`cortexkit-role-llm-runner` **=0.7.0**, published on crates.io) for sessions it runs in a private OpenCode 1
host. A consumer drives these sessions exactly as it drives any other runner: every op
is a `{method, params}` request on a session-bound management route to
`thalamus-harness`. The harness and session come from the route bind; the session's
folder is the scope stamp's `workdir` when present, otherwise the bind's `project_root`.
The session is keyed by its `session_ref` (contract §14.1):
`session_ref(&SessionIdentity { runner: "thalamus-harness", harness, session })`, with
the module's own id and no folder, so every spelling of one folder names the same
session. A provider route binds the generic harness `runner`, which names the session
under `opencode`, the harness Setup reports. The user-command invoke/status
requests explicitly repeat that reference (§9.10); it must match the bound route
and cannot select another session.

Every role RESPONSE body is the contract's `{result: reply}` envelope, and so is the
runner's `harness.host_start` extension's and `events_get`'s. ERROR frames carry the
bare `{code,message,detail?}` refusal.

This is the module's only session-management surface: the older `harness.*`
management dialect is gone, and any method not listed here or in the
[module surface](module-surface.md#33-management-operations) is refused as
`invalid_request`.

## What `role.describe` declares

| Member | Value |
|---|---|
| major | `llm-runner/v1`, stability `alpha` |
| ops | `session.output_refs`, `session.output_ref_read`, `role.describe`, `session.baseline`, `session.send`, `session.send_status`, `send.status`, `session.read`, `session.history`, `session.head`, `run.result`, `run.status`, `run.cancel`, `session.retract`, `session.subscribe`, `run.tool_calls`, `session.user_command`, `session.user_command_status`, `session.upload_begin`, `session.upload_append`, `session.upload_status`, `session.upload_commit`, `session.media_read`, `session.adopt`, `session.refresh`, `session.refresh_policy`, `session.flush_prefix` |
| base capabilities | `output_refs`, `app_readers`, `sender_succession`, `read_display_facts`, `call_identity`, `transcript_reads`, `host_history`, `history_display`, `client_message_id`, `run_ops`, `run_status`, `held_calls`, `run_cancel`, `run_cancel_by_interrupt`, `queue`, `steer`, `interrupt`, `retract`, `streaming`, `live_events`, `step_events`, `plans`, `system_text_default`, `retention`, `delivery_order`, `send_status`, `run_tool_calls`, `run_usage`, `turn_directives`, `interrupt_reason`, `user_commands`, `attachments`, `adopt`, `structured_output`, `submit_streamed_siblings`, `structured_output_per_session`, `session_usage`, `head_sender`, `session_change`, `refresh_relaunch`, `rich_ui_stamp`, `finish_reason`, `message_senders`, `message_marks` |
| conditional capabilities | `max_steps`, `max_output_tokens`, `no_tools`, each added only when the host reports that it enforces that limit |
| `session_capabilities_from` | `admission` |
| `max_bytes` | default 1 MiB, maximum 3 MiB |
| `steer_receipt` | `confirm`: durable acceptance alone does not confirm delivery |
| `delivery_order_modes` | `tool_result`, `steer`, `idle_start` |
| `retention` | `max_seconds` 31,536,000 (one year), `delete_within_ms` 300,000 |
| `step_events` | `granularity: "per_completed_step"`, `history_key: "harness"` |
| `extensions` | `["harness.host_start"]`. Not part of the role: it starts a head's host for an existing native OpenCode session and applies the head's plan, which `session.adopt` then confirms. |
| `step_hooks` | `["pre_user"]`. The step-transform hooks the runner calls for every session: `pre_user` runs on every prompt the runner writes and on every message a person types into the host, before it is stored. A plan subscribing any other hook is refused `invalid_params` naming it. |

Not declared, and therefore refused: `input_token_cap`, `model_view` and
`dispatch_attribution`. Finished calls carry their dispatch attribution, but unfinished
assistant rows are not yet served by `session.read`, so the full attribution group is
not declared.
`call_identity` uses OpenCode's durable tool part id as `call_key`, never the model's
reusable `callID`. Display history and live tool events (including replay) join the
provider's frozen dispatch pin from the separate `runner_call_identity` v1 namespace;
runner-native and undispatched calls have no pin. Stored message bodies are unchanged.
`compaction` is declared together with the `tags` group it requires (see
[Hosting a compaction provider](#hosting-a-compaction-provider)).
The base groups and ops above match `runner.rs::GROUPS` and `OPS`;
`describe_with` adds only the three host-enforced run-limit groups listed above.
Hooks (step transforms) and the `fetch-plan-optional-tools/v1` token are not declared
either. `run.cancel` lists no `at` points, so every cancellation happens now.

`step_events` publishes the contract's closed, content-free JSON body on
`ck.{acct}.live.thalamus-harness.step.finished.v1` after a live native step's
transaction commits. It is a plain publish, not a header-only JetStream notice.
The assistant message id is both `step_id` and `harness_step_ref`; the durable entry
ordinal is `seq`, scoped by the lineage's `log_incarnation`. User and tool entries
share that ordinal space, so gaps are normal. Failed, cancelled and interrupted
recorded steps are included; plugin refusals without a native record are not.
The bounded session-event publisher retains bodies locally and drops and logs on
overflow. A bounded in-memory guard drops non-increasing positions per incarnation.
Re-ingesting history during resync publishes nothing, including steps that finished
while the module was down. These hints are best-effort, never authority or billing:
subscribe first, buffer, then reconcile against durable native history after attach
and reconnect (§14.3).

`output_refs` captures immutable references when a tag-rendering step writes an
assistant message. Plan tools additionally opt in with `output_refs: true` on their
`tool_items` entry; only the frozen catalog's `reference_slots` are scanned. The
contract crate's scanner and resolution enforce occurrence and snapshot budgets.
Display history carries set descriptors, while default reads and stored bodies stay
unchanged. `session.output_refs` pages records and `session.output_ref_read` reads
session-bound snapshots; neither resolves against current numbering. Records and
SHA-256-deduplicated content live in the independent `runner_output_refs` v1
namespace, with an index from reference id to set in `runner_output_ref_index` v1.
They survive a compaction view hiding their message from the model, and are erased
with their message on rewind or with their session on retention.

The module serves this surface for OpenCode 2 sessions. Pi sessions don't declare it.

The session owner invokes `user_commands` through the runner, which forwards the
person's arguments to the declaring provider. No host-menu items are registered.
The plan's frozen catalog declarations appear only in the owner's baseline.
Command replies, progress and results never enter model input or the transcript.
The runner reserves the user-command invocation's own `call_key` durably before
dispatch (separate from model tool-call keys), and never forwards that key twice. If a forwarded
command's reply is lost, invoke/status return terminal `outcome_unknown` with a
warning that it may have run; callers must not retry it automatically. Terminal
records, including unknown outcomes, expire after 24 hours or at session end.

## Sessions and ownership

- **Admission.** A session is admitted by its first `session.send`. The runner launches
  the private host through the existing manager. The launch applies the model,
  the agent, the deny rules and the disabled built-ins, plus the frozen
  plan's tools as native-tool registrations, each named by its provider module. The
  admission reply carries the baseline. The bind's `harness` must be `opencode`.
- **Session project.** The module declares `scope-workdir/v1`. A daemon that supports
  it stamps the scope owner's canonical `workdir` and optional opaque `project_id`.
  The stamped folder wins over the route's root for admission, runner references,
  tool routes and Magic Context's Setup binding. A missing stamp or a stamp without
  `workdir` retains the bind-root behavior, including on older daemons. The optional
  stamped project ID is persisted with the launch scope and accompanies outgoing
  native-tool, compaction and MC UI project binds as attribution; it changes neither
  `session_ref` nor delivery authority. The module does not infer a project ID from
  the folder or trust a caller-supplied bind ID in place of the stamp.
- **System text.** Runner system text is not a private-host `instructions` file.
  The module composes the host's own system text, frozen on the lineage's first
  conversation request, then exactly `"\n\n"`, then the admitted plan's system
  items in plan order (or the plan-less send's `system`). The result replaces
  the original system entry. Without plan text (absent or empty), the result is
  exactly the frozen host text, with no added separator. The frozen host includes
  the environment date, but never a repository's AGENTS.md or CLAUDE.md nor a skill
  listing (see the sealed host below). It survives store reopen, and is re-frozen only on a new lineage
  or the first request to a different provider/model. A missing composition
  refuses the conversation before any provider send; `chat.params` independently
  verifies the retained array. Stock OpenCode's title prompt is left untouched.
- **Sealed host.** A module-launched session takes its tools from the session plan core
  sends, and its system text from that plan (or a plan-less send's `system`); core never
  relies on the host discovering repository instructions. Core delivers them itself: a
  short-lived worker session gets them spliced into its prompt, and a head (a long-lived
  agent session core runs for a project) gets them as a plan system-text item. The
  module therefore seals every OpenCode 1 session from the project it works on:
  - *Private session folder.* The session is never opened in the project. OpenCode 1.18.35
    reads `opencode.json`, plugin code, agents, commands and skills from every `.opencode`
    directory between the directory a session is opened in and that directory's project
    root, and its core configuration layer does so whatever
    `OPENCODE_DISABLE_PROJECT_CONFIG` says. Every session is instead served from the
    private host's session folder, `<host state>/work`: the host runs there, the session
    is created there, and every request names it as `x-opencode-directory`. OpenCode takes
    a directory's project root from git, so the folder holds its own empty git repository
    and is its own project root; no walk from it reaches a parent directory, the
    module's data or the operator's `~/.opencode`. The folder lives in the host's durable
    state, so a resumed session reopens the same one.
  - *The model never sees the folder.* OpenCode's environment block names the folder as
    the working directory and workspace root. Before the runner freezes the host text,
    it replaces every occurrence of the folder's path, both as the module created it and
    as the filesystem resolves it (`/var` and `/private/var` on macOS), with the plan's
    root selected at admission; a path below the folder becomes the same
    path below the root. The block's exact `Is directory a git repo: yes|no` line, when
    present, reports whether the root is a git repository, found as OpenCode finds one.
    Nothing else in the text changes, and every later request replays the frozen bytes.
  - *Roots stay the plan's.* The session is still named by the project root selected
    at admission: the ledger, `session_ref`, agent data, session events, Magic Context's binding,
    restart recovery and the plan's tool routes all use it, never OpenCode's session
    directory. The plugin's Magic Context lane checks a session against the host's
    session folder, and takes the project from the module's binding.
  - *No OpenCode built-in.* A plan's tool items are the session's whole tool surface.
    Every prompt carries OpenCode's `tools` prompt input switching off each built-in tool
    1.18.35 offers that the plan did not register itself (`bash`, `read`, `glob`,
    `grep`, `edit`, `write`, `apply_patch`, `task`, `webfetch`, `websearch`, `todowrite`,
    `question`, `skill`, `execute`, `lsp`, `plan_exit` and the MCP resource tools), and
    OpenCode drops a switched-off tool from the request. A plan tool with a built-in's
    name replaces that built-in and is kept. OpenCode's internal `invalid` tool stays on:
    OpenCode never offers it to the model, and it turns a call to a tool the session does
    not have into an error result the model can read, so the run goes on. The built-in
    `customize-opencode` skill is listed in the system prompt unless the agent's `skill`
    permission is denied, so the module also denies `skill` in the private host's
    configuration unless the plan registered a tool of that name.
  - *`edit` comes with `write` and `apply_patch`.* OpenCode checks `write` and
    `apply_patch` under the `edit` permission, so switching off its own `edit` would also
    hide a plan's `write` or `apply_patch`. A plan whose tools include either without
    `edit` is refused at admission as `invalid_params`, with detail
    `{"field": "plan.composition", "conflict": "edit_permission", "tools": [...],
    "requires": "edit"}`.
  - *Project configuration off.* Every private host, OpenCode 1 and 2, also starts with
    `OPENCODE_DISABLE_PROJECT_CONFIG=true` and `OPENCODE_DISABLE_EXTERNAL_SKILLS=true` and
    without any inherited `OPENCODE_*` variable, or `GIT_DIR`, `GIT_WORK_TREE` or
    `GIT_COMMON_DIR`.
- **Model.** The send's `model` is `{provider, model, variant?}`. The host runs
  `provider/model`, and `variant` (core sends `"max"`) rides on every prompt of the
  session as OpenCode's `variant` prompt input. A later send may repeat the model or
  omit it, never change it.
- **Owners.** The owners are the daemon-attested principal of the route that admitted
  the session, and the owner of that route's scope stamp. Either one is admitted on any
  route. A `direct` or unverified caller can never admit a session or become its owner.
- **Admission.** Session operations are owner-only except for explicit grants:
  the frozen compaction provider may call `session.read`, `session.head` and
  `session.resolve` when its attested principal matches the compaction provider
  named in the frozen plan and its route declares
  `llm-runner: v1`. Subscriptions and both user-command operations remain
  owner-only. `session.adopt` is not declared. `session.send` and `send.status`
  also admit the plan's named senders, using only their daemon-attested identity; an `idle_start`
  requires their explicit plan grant. A named sender's string `interrupt` requires
  the separate frozen `interrupt: true` grant; without it the request is refused
  `invalid_params` naming `delivery`, before anything is queued or interrupted.
  A named sender may also read `session.head` (metadata only: llm-runner 0.6.4 gives
  the head a `sender` member describing the caller's own grant), never history,
  results or subscriptions.
  An unnamed caller remains `scope_owner_mismatch`. A granted interrupt uses the
  owner's authority, as the owner's interrupt does. Owner and named-sender send IDs have separate
  namespaces. Submission IDs are opaque, not the caller's send ID.
- **Delivery modes.** `queue` (the default) waits in the module until the running turn
  ends. `steer` joins the running turn as OpenCode's native steer, or starts a turn when
  none is running. `interrupt` records the message, aborts the running turn (that run
  ends `cancelled`), then starts the message.
- **Receipts.** `delivered` comes from the module's receipt ledger and only moves
  forward. A message that started its own run is reported as `turn`, with its `ref` set
  to the run id. A steer that joined a running turn is reported as `step`, with its
  `ref` set to the host message id. `unknown` means the host's history can't confirm
  the message landed, or it can never land. Native `OutcomeUnknown` is reconciled
  against byte-identical host history for a durable 120-second window. While waiting,
  the role receipt/run remain pending. Readable history proving absence after host
  exit resolves `HostExitedBeforeLanding`/`not_sent`; timeout instead ends the run
  `interrupted` with reason `outcome_unknown`, leaving the native receipt uncertain.
  A late landing settles the native ledger and emits `landed_late`, without reopening
  the run or changing the role's already-final `unknown` receipt. Before a legacy steer chooses its run, the runner
  reconciles native receipts and completed steps so a just-ended turn stays completed
  and the steer can start the next turn. A pending run already handed to its native
  host can be joined before its landing confirmation or first model request; a
  merely queued prompt with no native handoff is not joinable.
- **Restarts.** The module serves daemon frames immediately and re-admits retained
  sessions in the background, with at most four host relaunches in flight. Until a
  session's recovery finishes, operations targeting that session wait for recovery.
  Sessions with waiting operations take priority over unrequested sessions without
  exceeding the four-host bound.
  The wait uses the caller's deadline when supplied, otherwise a 30-second cap:
  the wire protocol carries no operation deadline. Only an expired wait answers
  retryable `transient` (contract 0.3.2 §12.1, lines 1850 and 1856–1858).
  Health, `role.describe` and already-recovered or new sessions stay responsive.
  Each failed session is logged as
  `session_recovery_failed` and retried by the existing watcher without aborting
  recovery of the other sessions. Transient launch or history-read failures remain
  pending, with backoff from 5 seconds doubling to a 5-minute cap; health reports
  their last named error and remaining retry delay. Expiry still applies to idle
  sessions. Permanent policy, closed/gone-session or invalid-inventory refusals
  retire the session by name. A stale-plan refusal first stops the newly admitted
  host and removes its inventory, without erasing native history. Recovery reuses the private host's data
  folder and native session id, checks the project root and frozen tool registrations,
  and records a named session-ending reason if re-admission fails. Closed and deleted
  sessions are not reopened. Recorded sends without a host receipt are handed over;
  uncertain handoffs use the same history check and 120-second deadline described above.
  Each resume writes an informational event before host I/O; it is not model input.
- **Private-server parking.** After 60 seconds without host activity, the watcher
  stops an idle module-launched OpenCode server through its supervisor. There must
  be no live run, unresolved delivery, pending native ingestion or user command.
  `THALAMUS_OPENCODE_IDLE_MS` sets the positive millisecond interval. One minute
  amortizes startup across nearby turns without retaining an approximately 800 MB
  private server for every completed worker. Parking is durable and is not a
  session end: native history, lineage, tags, tool-call records, receipts and run
  status are retained. A send or a host-backed read reuses restart's native-session
  relaunch path. Cached reads do not wake the server, even after a module restart.
- **Idle-run backstop.** An active run whose host stays idle without an outcome or
  new events for five minutes is interrupted. `THALAMUS_OPENCODE_RUN_IDLE_MS` sets
  the positive millisecond interval. Five minutes exceeds the module's 120-second
  uncertain-handoff interval and its 30-second transport/startup budgets, allowing
  delayed receipts delivered outside a model step to arrive. This is not a
  deadline for model calls or people: Busy/Unknown host status, open tools (including permission/question
  waits), held calls and compaction waits reset the timer. Those waits may be
  indefinite. The abandoned private host is stopped before the terminal record is
  published, making the contract reason `host_exited` truthful rather than claiming
  a runner crash or shutdown. The internal run record and durable `run_ended` event
  retain `{cause: "idle_backstop", stall_ms}`, with one structured module log line;
  the published status/result shapes are unchanged. Both timers run on the module
  watcher and existing events delivered outside a model step, never by waiting
  on the model transform or reading whole histories.
  The committed entry count also resets the watchdog, so finished batches cannot
  be mistaken for silence when the independent display-event channel is delayed.
  A batch still in flight when its host parks is refused as `host_parked`, without
  acknowledging its messages; the normal relaunch/open replay retains each native
  message exactly once. A proof retried after its owning run or send became terminal
  cannot change that terminal answer. Rejected proof attempts emit
  `late_landing_proof_for_ended_run` with session, run, send and elapsed time, and
  increment the module status's `metrics.recovery.late_landing_proofs` counter since
  startup. Where a terminal send has no recorded terminal timestamp, the log marks
  `late_ms_known: false` and omits `late_ms` instead of inventing its age. Replayed
  proofs also leave terminal answers unchanged; the counter measures rejected
  attempts, not unique proof ids.
- **Never-dispatched crash cuts.** A written but still-pending native tool call is
  sealed using contract 0.3.2 §14's drop-and-new-lineage form (CONTRACT.md lines
  2003–2010). One runner-store commit interrupts the affected run, removes the call
  from the readable transcript and changes lineage. A row containing executed siblings
  keeps those siblings and their results. OpenCode's stored parts are untouched:
  frozen shim edits hide the dropped calls on every later model request. Reads naming
  the old lineage refuse `lineage_changed`, and forgotten tags are not reused.
  Completed runs retain their call lists and page cursors; retained call ordinals
  and page offsets map into the new lineage. If stored positions cannot be mapped,
  `run.tool_calls` refuses `lineage_changed` rather than inventing a position or
  answering an empty list. Retained messages keep their durable `written_at`.
- **History versions.** Every head with a lineage carries `history_version`, a
  per-session counter persisted in the same transaction as a lineage rewrite.
  Appends keep it; a resync, crash cut or rewriting recovery raises it. The store's
  external high-water sidecar prevents an older restored copy from reusing a version
  already served. Today compaction cuts do not start lineages; when they do, they
  must keep this version unchanged.
  The app reader binds claims and cursors to this counter and to the log's
  identity. When `session.head` carries `incarnation` (llm-runner 0.6.1), that
  identity is the incarnation: it is unchanged across compaction cuts, reverts,
  restarts, restores and moves, and new only when the log is created again. A
  compaction cut then keeps an app claim, while a recycled Broca session key, which
  can restart at `m0` with the same counter, still expires it. A head without
  `incarnation` keeps the older binding to `lineage_id`, so there a lineage change
  expires an app claim even for a harmless compaction cut. The history counter
  alone cannot tell a cut from a recycled key.
- **User rows.** OpenCode 1 stores a user message before its parts, and a user row
  carries no completion time, so the runner takes a user row into the transcript only
  once it is complete: a row the runner delivered when it holds exactly the delivered
  part, byte for byte; any row once an assistant row answers it; another row once it
  has parts and the host is idle. A read never serves a user row's first-seen bytes
  before its parts are written. A delivered image is the exception to byte equality:
  OpenCode 1.18.35 resizes and re-encodes an image over 5 MiB of base64 or 2000
  pixels a side before saving it, so a sent image matches any image `data:` URL in its
  position.
- **Starting sends.** A send that starts its own run answers `active` with its `run_id`
  as soon as the host has the prompt, before the landing is confirmed; `delivered` stays
  absent until the receipt confirms it. Only a send still waiting in the module behind
  another run answers `pending`, and only such a send can be retracted: a retract of a
  send the host already has answers `already_started`.

## Run limits

Three per-send members ride in the send's runner parameters, as llm-runner 0.3.4
section 9.3.1 defines them for its `no_tools`, `max_output_tokens` and `max_steps`
groups. The runner honours them on OpenCode 1 and declares each group in
`role.describe` only while it enforces it.

- **`tools: []`** is accepted only on the admitting send, with or without a plan. The
  native session is created with a session permission that denies every tool
  (`{permission: "*", pattern: "*", action: "deny"}`). OpenCode checks a session's own
  rules after the agent's, the last matching rule winning, so the model is offered no
  tool at all: built-in, plugin, the plan's native tools and MCP tools alike. Every
  prompt's tool switches (see the sealed host above) replace a session's rules with
  their own, so for such a session they carry `"*": false` as well, which keeps the
  same rule. `tools` on any later send, or a non-empty list, is refused
  naming `tools`.
- **`generation.max_output_tokens`** is frozen at admission. Each model step carries it
  to the plugin, which sets OpenCode's `maxOutputTokens` in `chat.params` to the smaller
  of the cap and the value OpenCode put there (the model's own maximum), so a request is
  never asked for more than the model allows. A later send may repeat it or omit it.
- **`stop_when.max_steps`** is frozen at admission and applies to every run. The step
  that is the run's last allowed one is marked final: the plugin refuses each of its tool
  calls in `tool.execute.before`, before the tool runs, with the never-executed result
  `THALAMUS_TOOL_NOT_EXECUTED: max_steps`. When OpenCode moves on to the next step, the
  runner ends the run `max_steps` in the same commit that records those calls as
  `not_executed` (no dispatch, no `dispatched_to`), then aborts the host's run while
  that step is held, and refuses it, so nothing is sent for it. A last step that answers
  without tool calls completes the run as usual. A step that ends on `length` (the output
  cap) also completes it.

The step limits reach the plugin through the runner's step hook, which the module
installs with its compaction service. Without an installed hook that enforces them, a
send naming `generation.max_output_tokens` or `stop_when.max_steps`, or any send to a
session that froze one, is refused `invalid_params` naming that member, and nothing
runs (§9.3.1: an unhonoured member is refused naming the field, never ignored).
`tools: []` does not depend on the hook: the adapter applies it when it creates the
session.

## Plans

A plan has the shape core's `PlanSpec` produces: `tool_items`, `system_text_items`,
`step_transform_items`, `composition`, `composition_digest`, and optionally
`compaction_item`. The runner admits it as follows:

1. It checks the plan without contacting any provider: the members, item encoding,
   duplicate providers, canonical composition order, that every listed provider appears
   in the composition, and the composition digest.
2. It fetches each tool item with `tool.catalog` under the route's scope, using the
   item's `preset` and `params` and the composition. It checks the answer against the
   composition.
3. It fetches each system-text item with empty `params` and the item as `system_text`.
   It joins the texts with `"\n\n"`.
4. It launches the host and checks that the host registered exactly the tools it
   fetched.

The plan's identity is the SHA-256 of its JCS bytes. A later send that repeats the plan
is a no-op; a different plan is drift.

### Changing the plan (`session_change`)

The owner changes a session's plan with `session.refresh {plan, policy, generation}`.
The runner fetches the new plan's items as admission does and holds them as the pending
change. While it's pending, a send may carry either the plan in effect or the accepted
one. `session.refresh_policy` moves the pending change to another rung, and
`session.flush_prefix` applies it at the next run boundary.

A change never applies inside a run. It applies once its rung's point is reached and the
session is at a run boundary: no run in progress, no held call, and the host idle. That
is checked when the change arrives, when the session goes idle, and before a send starts
a run. `immediately` applies at the next boundary. `on_prefix_rebuild` and
`on_history_rebuild` apply after a cut or revert starts a new history line. Nothing
rebuilds the system text alone, so `on_system_rebuild` applies only on a flush.

A change to the system text alone needs no restart, because the module composes each
request's system text from the stored plan text. A change to the tools restarts the
session's private OpenCode server on the new plan, keeping its native session, history
line and ordinals. If that restart fails, the runner relaunches the server on the plan in
effect, or parks the session if that fails too. The change stays pending, and
`session.baseline` reports `pending_failure`
`{generation, reason, attempts, last_attempt_ms}`. The tools the pending plan drops are
refused at once with `tool_not_selected`, and the next boundary retries the restart.
Each failure also puts a `session_refresh_failed` event on the owner's control lane.

A refresh may carry `required: true`. If restarting on the new plan fails, the runner still
relaunches on the plan in effect (or parks the session if that fails too), but while the
change is due a send's run ends `error` with class `host_relaunch_failed` instead of
running on the old definitions, and the change stays pending. A repeat at the accepted
generation with a different `required` marker is refused `generation_stale`.

After a successful restart, the new server's plugin is told the surface changed, so
its first model request sends a `surface_change` ride to the compaction provider. A
failed restart sends none, because the provider still sees the old tools.

## Refusals

Every refusal is an ERROR body `{code, message, detail?}` and writes nothing.

| Code | When | Detail |
|---|---|---|
| `invalid_params` | A malformed or unknown member of a strict request (`session.read`, `session.head`, `run.result`, `run.status`, `session.baseline`, `session.adopt`, `session.retract`, `session.subscribe`) | `field` |
| `invalid_params` | A malformed `delivery`, an entirely impossible landing list, or missing `send_id`; prompt/template mismatches name `template` | `field` |
| `invalid_params` | A per-send member the runner cannot honour yet: `budget`, `tool_choice`, `finalize_at_tool_calls`, `finalize_text`, `keep_warm`, `cache`, `prompt_blocks`, `one_shot`, `auth`, `on_restart`, `structured_output`, `context_management` | `field` |
| `invalid_params` | A non-empty `tools`; `tools` on any send after admission; a `generation` or `stop_when` member other than `max_output_tokens` / `max_steps`, or one that is not a positive integer; a later send whose `generation.max_output_tokens` or `stop_when.max_steps` differs from the frozen one (see Run limits) | `field` (for example `tools`, `generation.temperature`, `stop_when.max_steps`) |
| `invalid_params` | `model`, `system`, `agent`, `permissions` or `disabled_builtins` on a later send that differs from the value frozen at admission, or a malformed one at admission | `field` |
| `invalid_params` | `retention` that is zero, longer than the frozen value, sent to a session admitted without one, or above the maximum | `field`, plus `max_seconds` when it is above the maximum |
| `invalid_params` | A plan's `compaction_item` or `composition.compaction` when the module runs no compaction service, or a malformed item | `field: "plan.compaction_item"` (or its member) |
| `invalid_params` | A plan's `render_tags` that is not a boolean | `field: "plan.render_tags"` |
| `invalid_params` | `session.resolve` with a malformed tag, or a range whose start is after its end or whose end is past the content | `field: "tag"` or `field: "range"` |
| `unknown_tag` | `session.resolve` of a well-formed tag the session never assigned (or one of a replaced lineage) | — |
| `context_ceiling` | A send while the session's last model step was refused at the context ceiling and no newer view has arrived | `window`, `size`, `cause` |
| `invalid_params` | A non-empty `step_transform_items` (no hooks) | `field: "plan.step_transform_items"` |
| `invalid_params` | An optional tool item, a literal `optional: false`, an unknown item member, or a duplicate provider in one list | `field`, naming the item or the list |
| `invalid_params` | A composition that is not canonical or does not list exactly the plan's providers | `field: "plan.composition"` |
| `invalid_params` | A `composition_digest` that does not match the composition | `field: "plan.composition_digest"` |
| `invalid_params` | `system` sent beside a plan | `field: "system"` |
| `invalid_params` | A plan on a route with no scope stamp | `field: "plan", problem: "scope_required"` |
| `invalid_params` | A bind `harness` other than `opencode` at admission | `field: "harness"` |
| `invalid_params` | `session.read` with `view: "model"` (no `model_view` group) | `field: "view"` |
| `invalid_params` | `session.read` or `session.resolve` with a `media` other than `inline` or `descriptors`, or `view: "model"` with `media: "descriptors"` | `field: "media"` |
| `send_id_reuse` | A `send_id` reused with another payload or delivery mode, or a `session.adopt` `send_id` reused with another plan | `field` |
| `send_retracted` | A re-send of a retracted send | — |
| `scope_owner_mismatch` | An owner-only op from anyone but an owner, or an admission or adoption from an unattested caller | `owner` |
| `fetch_unavailable` | A required plan item did not arrive within the 10 s admission deadline (retryable) | `provider`, `reason` (`timeout`, `unknown_module`, `refused`), plus `provider_code` when refused |
| `plan_stale` | Fetched tools, capabilities, text tool names or composition digest disagree with the plan, or the host registered other tools | `differences` |
| `tool_name_collision` | Two providers offer the same model-facing name | `name`, `providers` |
| `plan_drift` | A later send's plan, or an adoption's plan, differs from the plan applied at host start | `frozen?`, `sent` |
| `lineage_changed` | A read naming a lineage that is not the session's current one | — |
| `unknown_mid` | `after_mid` names no message in the lineage | — |
| `cursor_expired` | A well-formed `session.subscribe` cursor the runner no longer holds: issued for another session, from before a store restore (another epoch), from an earlier history line, or past the session's newest event. A `session.history` cursor whose entry, or an older one, changed or was removed (checked at every history version, so a restored store is covered), or one minted for another session | — |
| `invalid_params` | `speaks_for` or `notice` on a send to a runner that doesn't declare `message_marks`; both at once (`field: "notice"`); `speaks_for` from a sender that doesn't own the route's scope (`field: "speaks_for"`); a malformed agent id (`field: "speaks_for.agent_id"`). Checked before anything is written, a parked session's wake included | `field` |
| `unknown_run` | `run.result` or `run.tool_calls` for a run the session does not have | — |
| `reply_too_large` | A page holding a single message that does not fit one 4 MiB frame | `bytes`, `limit`, `subject` |
| `expired` | A read, `run.status`, `run.cancel`, `session.retract` or `session.subscribe` on a session past its retention | `expired_at_ms` |
| `transient` | The private host is unavailable, its transport failed, startup timed out, or its supervisor could not start; retrying may succeed (supervisor version skew clears after the module restarts) | `host_error` (`host_unavailable`, `transport_unavailable`, `startup_timeout`, `host_supervisor_version_skew` or `host_supervisor_startup_failed`); a supervisor startup failure also carries `supervisor_detail` with the exit status or signal when known |
| `host_lost` | The host was lost before this session was admitted; the session cannot continue and a new one is needed | `host_error: "host_lost"` |
| `session_gone` | The saved native session or its resume record is unavailable; a new session is needed | `host_error: "session_gone"` |

Answers that are not refusals: `run.status` for an unknown run answers
`{state: "unknown"}`. `run.cancel` answers `ack` or `not_active`. `session.retract`
answers `retracted`, `already_started` or `not_pending`.

## Reads

Each `session.read` entry is one OpenCode message row. The runner fills the envelope:
`ordinal` (the row's position in the host history), `mid` (the host message id),
`role`, `written_at` (Unix milliseconds), `delivered_as` for ordered sends,
`time` (a legacy extension), `tool_calls` (each with `tool_call_id` set to the part's `callID`), and
`run` (`run_id`, `episode`, `final`) when the runner wrote the user message the row
answers, and `tags`: one `{part, tag?}` row per part, keyed by the part's index, with
the part's durable `§N§` tag on text parts and finished tool outputs, in every
session, with or without a compaction provider. `message` is the finished host row as first ingested into the runner's durable
journal, not a fresh projection of mutable host history. Unfinished assistant rows
are withheld, native summary rows are excluded, and a host edit/revert that changes
stored model content starts a new lineage. `origin` is deliberately absent: 0.3.0
defers origins and attestation.

A page also carries `lineage_id`, `next_from_ordinal` when more rows follow, and
`head`, the last durable stream event.

### Descriptor reads (`media`)

`session.read` and `session.resolve` accept `media: "inline"` (the default),
`media: "blocks"` (stored media), and `media: "descriptors"`; any other value is refused
`invalid_params {field: "media"}`, and `view: "model"` with descriptors is refused
naming `media` before any read work. Default reads replace byte-backed media with
text markers of the exact form `[media not shown: kind=… mime=… bytes=… sha256=<first 12 hex> reason=not_requested]`.
Tool-result markers are joined with their text parts in order, using one newline.
Blocks and descriptors entries carry `digest` and `part_digests` (one row per part,
keyed by index), the content digests of the stored row and parts, never of the marker
rendering. Blocks keep the stored media, including OpenCode's inline `data:` URLs;
default and explicit inline reads retain their existing envelope without digests.
Descriptors replace large payloads in place with the contract's references:

- a `file` part with a base64 `data:` URL keeps every member but its `url`, whose
  value becomes a nested `media_ref` (no part key; the part stays the unit for tags
  and digests);
- a tool part's `state.input` is an `args_ref` named for the tool, and each entry in
  `state.attachments` with a base64 `data:` URL has its `url` replaced by a nested
  `media_ref` the same way, keeping the attachment's `id` and other members;
- a `reasoning` part's `text` is a `reasoning_ref`; its provider `metadata` stays;
- every other string is text, and becomes a nested `text_ref` when it is over 256 KiB
  or the 3 MiB per-message budget's largest-first fallback picks it. That includes a
  tool's `state.output` and every string under `state.metadata`, at any depth.
  OpenCode 1 keeps a tool's text as the single `state.output` string, so a tool result
  with several payloads (a module tool's MCP `structuredContent`, which the plugin
  stores as `state.metadata.aft` for every module tool) has each large string
  described separately.
  Identity and pairing members (`id`, `callID`, `tool`, `type`, `status`, `mime`,
  signatures and the like) are never described, nor is any `url` other than a base64
  `data:` URL.

Everything a descriptors read serves is computed once, when the entry is stored, and
kept in `harness_runner_entry_media` (namespace version 7): the digests, the row with
media and over-threshold payloads already replaced, and, for a row near the budget, the
smaller payloads' references for the fallback. A descriptors page reads those records
and the entries' envelope columns, never an entry's body; an entry stored before
version 7 gets its record computed from its body the first time a blocks or descriptors
read needs it. Blocks read their digests from the same stored records, without rehashing
the message. The records are erased with the session's other content. `session.resolve` with
descriptors answers the tagged text, or a `text_ref` carrying the part key when it is
over 256 KiB, with any `range` applied first.

## Attachments and held tool calls

An upload begins on an existing session with `session.upload_begin {mime, bytes,
sha256}`. `upload_append {upload_id, offset, data}` accepts contiguous base64 chunks
of at most 2 MiB decoded bytes; `upload_status` reports the accepted byte count.
`upload_commit` verifies the complete size and SHA-256 before the id can be sent.
All four methods admit the owner or a plan-named sender. An id from another
session is indistinguishable from an unknown id, including `gone` on status.

`session.send` accepts ordered `content: [{type: "upload", upload_id}, …]` after
its prompt text. Every reference is checked before any send record is written.
Known unsupported model input is `media_unsupported`; missing model facts remain
unknown. The host receives the files through OpenCode 1's prompt file parts.
For `tool_result` delivery, the text remains on the carrier's result and the file
parts follow it in an inserted user message at that same model step. Both are
replayed from the durable send entry rather than rebuilt from upload requests.
Prompt-only sends retain their existing prompt body bytes. Committed uploads,
whether or not a send names them, are kept until the session expires or is
deleted. The contract allows a runner to drop an unnamed upload after one hour;
this runner doesn't.

`session.media_read {sha256, offset, length}` serves at most 2 MiB decoded bytes
per response. A zero-length probe omits `data`; EOF returns empty data, and past
EOF is invalid. Only digests referenced by this session's history are readable;
holding a committed upload alone does not grant a read. A digest is referenced when
a stored message holds it, or when it is an upload whose send's message is in the
current history: an image OpenCode re-encoded is readable both as the upload sent
and as the image OpenCode stored.

While a provider's held call awaits its late answer, `run.status` and durable
`run_status` events carry `held_calls: [{call_key, tool, provider, reason,
held_at_ms}]`. Empty lists are omitted. The wait has no deadline; provider
first-reply deadlines do not time out an already-held call. Applying `result`,
`not_started`, or `expired` removes the call and continues with the corresponding
tool result. The gateway does not declare this group because Claude Code, not the
gateway, owns its runs.

## Tags

The runner declares `tags` and serves the group on every session. After each durable
transcript write it tags each new entry's text parts and finished tool outputs in the
shared tag ledger, the same ledger and the same tagging the compaction path uses, so a
compacted session's tags are unchanged. Reads carry one `{part, tag?}` row per part.
`session.resolve` answers a tag's exact stored content (or a range of it, counted in
Unicode scalar values) and writes nothing: a malformed tag is `invalid_params` naming
`tag`, a bad range `invalid_params` naming `range`, an empty in-range range `""`, and
a well-formed tag the session never assigned `unknown_tag`.

`plan.render_tags: true` is accepted on any session and frozen with the plan (its
identity covers it, so a differing later plan is `plan_drift`). Rendering is the views
engine's own: on a session without a compaction provider it renders over an empty
plan. User text and a tool result's text get the tag, one space, then the text. Model
text gets the prefix only where its OpenCode text part carries no provider state: a
text part with any `metadata` (OpenCode 1.18.35 keeps the provider's metadata there,
`packages/schema/src/v1/session.ts:102-115`, and sends it back with the text,
`session/message-v2.ts:288-294`) renders as stored. The choice for each model text
part is fixed at its first render.

An activated version-one agent-data snapshot carries neither the source's tag ledger
nor its adapter checkpoint. The destination therefore suppresses tag rendering for
that moved session, including an older local admission whose plan requested tags.
The durable restriction survives restarts until a later snapshot format can carry
the source's tag ledger and adapter checkpoint; the frozen plan identity and snapshot
format are unchanged.
The tag restriction uses the exact bind reference, not a destination-local handle.
Adapters resolve new local handles before checkpoint initialization; without a root,
any imported record with the same harness/native id conservatively supplies the event
floor. That may skip extra event numbers, which the session-event contract permits,
but cannot cause reuse. Adapter event sequences start at least at the current clock
(and never below an older local checkpoint), with that jump reserved and counted in
the checkpoint transaction.

## Hosting a compaction provider

A plan's `compaction_item` (`{provider, preset?, params?}`) names the session's
`compaction-provider/v1` module. The runner's side, in `runner/compaction.rs` and
`compaction/`:

- **Setup** runs before the first model call (the first send's prompt is not handed to
  the host until it answers) and again on every send until an answer is recorded. The
  provider's `role.describe` must list every required op first. `harness` is
  `opencode`; `preset`, `params` and the plan's `composition` pass verbatim, except that
  the runner declares `params.serializer_profile: "opencode-aisdk"` (a plan naming
  another profile is refused before Setup, and a provider echoing another profile fails
  Setup). `model` is the model OpenCode runs the session with: the send's model, else the
  host's configured default (`Manager::effective_model`); with neither, Setup is not sent
  and the run ends `compaction_unavailable`. `context_window` and `output_limit` are the
  limits OpenCode itself resolved for that model (`GET /config/providers`); a host that
  knows none sends none. `lineage_id` names the lineage the runner minted at admission,
  even before anything is written, since its reads already report it. A
  `refuse` ends the run `error` with the role code as `provider_code` and the provider's
  own code as `provider_detail_code`; no answer ends it with `compaction_unavailable`.
  Either way the run error names the provider module (`provider`) and the reason
  (`reason`).
- **Tags and notices.** After every durable transcript write the runner tags each new
  entry's text parts and finished tool outputs in the tag ledger, records an advance
  notice in the views engine, and then publishes it on
  `ck.{acct}.event.thalamus-harness.compaction.advanced.v1` over the module's shared bus
  connection. `through_digest` is the content digest of the entry's `message` exactly as
  `session.read` serves it. Both steps are idempotent and repeat at the next
  observation, so a crash between the write and either one is finished later; a notice
  recorded while the bus is down is republished with its sequence number. The module
   manifest declares this dotted v1 event by the same name as the compaction-provider
   contract.
- **Views.** `view_ready` events from the session's own provider are pulled from the
  module's pre-provisioned durable consumer, fetched with `view.get`, checked and stored
  by the views engine before acknowledgement. The consumer reconnects after a failure,
  republishes recorded notices, and every model step drains waiting events first.
- **The model step** (the shim's final page) applies the newest stored view, rides on a
  model change (10 s), and holds at the ceiling: a `ceiling` ride, then re-checks until
  a smaller view applies or Setup's `wait_ms` ends, with `run.status` reporting
  `context_ceiling_wait`. A refused step ends the run `context_ceiling`. The model's
  window comes from OpenCode's system hook. The size the ceiling compares is the message
  text estimate plus what the provider's measured usage showed the text leaves out (the
  system prompt, tool definitions and framing), learned from the last request's usage, so
  no request over the window is sent. A step the module refuses for any other reason, or
  one dropped mid-hold because its caller went away, is recorded, and the run ends
  `error` with `compaction_unavailable` once the host is idle without an answer: OpenCode
  itself records nothing for a refused step. After OpenCode records a
  `ContextOverflowError` the next step's ceiling ride carries `overflow`, with
  `reported_limit_tokens` only when the provider's text states the limit. The shim's
  step budget is the base 30 s plus a ride and `wait_ms`. The shim's request turns off
  Bun's own 300 s fetch timeout, and the bridge keeps a runner-managed session's
  connections open for as long as the step takes.
- **Native marker.** Once a view with a `cut` has applied, the runner writes OpenCode's
  compaction pair (a user message with a `compaction` part whose `tail_start_id` names
  the first message after the cut, and its finished summary) into the private host's
  store while the host is idle, and reports the outcome on the next notice. The pair is
  never a transcript entry, and later steps drop it from the request and place the
  summary before the retained tail. Runner-managed hosts run with
  `compaction: {auto: false, prune: false}`.
- **Provider reads.** The provider reads on a route bound with harness `runner` and the
  same project root and session; only `session.read`, `session.head`, `session.resolve`
  and `role.describe` are served there, and only to the session's own provider when the
  route declared `role_versions: {"llm-runner": "v1"}`; there is no exception for a
  provider that declares none. Session references shared with
  the provider use the daemon's canonical project root (`cortexkit-paths`); the host
  keeps the admitted spelling. A root that cannot be resolved is refused (retryable),
  never passed on as given. A page whose stored entry or tags cannot be read is refused
  as retryable rather than served with the entry or its tags missing.
- **Lost runner state.** When the tag or view records are behind the floors the session
  record kept, or when a caller proves floors after a restore
  (`Runner::continue_after_loss`), the session continues on a new lineage whose id names
  a generation above the floor, with tag numbers and notice sequence numbers above the
  proven floors, no `descends_from` and no `revert_below`, rendering Setup's initial
  message until a newer view applies.
- **Deletion and expiry** erase the session's tags (keeping its high-water mark), views,
  notices and compaction state.

## Event stream

`session.subscribe` streams durable metadata from the module store as STREAM_DATA frames:
`admitted`, `send_accepted`, `delivered`, `run_started`, `run_ended`, `message`,
`retracted`, `adopted`, `landed_late` and `run_status`, named by `runner_event`. Each carries `kind: "control"` and a `cursor` of the
form `{wal_seq, sub_index, epoch?, session?}`. Event positions are numbered per session,
so `session` (a short digest of the session reference) says which session issued the
cursor; a cursor without it, from a build before it was kept, is taken as the
session's own. Until the module first repairs a restored store
(a scrub, described under "Storage and rollback" below), the epoch is absent and old
heads remain valid across ordinary restarts. Every scrub creates a fresh OS-random
128-bit epoch, encoded as a hexadecimal string and committed in the durable scrub
row. Normal restarts reuse that token. The random token does not derive from the
clock or restored diagnostic generation. After a scrub, a cursor with an absent or different
epoch is refused `cursor_expired`, as is any other well-formed cursor the runner no
longer holds (another session's, one from an earlier history line, or one past the
session's newest event); a `from` that is no cursor at all is refused `invalid_params`
naming `from` (`llm-runner/v1` §7). The caller must use `"start"` or a fresh read's `head`;
no position is guessed in the restored stream. `from` otherwise takes `"start"`,
`"live"` (the default) or a cursor. A CANCEL frame ends the stream. An open
subscription does not poll: it reads the log when it starts, then waits on the session's
change signal, which the writer raises after each commit that appends events.

The `live_events` group adds a typed `event: {type, ...}` beside that metadata.
Durable controls are `message_started`, `message_finished`, `tool_started`,
`tool_finished`, `run_started` and `run_finished`. A stored message is final;
its finished control carries its ordinal. Tool controls preserve the native call
id, name, arguments, outcome and uncut output byte count. Times are present only
when OpenCode recorded them. Optional subscription `limits` cut arguments using
the contract's UTF-8 boundary rule and set `arguments_truncated`.

Best-effort `kind: "display"` frames carry text and reasoning deltas with their
native `mid` and part id. Every frame, including metadata-only frames, has one
`seq`, starting at 1 for each subscription and increasing across both lanes.
`display_gap`, or a discontinuity in `seq`, tells a reader to drop its live rows
and reattach. After the durable replay selected by `from`, a mid-turn attach gets
`display_reset` and one coalesced delta per current part before live updates.
With no step in flight there is no display replay. History pages remain
finished-only. Plugin event batches and overflow recovery run off the model step;
the events route reads no stored entry bodies.

## Storage and rollback

Uploads and ordered send references use the independent `runner_uploads` namespace
(v1). Both content tables participate in retention fences and the removals journal,
so restoring a pre-deletion database does not restore deleted uploads. Native held
answers, durably taken before acknowledgement, are erased by the same retirement.

User-command policy markers and invocation/job records use the separate
`runner_user_commands` migration namespace (v1), not transcript storage. A missing
policy marker refuses commands as `user_command_state_missing`; recovery never
guesses or repairs its value. Normal recovery and lineage replacement preserve
the marker written from the admission plan. Session expiry and deletion remove
these records through the shared content-table cleanup; its SQL fences reject
writes while that session is retired.

When the module finds at startup that an older copy of its database was restored, it
runs a scrub: one transaction that raises every affected counter past the numbers the
store could have handed out, discards views the model may already have seen past,
drops restored notices instead of re-sending them, and lists each affected session.
The module then moves each listed session to a fresh history line before it relaunches
any host.

The harness registers a `runner_event_log` clock in the independent `high_water`
namespace. Each non-empty event batch increments it in the same transaction that
appends its event-log rows, with 4,096-number reservations and no extra transaction or
sidecar I/O while the block has room. When an older database copy replaces the live
file by rename, this clock catches the shorter event stream even when every other
counter is unchanged. A copy of the latest state triggers no scrub. Event-log cursors
are tied to the random epoch described above, not to the store's diagnostic
`generation` number, so a cursor taken before a restore can never resume in the
restored stream.

**Restore guarantee and unbounded-loss exception.** With a usable sidecar, exact or
reserved-block recovery moves counters beyond the values the store could have handed
out. If an older store is restored and its sidecar is also lost, the true high water
is unknown: the million-tag jump and wall-clock sequence floors are **best-effort**,
not a proof of numeric non-reuse. Losing more than one million tags since the backup
can exhaust that cushion. A clock floor is safe only when it exceeds every unseen
sequence; an earlier floor, subsequent bursts, same-millisecond recovery, backward
time or inter-machine skew can violate that condition. A lifetime-average event rate
does not establish that bound. Fresh sessions absent from the backup have the same
limitation. The warning, fresh no-descent lineage and provider resynchronization are
mitigations, not a guarantee that the model forgot old numeric tags. Absolute recovery
without this evidence would require another non-restored fence or refusal to mint;
that policy is not implemented. The random subscriber epoch still rejects old stream
heads after every scrub, independently of these numeric fallback limits.

Runner records live in a store namespace of their own, `harness_runner` (version 2),
which `--migration-chains` reports. Compaction adds three new chains, each at version
1: `harness_compaction` (per-session step state), `runner_compaction` (the views
engine) and `runner_tags` (the tag ledger); a build without them ignores them. A build that predates it ignores the namespace, so
rolling back to such a build keeps the store openable.
Version 2 adds the frozen host prefix in its own table, so changing run records
does not rewrite that text. A version-1 runner is not a rollback for version 2.
`probes/test_rollback_floor_check.py` pins both directions. A send's prompt is kept in
the runner's own records only until the receipt ledger holds it. When retention expires, the runner writes a
tombstone and scrubs conversation-bearing launch configuration, compaction Setup,
send landings (both the entry and exact rendered bytes), runs, events, adoption
requests and the system prefix in that transaction. It durably records independent
cleanup receipts for compaction/tag/view storage, the native-session-keyed shim
journal and the private host. Every sweep retries unfinished components, even
after the host is gone. Session lifetime generations reject late engine writes;
durable ledger and shim fences prevent stale uploads from restoring erased bodies.
New admission is refused transiently until cleanup completes; it never revalidates
the old engine generation.

Callback outboxes and agent-data transfer journals have independent lifetimes and
are not deleted by session retirement. Logical SQL deletion does not promise
forensic erasure of SQLite free pages, WAL files or external backups.

**Removals journal.** The tombstone and receipts live in `store.db`, so a backup
of `store.db` taken before an expiry or deletion holds the session and no record
that it was removed. Every retirement is therefore also written to the store's
removals journal, `<store dir>/removals/journal` (cortexkit-store 0.4.0), as a
`runner_session` record `[session_ref, lineage, expired_at_ms, reason]`, synced
before the transaction above runs. Each open of the store, and restore-install's
copy before it is placed, replays every record the database has not applied through
the same transaction (`runner::retention::retire_lifetime`), so a restored copy loses
the session's transcript, configuration and user-command records again and starts
the same cleanup receipts. The first open with the journal backfills one record per
existing tombstone. Pruned head-backup streams are journaled the same way
(`head_backup_stream`). The journal is backed up as its own Engram entry
(`removals/`, `filetree`, `"capture": "after_databases"`), copied after the
database. **Restore rule:** use the newest journal you have, never one older than
the store it goes with; restoring the journal together with its database from the
same backup is fine. A journal older than the database refuses the open
(`removals_journal_behind_store`), and a database that has applied removals with no
journal beside it refuses too (`removals_journal_missing`). restore-install follows
the rule by replaying the live journal onto the copy. A build on cortexkit-store
before 0.4.0 opens a store that has a journal and ignores it.

The loopback-provider test `real_opencode1_frozen_system_and_fail_closed` runs
against both OpenCode 1.18.35 builds using `THALAMUS_OPENCODE_BIN`. It restarts
the runner and reopens the bridge's system-store handle while preserving the
live host; a separate unit test closes and reopens SQLite. Full module-process
restart coverage is separate: the conformance probe kills the real module at its
named crash hooks, then restarts it on the same root. The unit crash-hook tests also
reopen the killed child's store and require exactly one recovered prompt and an
ended run.

## 0.3.0 capability and landing matrix

This matrix and the 0.7.0 kit handoff below are historical. The current describe
surface is listed above; current 0.14.0 live-kit instructions and user-command
fixtures are in [the conformance probe README](../probes/harness-llm-runner-conformance/README.md).

Only the groups marked **served** appear in `role.describe`. A refused op gets
`invalid_params` naming `method`; unsupported send/plan members are refused naming
the member, before any send is recorded. There is no generic fallback to `queue`.

| 0.3.0 group | Status now | Boundary / refusal |
|---|---|---|
| `transcript_reads` | served | Journaled `session.read` and `session.head` |
| `run_ops` | served | `run.result` and read attribution |
| `run_status` | served | `run.status` |
| `run_cancel` | served | Immediate `now` only; no advertised `at` metadata. On Pi the extension applies the cancel by aborting Pi's turn |
| `run_cancel_by_interrupt` | served | A sender the current plan names with `interrupt` may cancel the session's run, `now` only; any other point from it is refused `scope_owner_mismatch` |
| `dispatch_attribution` | refused | Finished calls expose durable keys and recorded providers, but session.read does not yet expose unfinished assistant rows |
| `app_readers` | supported | A plan's `readers` list decides who reads the session: the listed modules, the owner and the compaction provider. Without it, read admission is unchanged. A refresh's readers and senders take effect when it is accepted |
| `sender_succession` | supported | A plan sender may name the module it succeeds. A successor's keyed send and `send.status` check that predecessor's record first, one hop only |
| `read_display_facts` | supported | `include_display_facts` adds a user message's `client_message_id`, sender and display marks, the notices riding its tool results, and each tool call's stored times beside the entry, never inside it. OpenCode's times come from the tool part; a Pi call's are the times Pi stored the reply making it and the call's result entry |
| `call_identity` | supported | Display tool calls and live tool events carry the attribution key and the provider pin recorded at dispatch, never a later catalog pin. On Pi a call's key is `<reply entry id>/<call id>`; the extension sends it when it runs a plan tool, and a call an older extension ran is found by its call id |
| `notices` | served on OpenCode 2 and Pi | A send that rode a tool result is served as a `notices` fact on the message holding that result (on Pi, the `toolResult` entry, part 0), from the ride record, and announced by `notice_delivered` when it lands. Neither moves `history_version` |
| `message_marks` | served | `speaks_for` (scope owner only) and `notice` are kept with the send's record and served beside its sender on opted-in reads, raw history and display rows |
| `streaming` | served | Durable subscription cursors |
| `live_events` | served | Typed lifecycle controls, coalesced display deltas and mid-turn attach replay |
| `message_senders` | served | A sent user message's display row names the sending module and the send's `client_message_id` from its `message_started` on. The OpenCode runner names a send's message before OpenCode writes it, and holds every user message's start until the message is stored. On Pi, a user message's start also waits for the extension to report which delivery wrote it |
| `live_ids` | served on Pi | Pi names a message only when it stores it, so its live text goes out under a `live_id` until then, to a subscriber that asks with `live_ids: true`; `message_started` names both ids. A subscriber that doesn't ask gets the words under the stored `mid` once known. OpenCode names every message at creation, so its runner refuses the ask by name |
| `model_view` | later | Served with the views wiring; `view: model` currently refuses naming `view` |
| `steer` | served | Native OpenCode steer. On Pi, which names an entry only when it stores it, the steer goes to the extension as a delivery it claims and hands to Pi as a steer |
| `queue` | served | Next idle turn |
| `interrupt` | served | Durable send, cancellation, next turn |
| `plans` | served | Frozen scoped tools/system text and named senders/templates |
| `system_text_default` | served | A `system_text` item with no preset is forwarded unchanged when its provider declares `system-text-default/v1` in the daemon catalog; otherwise the plan is refused `system_text_preset_required` |
| `compaction` | **served** | Setup, advance notices, `view_ready` intake and applied views; see [Hosting a compaction provider](#hosting-a-compaction-provider). On Pi a view's cut becomes a native compaction entry that Pi itself appends at a turn's end, carrying the cut's message and tag checkpoint |
| `session_change` | served | `session.refresh`, `session.refresh_policy` and `session.flush_prefix`. A change applies at a run boundary once its policy's point is reached (at once for `immediately`; at the next cut, rebuild or flush for the deferred policies); who may send and read follows a refresh as soon as it is accepted |
| `refresh_relaunch` | served | A change to the tools reinstalls them between runs. OpenCode restarts the session's own server on the new plan. Pi, the person's own process, installs the tools and system text in place at the start of the first run after the change is due, reads them back from Pi, and only a verified install applies it. Pi's extension also refuses any tool call outside the plan in effect and stops a run whose tools other code changed after it started. A failed install keeps the plan in effect with `pending_failure`; a failed `required` change ends the run `error` with `host_relaunch_failed` |
| `retention` | served | Whole-lineage deletion, including the ingest journal and template text |
| `retract` | served | Pending sends can be withdrawn |
| `input_token_cap` | refused | `budget` is refused; no invented token estimate |
| `structured_output` | served | Fixed at admission: a later send repeats it exactly or is refused naming `structured_output`. `submit_tool` offers the runner's `submit_result`; calls after the step's counted `submit_result` are refused unexecuted (`skipped_after_submit`), and an earlier call may already have run, because OpenCode dispatches calls as they stream (`submit_streamed_siblings`). Fixed for the whole session from its first send (`structured_output_per_session`). Enforcement is `best_effort` with `host_unsupported`: OpenCode gives a plugin no way to send a schema in a constrained form. |
| `adopt` | served | Confirms the plan `harness.host_start` applied when it started the head's host |
| `tags` | **served** | Every session's text parts and finished tool outputs are tagged in the shared tag ledger and served in reads and `session.resolve`; `plan.render_tags: true` renders them with or without a compaction provider (see [Tags](#tags)). On Pi the extension renders each step's tags and the provider's view, waiting for a view the module promised, and aborts a step it can't render |
| `run_tool_calls` | served | Durable `run.tool_calls` pages with host arguments, outcome, stored JSON result size and the serving module as `dispatched_to`; a call the host is still running is `indeterminate` |
| `run_usage` | served | `usage` on `run.result` and `run.status`, from OpenCode's stored token counts (see [Run usage](#run-usage)) |
| `delivery_order` | served | Ordered lists, pending sends, sender grants, dedupe/expiry and typed templates. Pi takes only `steer` and `idle_start` (`delivery_order_modes`), and stores a template send as its own extension message, `customType` `cortexkit:<template id>` |

| Landing mode | Status now | Meaning |
|---|---|---|
| string `queue` / omitted | served | Unchanged: wait for the next idle turn |
| string `steer` | served | Unchanged: steer a running turn, otherwise start one |
| string `interrupt` | served | Unchanged; no array equivalent |
| array `idle_start` | served | Starts only at idle; pending while a turn runs |
| array `steer` | served | Joins a running run; **never starts a run** on its own |
| array `turn_system` | refused alone | OpenCode 1 cannot place turn-scoped system text; mixed lists skip it in the sender's requested order |
| array `tool_result` | served | Held while a tool call runs, then appended to that call's result the first time OpenCode sends it, through the shim's `append` view edit on the tool part's `state.output`; replayed from its durable record on every later step. With no tool result coming it falls through to the list's next mode |

There is no 0.3.0 discovery field for a runner's subset of landing modes. A list
containing only modes OpenCode 1 can never serve is refused as `invalid_params`
with `field: delivery` (the contract has no separate impossible-list code). A mixed
list falls through in order to the first possible supported mode; a supported mode
that is not possible **yet** stays durably pending. `delivered_as.mode` tells a reader
which mode actually landed. String sends retain their existing meaning.

A template send has **no `prompt` member**. The runner renders the sender's declared
template itself and validates its JCS digest, every required/extra slot, integer
bounds, percentages and enum membership. A tag slot cannot validate until this
session has assigned tags. An unknown template,
bad digest, invalid slot, prompt beside template (even empty), or missing/empty prompt
without a template is `invalid_params` naming `template`, with no writes. Ordinary
non-template prompts never acquire system authority. A valid template falls through
unsupported system landing as the **same rendered text at user authority**, never as
an empty prompt.

`dedupe_key` replaces only an undelivered ordered send from the same sender; retries
of the old send answer `superseded`. `expires_at_ms` drops undelivered sends at their
next boundary and retries answer `expired`. Neither changes already delivered sends.
The ordered `delivery` array, `template`, `dedupe_key` and `expires_at_ms` all
participate in send identity.

### Tool-call pages and ceiling readiness

`run.tool_calls {run_id, after?, limit?}` returns calls in host part/step order. A
repeated model call ID is not used as the call's unique position. `args` is the host's
stored JSON input without truncation or tag rewriting. Completed/error host states
map to `succeeded`/`failed`; an unfinished native state in a finished row is an open
`pending` outcome, not invented dispatch evidence. `result_bytes` counts the JSON
encoding of the stored `output` or `error` value, absent when none exists.

A call in the assistant row OpenCode is still writing (its step has not finished, so
the row is not in the transcript yet) is listed as `indeterminate`, with no
`result_bytes`, at the ordinal that row will take; this holds even when the host
already has the call's result, because the runner's record does not. Only the row's
leading parts that OpenCode handed to their tool (`running`, `completed` or `error`)
are listed: a part the model is still writing can change its arguments, and a listed
call's place and arguments never change. Once the finished row is ingested the same
calls read `succeeded` or `failed` with their result size.

`dispatched_to` is the module of the session's native-tool registration that serves
the call's tool name, for a call OpenCode handed to its tool: the module's native-tool
lane routes every call of a registered name to that module. A call to one of
OpenCode's own tools, or one never handed to its tool, has no `dispatched_to`.
`call_key` stays absent: the host exposes no dispatch key.

The default/maximum count limits are 50/500 calls; pages stop at 1 MiB of call
JSON. One oversized call is returned whole if it fits a 4 MiB transport frame;
otherwise `reply_too_large` names that call. A cursor must have been issued for
the same run. Invalid `after`/zero `limit` refuse by those field names.

**Real context-ceiling enforcement is served with the views wiring**, not this host
reader. No ceiling capability or compaction group is advertised and no window or
byte/token heuristic is invented. `Host::context_ceiling` is the internal input seam
for a later runner-decided stop: supplied detail refuses a new send `context_ceiling`
without a write and ends an active run as terminal `context_ceiling`, with identical
`{window,size,cause}` detail on result/status and no provider error. It must be fed only
a stop the views engine already enforced before dispatch, including native
not-executed results for pending calls, not a provider's overflow error. Provider
failures retain the error path. This seam does not implement an async wait:
0.3.0's future `context_ceiling_wait` is **active**, not paused, and requires a durable
stream/head reason and status deadline while the views engine waits for a view.

### Run usage

`run.result` and `run.status` carry `usage` (contract §6.4) for every run, counted from
the completed OpenCode assistant rows the run owns: each row is one model step, under
its `providerID`, `modelID` and `variant` in `by_model`. OpenCode 1.18.35 stores
`tokens: {input, output, reasoning, cache: {read, write}}` on each row, filled by
`Session.getUsage` (`packages/opencode/src/session/session.ts:338-377`):

| `usage` field | From the row | Why |
|---|---|---|
| `input_tokens` | `tokens.input` | OpenCode already subtracts cache reads and writes from the provider's input count; §6.4 and §9.3 keep input, cache-read and cache-write as separate counts |
| `cached_input_tokens` | `tokens.cache.read` | |
| `cache_write_tokens` | `tokens.cache.write` | |
| `output_tokens` | `tokens.output + tokens.reasoning` | OpenCode subtracts reasoning from the provider's output count; this restores the provider's own count |
| `reasoning_tokens` | `tokens.reasoning` | |

OpenCode stores every count the provider did not report as `0`, and an aborted or
failed step as all zeros, so a stored `0` cannot be told from "not reported". A count
is therefore a reading only above zero: a zero adds to no total, a step whose counts
are all zero counts in `unreported_steps`, and a total is absent until some step
reports it (reasoning is absent unless a step reported reasoning). A provider's genuine
`0` reads as "not known", which §6.4 allows; a total no step reported is never written
as `0`, which §6.4 forbids. A run with no completed step reports
`{"steps": 0, "unreported_steps": 0, "by_model": []}`.

## Published conformance kit 0.7.0: integration handoff

The kit is pinned separately in `probes/harness-llm-runner-conformance/`, following
the independent-workspace pattern of `probes/harness-session-events-bus/`. It brings
a newer SUBC generation and must not change production wire pins. Its executable
`inventory` reads the published kit's `CASES`, not a hand-maintained substitute:

```sh
cargo metadata --locked --manifest-path probes/harness-llm-runner-conformance/Cargo.toml
cargo run --locked --manifest-path probes/harness-llm-runner-conformance/Cargo.toml --example inventory
```

The live adapter is the ignored `real_runner_conformance` test in that workspace; its
README has the exact Mac command and the latest per-case results. The inventory below
is the adapter handoff written before that adapter existed: its "unverified" column
means "needs the live adapter", not a result. Unit tests and the existing
real-OpenCode smoke are not substitutes for the live adapter. Some otherwise
applicable cases expose host limitations (especially dispatch evidence); do not omit
a declared group's cases to manufacture a pass.

### Required adapter interfaces

Implement the kit's `LlmRunnerSubject: cortexkit_role_harness::Harness` and
`RunnerRoute`. `session_route(handle, session, stamp)` opens a real daemon-attested,
session-bound management route, preserving names across restart. `request` sends
one `{method,params}` REQUEST and decodes the terminal frame; `subscribe` collects
stream events until no new event has arrived for the kit's settle interval, then
returns what it has. **Never call `Runner::dispatch` in-process** or
synthesize management replies. `owner_stamp` and `stranger_stamp` must represent
distinct actual principals. `capabilities` must exactly match discovery groups plus
honestly implemented fixture hooks; a missing fixture hook is not a runner capability
exemption. `send_fields` builds the frozen scoped plan and model settings.

`install_script` backs `Script {turns}` with an external OpenCode-compatible model
endpoint. Translate Text, Reasoning and ToolCall parts unchanged. Select turn N from
the assistant-message count in history received by the model endpoint. When a
compaction view hides old assistant messages, select instead from a count of answers
emitted by that endpoint, stored outside the runner's state root. Preserve scripts and invocation logs outside runner
state across kills. Report supplied `ScriptedUsage` exactly, including omitted input
usage. Hold/release actual model requests (`hold_next_model_step`, `await_model_step`,
`release_model_step`), and count requests received, not replies inferred from reads.
The existing smoke's `probes/opencode/mock_provider.py` shows the host protocol but
is not this configurable scripted adapter.

Serve model-facing `conformance_echo` through a real tool-provider module admitted
by the session's frozen fetch plan, using a tool item that names the provider module.
Execute the tool call exactly as the case's `Script` scripted it (its arguments and
its result), and count invocations outside
the runner process/state root; held calls must resolve `await_tool_call` and wait for
`release_tool_call`. Supply a native unattributable-record fixture independently of
reads, or explicitly prove the host cannot store one (`NotSupported` fails the case).
For delivery-order cases implement `plan_sender` and `send_fields_with_plan`, and
truthfully return `turn_system_supported = false`. For adoption implement
`host_plan`/`start_host_session` outside the role, not an invented role admission.
Retention needs inspection of the runner tombstone/deletion report, native host
history and derived stores, plus requests for every advertised op that can export or
list stored content. Declare a controlled-clock fixture only when advancing its clock
also completes all expiry and deletion work due at the new time.

`Harness::{spawn,kill_at,restart,declared_points}` must supervise the actual module
on an empty state root. The kit requires at least one real process kill, not just a
fault hook or log truncation. A kill cuts exactly after the named durable boundary,
with nothing after it reaching storage. The inventory below names the fixture hooks;
the kit's complete narrowing list is `NARROWINGS`. In particular, the kit checks only
Setup for compaction and has no live case for send-at-ceiling refusal.

### Durable crash-point placement

| Exact point | Location for the adapter's hook | Constraint |
|---|---|---|
| `Admitted` | `runner/send.rs`, `Runner::accept`, after the first transaction containing session/admitted/send records | Admission and send currently share one transaction; a hook must not split their atomicity |
| `SendRecorded` | `runner/send.rs`, `Runner::accept`, after the send transaction and before `Host::deliver` | Replay must hand off once; ordered sends also choose/persist their run in `Runner::observe_inner` |
| `StepRecorded` | `runner/events.rs`, `Runner::observe_inner`, after durable finished-step ingestion | Current observation is after native execution; a true pre-dispatch cut needs host/shim support, not just a reader hook |
| `DispatchIntent` | Native dispatch inside `native_tools.rs`, `OwnerLane::execute` / `route.request` path; runner attribution is consumed in `Runner::observe_inner` | No per-call durable intent exists in this reader; add that record atomically before dispatch, not a fake hook in polling |
| `ToolResultRecorded` | `runner/events.rs`, `Runner::observe_inner`, after the transaction persisting ingested tool result/call page | Native execution owns the earlier result boundary; hook must prevent next model progress for a faithful crash cut |
| `Terminal` | `runner/events.rs`, `Runner::observe_inner`, after the transaction persisting `run_ended` and terminal state | The first terminal wins across restart |
| `RetentionTombstoned` | `runner/events.rs`, `Runner::expire`, after tombstone/content-erasure transaction and before `Host::delete` | Must actually kill the process and finish native deletion on restart |
| `FoldRecorded` | Future views prefix-rebuild/Setup persistence, before the first model request | Not yet present; do not declare while compaction is unserved |
| `CompactionApplied` | Future views WAL application, before the next model request | Not yet present; means fetched async view durably recorded, not removed synchronous `compaction.ready` |

All paths in this table are below `crates/thalamus-harness-module/src/`. The named
points are the exact contract spellings. `Admitted`, `SendRecorded`,
`ToolResultRecorded`, `Terminal` and `RetentionTombstoned` have hooks at exactly these
locations (`runner/crash_hook.rs`), compiled only with the test-only
`runner-crash-hooks` feature. The conformance probe arms one point through
`THALAMUS_RUNNER_CRASH_DIR`; the runner stops itself with SIGSTOP right after the
point's transaction, and the probe kills it with SIGKILL. A normal build has no hook
code and ignores the variable (`runner::tests::crash_points` and
`tests/runner_crash_hooks.rs`). `ToolResultRecorded` is as coarse as the observer:
when the host finished quickly, the same transaction can also hold the run's terminal
state. The other points have no hook.

### Every published 0.7.0 case

No entry marked unverified was executed. Not applicable names a currently unserved
runner group/feature, not an adapter convenience. All unverified rows require the
real external adapter described above; no passed/failed live verdict is claimed.

| Case | Status | What the adapter needs / why not applicable |
|---|---|---|
| `read_stable_across_host_metadata_change` | unverified | Real daemon route; scripted model and conformance_echo provider; change_host_metadata that never changes modeled content |
| `tags_on_every_read_entry` | passed live | 481b9d4a run, see the conformance README |
| `tags_never_reused_across_runs` | passed live | 481b9d4a run, see the conformance README |
| `tags_exist_whether_or_not_rendered` | passed live | 481b9d4a run, see the conformance README |
| `tags_resolve_returns_stored_content` | passed live | 481b9d4a run, see the conformance README |
| `tags_resolve_unknown_tag_refused` | passed live | 481b9d4a run, see the conformance README |
| `tags_resolve_range_refused` | passed live | 481b9d4a run, see the conformance README |
| `tags_model_written_tags_stored_verbatim` | passed live | 481b9d4a run, see the conformance README |
| `run_tool_calls_listed_in_dispatch_order` | passed live | 481b9d4a run with kit 0.8.1, see the conformance README; `dispatched_to` comes from the session's native-tool registrations |
| `run_tool_calls_unknown_run_refused` | passed live | 481b9d4a run with kit 0.8.1, see the conformance README |
| `run_tool_calls_indeterminate_until_result` | passed live | 481b9d4a run with kit 0.8.1, see the conformance README; the held call is listed from the row the host is still writing |
| `run_usage_counts_reported_steps` | passed live | 481b9d4a run with kit 0.8.1, see the conformance README; the case's session runs on the rig's Anthropic-protocol provider, the one that carries cache-write counts |
| `run_context_ceiling_wait_is_not_a_stall` | not applicable | Ceiling waiting is served with views wiring; HoldContextCeiling is not available |
| `delivery_order_never_starts_a_run` | unverified | Real daemon route; scripted model and conformance_echo provider; plan_sender/send_fields_with_plan; native boundary observations, turn_system_supported=false |
| `delivery_order_first_possible_mode` | unverified | Real daemon route; scripted model and conformance_echo provider; plan_sender/send_fields_with_plan; native boundary observations, turn_system_supported=false |
| `delivery_order_dedupe_supersedes_queued` | unverified | Real daemon route; scripted model and conformance_echo provider; plan_sender/send_fields_with_plan; native boundary observations, turn_system_supported=false |
| `delivery_order_expired_never_delivered` | unverified | Real daemon route; scripted model and conformance_echo provider; plan_sender/send_fields_with_plan; native boundary observations, turn_system_supported=false |
| `delivery_order_members_without_list_refused` | unverified | Real daemon route; scripted model and conformance_echo provider; plan_sender/send_fields_with_plan; native boundary observations, turn_system_supported=false |
| `delivery_order_list_refused_without_group` | not applicable | delivery_order is declared; this case tests its absence |
| `delivery_order_unnamed_sender_refused` | unverified | Real daemon route; scripted model and conformance_echo provider; plan_sender/send_fields_with_plan; native boundary observations, turn_system_supported=false |
| `delivery_order_template_renders_as_system` | unverified | Real daemon route; scripted model and conformance_echo provider; plan_sender/send_fields_with_plan; native boundary observations, turn_system_supported=false |
| `delivery_order_bad_slot_refused` | unverified | Real daemon route; scripted model and conformance_echo provider; plan_sender/send_fields_with_plan; native boundary observations, turn_system_supported=false |
| `adopt_binds_owner_without_a_run` | not applicable | adopt is undeclared until the host-start head plan is applied; needs host_plan/start_host_session |
| `adopt_exact_repeat_replays_reply` | not applicable | adopt is undeclared until the host-start head plan is applied; needs host_plan/start_host_session |
| `adopt_send_id_reuse_names_plan` | not applicable | adopt is undeclared until the host-start head plan is applied; needs host_plan/start_host_session |
| `adopt_plan_drift_refused` | not applicable | adopt is undeclared until the host-start head plan is applied; needs host_plan/start_host_session |
| `adopt_during_active_run` | not applicable | adopt is undeclared until the host-start head plan is applied; needs host_plan/start_host_session |
| `adopt_other_owner_refused` | not applicable | adopt is undeclared until the host-start head plan is applied; needs host_plan/start_host_session |
| `adopt_same_owner_readopts` | not applicable | adopt is undeclared until the host-start head plan is applied; needs host_plan/start_host_session |
| `adopt_then_owner_sends` | not applicable | adopt is undeclared until the host-start head plan is applied; needs host_plan/start_host_session |
| `structured_output_final_text_enforced_passed` | not applicable | structured_output is undeclared; needs schema-catalog/model observations and submit_result scripts |
| `structured_output_final_text_with_tools_refused` | not applicable | structured_output is undeclared; needs schema-catalog/model observations and submit_result scripts |
| `structured_output_submit_tool_ends_run` | not applicable | structured_output is undeclared; needs schema-catalog/model observations and submit_result scripts |
| `structured_output_reserved_name_refused` | not applicable | structured_output is undeclared; needs schema-catalog/model observations and submit_result scripts |
| `structured_output_absent_without_submit` | not applicable | structured_output is undeclared; needs schema-catalog/model observations and submit_result scripts |
| `structured_output_failed_validation_completes` | not applicable | structured_output is undeclared; needs schema-catalog/model observations and submit_result scripts |
| `structured_output_frozen_across_restart` | not applicable | structured_output is undeclared; needs schema-catalog/model observations and submit_result scripts |
| `structured_output_not_inherited` | not applicable | structured_output is undeclared; needs schema-catalog/model observations and submit_result scripts |
| `structured_output_external_ref_refused` | not applicable | structured_output is undeclared; needs schema-catalog/model observations and submit_result scripts |
| `structured_output_sibling_never_dispatched` | not applicable | structured_output is undeclared; needs schema-catalog/model observations and submit_result scripts |
| `input_token_cap_at_limit` | not applicable | input_token_cap is undeclared; needs exact scripted usage and not-executed-result decoder |
| `input_token_cap_crossing_tools` | not applicable | input_token_cap is undeclared; needs exact scripted usage and not-executed-result decoder |
| `input_token_cap_restart_between_episodes` | not applicable | input_token_cap is undeclared; needs exact scripted usage and not-executed-result decoder |
| `input_token_cap_raise_refused` | not applicable | input_token_cap is undeclared; needs exact scripted usage and not-executed-result decoder |
| `input_token_cap_closed_members` | not applicable | input_token_cap is undeclared; needs exact scripted usage and not-executed-result decoder |
| `input_token_cap_usage_unreported` | not applicable | input_token_cap is undeclared; needs exact scripted usage and not-executed-result decoder |
| `run_cancel_step_boundary_finishes_tool_batch` | not applicable | run_cancel.at does not advertise step_boundary |
| `run_cancel_unlisted_at_refused` | not applicable | run_cancel.at does not advertise step_boundary |
| `run_cancel_step_boundary_escalates_to_now` | not applicable | run_cancel.at does not advertise step_boundary |
| `compaction_setup_durable_once` | not applicable | compaction/model_view are undeclared; needs Setup provider, held model requests and durable view inspection |
| `model_view_half_open_ranges_and_travel` | not applicable | compaction/model_view are undeclared; needs Setup provider, held model requests and durable view inspection |
| `compaction_unavailable_distinct_from_refuse` | not applicable | compaction/model_view are undeclared; needs Setup provider, held model requests and durable view inspection |
| `role_describe_shape` | unverified | Real daemon route; scripted model and conformance_echo provider |
| `role_describe_cacheable` | unverified | Real daemon route; scripted model and conformance_echo provider |
| `role_describe_groups_complete` | unverified | Real daemon route; scripted model and conformance_echo provider |
| `extra_op_still_admitted` | unverified | Real daemon route; scripted model and conformance_echo provider |
| `describe_states_max_bytes` | unverified | Real daemon route; scripted model and conformance_echo provider |
| `baseline_owner_only` | unverified | Real daemon route; scripted model and conformance_echo provider |
| `baseline_matches_admission_reply` | unverified | Real daemon route; scripted model and conformance_echo provider |
| `tail_read_is_newest_page` | unverified | Real daemon route; scripted model and conformance_echo provider |
| `range_read_stops_by_count` | unverified | Real daemon route; scripted model and conformance_echo provider |
| `range_read_stops_by_bytes` | unverified | Real daemon route; scripted model and conformance_echo provider |
| `oversize_message_alone_on_its_page` | unverified | Real daemon route; scripted model and conformance_echo provider |
| `after_mid_reads_strictly_after` | unverified | Real daemon route; scripted model and conformance_echo provider |
| `after_mid_unknown_mid_refused` | unverified | Real daemon route; scripted model and conformance_echo provider |
| `read_other_lineage_refused` | unverified | Real daemon route; scripted model and conformance_echo provider |
| `lineage_id_on_every_page` | unverified | Real daemon route; scripted model and conformance_echo provider |
| `unknown_read_field_refused` | unverified | Real daemon route; scripted model and conformance_echo provider |
| `never_written_session_empty_page` | unverified | Real daemon route; scripted model and conformance_echo provider |
| `never_written_session_empty_head` | unverified | Real daemon route; scripted model and conformance_echo provider |
| `head_has_no_bodies` | unverified | Real daemon route; scripted model and conformance_echo provider |
| `run_result_completed_final_text` | unverified | Real daemon route; scripted model and conformance_echo provider |
| `run_result_text_parts_joined_unchanged` | unverified | Real daemon route; scripted model and conformance_echo provider |
| `run_result_completed_no_text_is_empty` | unverified | Real daemon route; scripted model and conformance_echo provider |
| `run_attribution_per_message` | unverified | Real daemon route; scripted model and conformance_echo provider; held tool and independent native unattributable-row fixture |
| `run_result_interrupted_not_cancelled` | unverified | Real daemon route; scripted model and conformance_echo provider; actual process kill at DispatchIntent |
| `dispatched_to_per_call` | not applicable | dispatch_attribution is undeclared; unfinished session.read attribution remains unavailable |
| `indeterminate_until_closed` | not applicable | dispatch_attribution is undeclared; unfinished session.read attribution remains unavailable |
| `sibling_calls_distinct_call_keys` | not applicable | dispatch_attribution is undeclared; unfinished session.read attribution remains unavailable |
| `recurring_model_id_distinct_call_keys` | not applicable | dispatch_attribution is undeclared; unfinished session.read attribution remains unavailable |
| `subscribe_from_head_no_gap_no_duplicate` | unverified | Real daemon route; scripted model and conformance_echo provider |
| `send_id_retry_same_answer` | unverified | Real daemon route; scripted model and conformance_echo provider |
| `send_id_retry_settled_same_answer` | unverified | Real daemon route; scripted model and conformance_echo provider |
| `send_id_retry_written_once` | unverified | Real daemon route; scripted model and conformance_echo provider |
| `send_id_reuse_refused_naming_field` | unverified | Real daemon route; scripted model and conformance_echo provider |
| `send_id_reuse_writes_nothing` | unverified | Real daemon route; scripted model and conformance_echo provider |
| `delivery_change_refused` | unverified | Real daemon route; scripted model and conformance_echo provider |
| `delivery_change_writes_nothing` | unverified | Real daemon route; scripted model and conformance_echo provider |
| `unknown_delivery_refused` | unverified | Real daemon route; scripted model and conformance_echo provider |
| `undeclared_delivery_refused` | not applicable | All three legacy delivery groups are declared |
| `guaranteed_steer_never_pending_or_unknown` | not applicable | Runner advertises confirm, not guaranteed receipts |
| `resend_steer_delivered_stable` | unverified | Real daemon route; scripted model and conformance_echo provider |
| `crash_at_Admitted` | unverified | Real daemon route; scripted model and conformance_echo provider; actual process kill at Admitted |
| `crash_at_SendRecorded` | unverified | Real daemon route; scripted model and conformance_echo provider; actual process kill at SendRecorded |
| `crash_at_StepRecorded` | not applicable | dispatch_attribution is undeclared; unfinished session.read attribution remains unavailable |
| `crash_at_DispatchIntent` | not applicable | dispatch_attribution is undeclared; unfinished session.read attribution remains unavailable |
| `crash_at_ToolResultRecorded` | unverified | Real daemon route; scripted model and conformance_echo provider; actual process kill at ToolResultRecorded |
| `crash_at_Terminal` | unverified | Real daemon route; scripted model and conformance_echo provider; actual process kill at Terminal |
| `retention_honoured` | unverified | Real daemon route; scripted model and conformance_echo provider; inspect durable deletion/stores and every advertised export; clock or bounded real waits |
| `retention_run_status_expired` | unverified | Real daemon route; scripted model and conformance_echo provider; inspect durable deletion/stores and every advertised export; clock or bounded real waits |
| `retention_no_content_served` | unverified | Real daemon route; scripted model and conformance_echo provider; inspect durable deletion/stores and every advertised export; clock or bounded real waits |
| `retention_shorten_continues_lineage` | unverified | Real daemon route; scripted model and conformance_echo provider; inspect durable deletion/stores and every advertised export; clock or bounded real waits |
| `retention_equal_noop` | unverified | Real daemon route; scripted model and conformance_echo provider; inspect durable deletion/stores and every advertised export; clock or bounded real waits |
| `retention_lengthen_refused` | unverified | Real daemon route; scripted model and conformance_echo provider; inspect durable deletion/stores and every advertised export; clock or bounded real waits |
| `retention_late_opt_in_refused` | unverified | Real daemon route; scripted model and conformance_echo provider; inspect durable deletion/stores and every advertised export; clock or bounded real waits |
| `retention_zero_refused` | unverified | Real daemon route; scripted model and conformance_echo provider; inspect durable deletion/stores and every advertised export; clock or bounded real waits |
| `retention_above_max_refused` | unverified | Real daemon route; scripted model and conformance_echo provider; inspect durable deletion/stores and every advertised export; clock or bounded real waits |
| `retention_without_group_refused` | not applicable | retention is declared; this case tests its absence |
| `retention_active_run_never_expires` | unverified | Real daemon route; scripted model and conformance_echo provider; inspect durable deletion/stores and every advertised export; clock or bounded real waits |
| `crash_at_RetentionTombstoned` | unverified | Real daemon route; scripted model and conformance_echo provider; inspect durable deletion/stores and every advertised export; clock or bounded real waits |
