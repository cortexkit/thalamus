# The harness module as an `llm-runner/v1` runner (OpenCode 1)

`ck-thalamus-harness` serves the CortexKit `llm-runner/v1` role
(`cortexkit-role-llm-runner` 0.2.6) for sessions it runs in a private OpenCode 1
host. A consumer drives these sessions exactly as it drives any other runner: every op
is a `{method, params}` request on a session-bound management route to
`thalamus-harness`. The session is the route bind's `(harness, project_root, session)`.
It is keyed by its `session_ref` (contract §14.1) and is never a request field.

The older `harness.*` management ops still work unchanged beside this surface.

## What `role.describe` declares

| Member | Value |
|---|---|
| major | `llm-runner/v1`, stability `alpha` |
| ops | `role.describe`, `session.baseline`, `session.send`, `session.read`, `session.head`, `run.result`, `run.status`, `run.cancel`, `session.retract`, `session.subscribe`, `session.adopt` |
| capabilities | `transcript_reads`, `run_ops`, `run_status`, `run_cancel`, `queue`, `steer`, `interrupt`, `retract`, `streaming`, `plans`, `adopt`, `retention` |
| `session_capabilities_from` | `admission` |
| `max_bytes` | default 1 MiB, maximum 3 MiB |
| `steer_receipt` | `confirm`: a steer counts as delivered only once the host's own history shows it |
| `retention` | `max_seconds` 31,536,000 (one year), `delete_within_ms` 300,000 |
| `extensions` | `["harness.delete"]`. This is not part of the role. On a session route, `harness.delete` with no `session` param deletes the bound session and its private host history, and only its owner may call it. |

Not declared, and therefore refused: `compaction`, `session_change`,
`structured_output`, `input_token_cap`, `model_view` and `dispatch_attribution`.
Hooks (step transforms) and the `fetch-plan-optional-tools/v1` token are not declared
either. `run.cancel` lists no `at` points, so every cancellation happens now.

The surface is served only when the module hosts OpenCode 1, which means OpenCode 2 is
not configured and an OpenCode executable is. In any other configuration a runner op
gets `transient`.

## Sessions and ownership

- **Admission.** A session is admitted by its first `session.send`. The runner launches
  the private host through the existing manager. The launch applies the model,
  the agent, the deny rules and the disabled built-ins, plus the frozen
  plan's tools as native-tool registrations, each named by its provider module. The
  admission reply carries the baseline. The bind's `harness` must be `opencode`.
- **System text.** Runner system text is not a private-host `instructions` file.
  The module composes the host's own system text, frozen on the lineage's first
  conversation request, then exactly `"\n\n"`, then the admitted plan's system
  items in plan order (or the plan-less send's `system`). The result replaces
  the original system entry. Without plan text (absent or empty), the result is
  exactly the frozen host text, with no added separator. The frozen host includes
  the environment date and
  AGENTS.md. It survives store reopen, and is re-frozen only on a new lineage
  or the first request to a different provider/model. A missing composition
  refuses the conversation before any provider send; `chat.params` independently
  verifies the retained array. Stock OpenCode's title prompt is left untouched.
- **Model.** The send's `model` is `{provider, model, variant?}`. The host runs
  `provider/model`, and `variant` (core sends `"max"`) rides on every prompt of the
  session as OpenCode's `variant` prompt input. A later send may repeat the model or
  omit it, never change it.
- **Owners.** The owners are the daemon-attested principal of the route that admitted
  the session, and the owner of that route's scope stamp. Either one is admitted on any
  route. A `direct` or unverified caller can never admit a session or become its owner.
- **Owner-only ops.** These are `session.send`, `session.baseline`, `session.adopt`,
  `session.retract`, `run.cancel` and `harness.delete`. Reads and `session.subscribe`
  are open to any caller that can reach the route.
- **Delivery modes.** `queue` (the default) waits in the module until the running turn
  ends. `steer` joins the running turn as OpenCode's native steer, or starts a turn when
  none is running. `interrupt` records the message, aborts the running turn (that run
  ends `cancelled`), then starts the message.
- **Receipts.** `delivered` comes from the module's receipt ledger and only moves
  forward. A message that started its own run is reported as `turn`, with its `ref` set
  to the run id. A steer that joined a running turn is reported as `step`, with its
  `ref` set to the host message id. `unknown` means the host's history can't confirm
  the message landed, or it can never land.
- **Restarts.** After a module restart, the next operation relaunches the session's host
  on the same native OpenCode session.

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

## Refusals

Every refusal is an ERROR body `{code, message, detail?}` and writes nothing.

| Code | When | Detail |
|---|---|---|
| `invalid_params` | A malformed or unknown member of a strict request (`session.read`, `session.head`, `run.result`, `run.status`, `session.baseline`, `session.adopt`, `session.retract`, `session.subscribe`) | `field` |
| `invalid_params` | A `delivery` that is not `queue`, `steer` or `interrupt`, or a missing `prompt` or `send_id` | `field` |
| `invalid_params` | A per-send member the runner cannot honour yet: `budget`, `stop_when`, `tool_choice`, `finalize_at_tool_calls`, `finalize_text`, `generation`, `keep_warm`, `cache`, `prompt_blocks`, `one_shot`, `auth`, `on_restart`, `structured_output`, `tools`, `context_management` | `field` |
| `invalid_params` | `model`, `system`, `agent`, `permissions` or `disabled_builtins` on a later send that differs from the value frozen at admission, or a malformed one at admission | `field` |
| `invalid_params` | `retention` that is zero, longer than the frozen value, sent to a session admitted without one, or above the maximum | `field`, plus `max_seconds` when it is above the maximum |
| `invalid_params` | A plan's `compaction_item` or `composition.compaction` (no `compaction` group) | `field: "plan.compaction_item"` |
| `invalid_params` | A non-empty `step_transform_items` (no hooks) | `field: "plan.step_transform_items"` |
| `invalid_params` | An optional tool item, a literal `optional: false`, an unknown item member, or a duplicate provider in one list | `field`, naming the item or the list |
| `invalid_params` | A composition that is not canonical or does not list exactly the plan's providers | `field: "plan.composition"` |
| `invalid_params` | A `composition_digest` that does not match the composition | `field: "plan.composition_digest"` |
| `invalid_params` | `system` sent beside a plan | `field: "system"` |
| `invalid_params` | A plan on a route with no scope stamp | `field: "plan", problem: "scope_required"` |
| `invalid_params` | A bind `harness` other than `opencode` at admission | `field: "harness"` |
| `invalid_params` | `session.read` with `view: "model"` (no `model_view` group) | `field: "view"` |
| `send_id_reuse` | A `send_id` reused with another payload or delivery mode, or a `session.adopt` `send_id` reused with another plan | `field` |
| `send_retracted` | A re-send of a retracted send | — |
| `scope_owner_mismatch` | An owner-only op from anyone but an owner, or an admission or adoption from an unattested caller | `owner` |
| `fetch_unavailable` | A required plan item did not arrive within the 10 s admission deadline (retryable) | `provider`, `reason` (`timeout`, `unknown_module`, `refused`), plus `provider_code` when refused |
| `plan_stale` | Fetched tools, capabilities, text tool names or composition digest disagree with the plan, or the host registered other tools | `differences` |
| `tool_name_collision` | Two providers offer the same model-facing name | `name`, `providers` |
| `plan_drift` | A later send's plan, or an adoption's plan, differs from the plan applied at host start | `frozen?`, `sent` |
| `lineage_changed` | A read naming a lineage that is not the session's current one | — |
| `unknown_mid` | `after_mid` names no message in the lineage | — |
| `unknown_run` | `run.result` for a run the session does not have | — |
| `reply_too_large` | A page holding a single message that does not fit one 4 MiB frame | `bytes`, `limit`, `subject` |
| `expired` | A read, `run.status`, `run.cancel`, `session.retract` or `session.subscribe` on a session past its retention | `expired_at_ms` |
| `transient` | The private host could not start or be read (retryable) | — |

Answers that are not refusals: `run.status` for an unknown run answers
`{state: "unknown"}`. `run.cancel` answers `ack` or `not_active`. `session.retract`
answers `retracted`, `already_started` or `not_pending`.

## Reads

Each `session.read` entry is one OpenCode message row. The runner fills the envelope:
`ordinal` (the row's position in the host history), `mid` (the host message id),
`role`, `time`, `tool_calls` (each with `tool_call_id` set to the part's `callID`), and
`run` (`run_id`, `episode`, `final`) when the runner wrote the user message the row
answers. `message` is the host row exactly as OpenCode returned it.

A page also carries `lineage_id`, `next_from_ordinal` when more rows follow, and
`head`, the last durable stream event.

## Event stream

`session.subscribe` streams durable events from the module store as STREAM_DATA frames:
`admitted`, `send_accepted`, `delivered`, `run_started`, `run_ended`, `message`,
`retracted` and `adopted`. Each event carries `kind: "control"` and a `cursor` of the
form `{wal_seq, sub_index}`. `from` takes `"start"`, `"live"` (the default) or a cursor;
a cursor still resumes after a module restart. A CANCEL frame ends the stream. An open
subscription does not poll: it reads the log when it starts, then waits on the session's
change signal, which the writer raises after each commit that appends events.

## Storage and rollback

Runner records live in a store namespace of their own, `harness_runner` (version 2),
which `--migration-chains` reports. A build that predates it ignores the namespace, so
rolling back to such a build keeps the store openable.
Version 2 adds the frozen host prefix in its own table, so changing run records
does not rewrite that text. A version-1 runner is not a rollback for version 2.
`probes/test_rollback_floor_check.py` pins both directions. A send's prompt is kept in
the runner's own records only until the receipt ledger holds it. When retention expires, the runner writes a
tombstone, erases the run records and the private host history, and keeps only ids and
digests.

The loopback-provider test `real_opencode1_frozen_system_and_fail_closed` runs
against both OpenCode 1.18.35 builds using `THALAMUS_OPENCODE_BIN`. It restarts
the runner and reopens the bridge's system-store handle while preserving the
live host; a separate unit test closes and reopens SQLite. Neither proves a
host relaunch after a full module-process restart: the existing manager still
refuses cross-launch native-session resume.
