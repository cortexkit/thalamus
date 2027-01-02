# The llm-runner surface

The `thalamus-harness` module serves the CortexKit `llm-runner/v1` role, as defined by
`cortexkit-role-llm-runner` (pinned at `=0.10.126` in `Cargo.toml`), for OpenCode 2,
Pi, Claude Code, and Antigravity sessions. This document says what it declares to each harness's
sessions and how this runner behaves where the contract leaves a choice; the contract
crate defines every op, member and code.

Every op is a `{method, params}` request on a session-bound management route. The
route's binding names the harness and session. The runner computes `session_ref`
from the module id (`thalamus-harness`), the harness and the session id in the
binding, never the folder. That id may differ from the host's native id for a
session created by a send. A reply is the contract's `{result: reply}` envelope;
a refusal is an error frame with the bare `{code, message, detail?}` body and
records nothing of the refused request. On a valid session route, a method the
bound harness does not serve is refused as `invalid_params` with
`detail: {field: "method"}`. See also the
[module management operations](module-surface.md#4-management-operations).

The runner is shared by every host (`crates/thalamus-harness-module/src/runner/`).
What it declares follows the harness of the session a route is bound to: its
`role.describe`, the ops it serves and the capability groups a send may ask for come
from that harness's lists in `runner.rs`, and the `role.describe` tests pin them.

## What `role.describe` declares

All four harnesses declare `head_backup`. A chat's `session.head` includes `backup`
when another computer has its backup (`elsewhere`), Engram or the runner refused it
without an automatic retry (`stopped`), or Engram has taken none of its waiting changes
for 15 minutes (`behind`), in that order. The member is absent when there is nothing to
report, including during a move or when the chat isn't backed up here. Its `since_ms`
is the refusal time, or for `behind` the time the producer first saw waiting work since
the last progress, even across a restart. The producer may see that work later than the
oldest waiting change.
`causes`, when present, use the same refusal codes as health. Backup status changes move
`updated_at`, not `history_version` or the message ordinals. They don't hold up sends or
runs and aren't shown to the model.
Samples: [`thalamus-head-backup-v1`](../crates/thalamus-harness-module/test-vectors/thalamus-head-backup-v1/).

Two optional groups describe how a runner handles spending:

- `card_withdrawal` is not declared. It would promise that when a run ends at a
  spending limit, the runner takes back its open approval question even after
  a restart. Cancelling does not have to wait for the card to disappear.
- `decision_accounts_only` (Claude Code and Antigravity): A run sent with
  `route_decision_id` can use only an account that routing granted for that run
  and decision. The runner can use a
  recorded grant until it expires. If routing is unavailable, the runner waits or ends
  the run without sending the request. OpenCode 2 and Pi do not declare this
  group. Their sign-in plugins can choose a login of their own.

| Member | OpenCode 2 sessions | Pi heads |
|---|---|---|
| major | `llm-runner/v1`, stability `alpha` | the same |
| ops | `role.describe`, `session.baseline`, `session.send`, `session.send_status`, `send.status`, `session.read`, `session.plan_view`, `session.history`, `session.outline`, `session.head`, `session.release`, `run.result`, `run.status`, `run.cancel`, `session.retract`, `session.subscribe`, `session.user_command`, `session.user_command_status`, `session.adopt`, `session.refresh`, `session.refresh_policy`, `session.flush_prefix`, `session.upload_begin`, `session.upload_append`, `session.upload_status`, `session.upload_commit`, `session.media_read`, `session.output_refs`, `session.output_ref_read`, `run.tool_calls`, `session.export`, `session.stop_all`, `session.promote`, `session.fork_prepare`, `session.fork_ask`, `session.fork_end` | `session.retract`, `session.user_command`, `session.user_command_status`, `role.describe`, `session.baseline`, `session.adopt`, `session.send`, `session.send_status`, `send.status`, `run.status`, `run.result`, `session.read`, `session.plan_view`, `session.head`, `session.release`, `session.history`, `session.outline`, `session.subscribe`, `run.cancel`, `session.refresh`, `session.refresh_policy`, `session.flush_prefix`, `run.tool_calls`, `session.export`, `session.stop_all`, `session.promote`, `session.upload_begin`, `session.upload_append`, `session.upload_status`, `session.upload_commit`, `session.media_read`, `session.output_refs`, `session.output_ref_read`, `session.fork_prepare`, `session.fork_ask`, `session.fork_end` |
| capabilities | `tool_routes`, `session_retention`, `structured_output`, `submit_streamed_siblings`, `plans`, `adopt`, `queue`, `steer`, `interrupt`, `interrupt_reason`, `retract`, `retract_own_send`, `send_status`, `run_status`, `run_awaits`, `held_calls`, `run_ops`, `run_usage`, `session_usage`, `finish_reason`, `step_events`, `run_cancel`, `run_cancel_by_interrupt`, `delivery_order`, `template_datetime`, `head_sender`, `head_backup`, `sender_succession`, `app_readers`, `transcript_reads`, `host_history`, `history_display`, `read_display_facts`, `client_message_id`, `streaming`, `live_events`, `run_cause`, `subscribe_lanes`, `session_outline`, `message_senders`, `send_ids`, `call_identity`, `run_tool_calls`, `attachments`, `media_only_send`, `media_refs`, `output_refs`, `saved_output`, `max_steps`, `max_output_tokens`, `temperature`, `no_tools`, `turn_directives`, `user_commands`, `rich_ui_stamp`, `system_text_default`, `retention`, `session_change`, `tool_versions`, `refresh_relaunch`, `plan_notes`, `plan_view`, `turn_end_word`, `head_selection`, `notices`, `message_marks`, `notice_with_speaks_for`, `notice_keep`, `tag_read`, `tag_read_history`, `history_intake`, `call_yield`, `notice_yield`, `held_release`, `scope_end_wait`, `stop_all`, `send_promote`, `fork_answer`, `admission_reports`, `tool_media_refs`, `fork_effort`, `block_order`, `reply_method`, `stopped_reply`, `answer_check`, `hook_plan_id`, `hook_structured`, `hooks_at_acceptance`, `pre_user_replace`, `serves`, `agent-data/v1`, `harness_move`, `ordered_hook_phases`, `causes`, `service_tier` | `tool_routes`, `plan_notes`, `head_sender`, `head_backup`, `turn_directives`, `rich_ui_stamp`, `system_text_default`, `run_usage`, `session_usage`, `retract`, `retract_own_send`, `interrupt`, `user_commands`, `streaming`, `retention`, `session_retention`, `max_steps`, `max_output_tokens`, `temperature`, `no_tools`, `plans`, `adopt`, `queue`, `attachments`, `media_only_send`, `media_refs`, `send_status`, `run_status`, `run_awaits`, `held_calls`, `run_ops`, `transcript_reads`, `host_history`, `history_display`, `app_readers`, `sender_succession`, `read_display_facts`, `client_message_id`, `finish_reason`, `step_events`, `structured_output`, `submit_streamed_siblings`, `live_events`, `run_cause`, `subscribe_lanes`, `session_outline`, `live_ids`, `message_senders`, `send_ids`, `steer`, `send_promote`, `run_cancel`, `run_cancel_by_interrupt`, `delivery_order`, `template_datetime`, `session_change`, `tool_versions`, `refresh_relaunch`, `call_identity`, `run_tool_calls`, `notices`, `message_marks`, `notice_with_speaks_for`, `notice_keep`, `tag_read`, `tag_read_history`, `head_selection`, `call_yield`, `notice_yield`, `held_release`, `scope_end_wait`, `stop_all`, `admission_reports`, `interrupt_reason`, `fork_answer`, `plan_view`, `turn_end_word`, `tool_media_refs`, `output_refs`, `saved_output`, `fork_effort`, `block_order`, `reply_method`, `stopped_reply`, `answer_check`, `hook_plan_id`, `hook_structured`, `hooks_at_acceptance`, `pre_user_replace`, `serves`, `agent-data/v1`, `harness_move`, `ordered_hook_phases`, `causes`, `service_tier` |
| `delivery_order_modes` | `tool_result`, `turn_system_cleared`, `steer`, `idle_start` (`turn_system` in place of `turn_system_cleared` only with `runner::TURN_SYSTEM_CLEARED` off; see Sends and runs) | the same |
| `service_tiers` | `openai.chatgpt_responses`: `fast`, `ultrafast`; served level `unknown` | the same |
| `service_tiers_by_provider` | `openai`: as above; `openai-platform` on `openai.responses`: `fast`, `ultrafast`; `anthropic-platform` on `anthropic.messages`: `fast`; served level `unknown` | the same |
| `max_bytes` | default 1 MiB, maximum 3 MiB | the same |
| `session_capabilities_from` | `admission` | the same |
| `retention` | `max_seconds` 31,536,000 (one year), `delete_within_ms` 300,000 | the same; a listed head refuses a send's `retention` |
| `fork_idle_s` | 600 | 600 |
| `step_events` | `{granularity: "per_completed_step", history_key: "harness"}` (see [Step hints](harness-session-events.md#step-hints-stepfinishedv1)) | the same |
| `step_hooks` | `["pre_user", "pre_tool", "post_tool"]`, with the capability `ordered_hook_phases` | the same |
| `extensions` | `["harness.host_start"]` | none |

Claude Code has the OpenCode 2 base declaration above with one fewer operation
(`session.export`) and three fewer capability groups (`refresh_relaunch`, `history_intake`,
`service_tier`).
Its delivery modes use `turn_system`, not `turn_system_cleared`.

For all four harnesses, the running module appends these operations and capability groups to the
lists above and to Antigravity's lists below:

| Common additions | Declared names |
|---|---|
| Additional operation | `session.hold` |
| Additional capabilities | `wait_for_account`, `session_hold`, `on_spend_limit`, `turn_end_stamp` |
| Since 0.1.5 | `mid_run_model` with the operation `session.model_change_costs`, `spend_check_wait`, `spending_unsettled`, `follows_folder` |
| Since 0.1.8 | `selected_turn`, `other_key_at_limit` |
| Spending groups on Claude Code and Antigravity | `decision_accounts_only` |

Every host's description also carries a `harness_move` member (llm-runner §9.29). It
lists the moves between this runner's own harnesses that the module makes with its
`harness_move` operations: OpenCode 2 to Claude Code and back, and OpenCode 2 or Claude
Code to Antigravity. Its `exports` and `imports` list the harnesses that can send and
receive a chat as a package. Agent Coordination offers a destination harness only when
the pair is listed.

The description carries `sealed_history: {store: "thalamus-harness", reads: ["thalamus-harness", "broca"]}`
with its group: it also opens the sealed files that Model Runner wrote. Its `formats` names
every format that this version can read in each store, and `session.head` (`sealed_formats`)
and the freeze answer name those that a chat's own files need. They leave the names out when
the files can't be read just now, and Agent Coordination then offers no move to another
runner. `reply-section-signs/v1` among them stands for the text of imported replies: the
runner keeps each as the source served it. A chat needs it when one of its replies has a
section sign of its own ("§ 433 BGB"), which a runner without the name would take out. `exports` and `imports` name OpenCode 2, Claude Code, Pi and Antigravity
([recorded answer](../crates/thalamus-harness-module/test-vectors/thalamus-sealed-history-describe-v5.15/)).
It lists `harness_move.freeze`, `harness_move.export`,
`harness_move.import`, `harness_move.abort`, `harness_move.package_page`,
`harness_move.media_page`, `harness_move.release_package`, `sealed_history.leave`,
`sealed_history.release_part` and `session.install_view`. They serve the pairs in `within`,
which includes OpenCode 2 to Pi and Claude Code to Pi: Pi takes a chat only when its
closed messages stay in sealed files. They also serve Antigravity to OpenCode 2, Claude Code
or Pi and Pi to all three, which `within` doesn't list yet;
see [the module surface](module-surface.md#moves-that-leave-sealed-messages-behind).

A freeze with a `move_id` answers `idle: true` once nothing runs any more. An accepted send
whose delivery list has no `idle_start` doesn't keep the chat from it (llm-runner §9.29.3,
`waiting_sends`): such a send only rides on a turn that something else starts. It is counted
in `queued`.

- From `idle: true` on it stays `pending`, and it isn't handed to the harness, also not on a
  turn that the harness starts by itself. A `session.promote` of it is refused
  `session_moving`. `session.send_status` and `session.retract` answer as before; from
  `harness_move.import` on, a retract is refused `session_moving` until an abort.
- After `harness_move.abort` it waits on for the next turn. An expiry ends it as usual.
- When the destination starts, the write that marks the chat as left ends it `not_delivered`
  with reason `session_moved`, or `expired` if its expiry has passed. The sender gets the
  notice, and `session.send_status` on the left session keeps that answer.

A send that lists `idle_start` holds the chat while it is queued. So does one whose handover
to the harness has begun, until its outcome is known, and one that a `session.promote`
moved into a turn. A freeze must name a move and request sealed history. If the messages
can't be sealed, the freeze names the reason and does not keep the chat held.

After a restore from a backup, the coordinator can repeat the end of a switch. It uses
`sealed_history.leave` when the destination exists. The source can then be left even if
the backup was taken before its freeze, provided the session hasn't changed, nothing
keeps it busy, and no other move holds it. Confirming a leave that was already in the
backup also makes it final on this computer.

If the destination is missing, `harness_move.abort` with the original `move_id` can
reopen an unchanged source that the backup held as left for another module, so long as
no leave was accepted since the restore. An abort with the original id still refuses to
undo a started switch between harnesses here.

When the coordinator's backup didn't know the switch at all, it uses an id beginning
with `restore:` on the session it still owns. This ends a harness move's hold on an
unchanged restored source. If the switch was local, the newer sessions are left, not
deleted, and the old one writes a new sealed part after the prefix that the move froze.
It doesn't change the shared part that the newer sessions wrote. The shared part can't
be released while the reopened session needs it. A move between computers is not a
harness move and isn't changed by this call.

An abort that reopens a source left in the backup answers `{"lifted":"left"}`; a
`restore:` abort that lifts a freeze answers `{"lifted":"frozen"}`. Otherwise the
answer is `{}`. As before, the request key replays the answer. If the reopened session
hasn't got its harness data on this computer yet, it answers `session_restoring` until
they are back, just as a restored session that was never held does.

Antigravity sessions declare less. Their ops are `role.describe`,
`session.baseline`, `session.send`, `session.send_status`, `send.status`,
`session.read`, `session.plan_view`, `session.history`, `session.outline`, `session.head`,
`session.subscribe`, `session.refresh`, `session.refresh_policy`, `session.flush_prefix`,
`run.result`, `run.status`, `run.cancel`, `session.adopt`, `session.retract`,
`session.promote`, `session.stop_all`, `session.release`, `run.tool_calls`,
`session.fork_prepare`, `session.fork_ask`, `session.fork_end`, `session.upload_begin`,
`session.upload_append`, `session.upload_status`, `session.upload_commit`,
`session.media_read`, `session.output_refs`, `session.output_ref_read`,
`session.user_command` and `session.user_command_status`. Their
capabilities are `tool_routes`, `plans`, `adopt`, `structured_output`,
`submit_streamed_siblings`, `queue`, `steer`, `send_status`, `run_status`,
`run_awaits`, `held_calls`, `run_ops`, `run_cancel`, `run_cancel_by_interrupt`, `delivery_order`,
`transcript_reads`, `host_history`, `history_display`, `read_display_facts`,
`call_identity`, `app_readers`, `session_change`, `plan_notes`, `tool_versions`,
`plan_view`, `turn_end_word`, `head_selection`, `step_events`, `run_usage`,
`session_usage`, `message_marks`,
`notice_with_speaks_for`, `notice_keep`, `notices`, `call_yield`, `notice_yield`,
`held_release`, `scope_end_wait`, `client_message_id`, `retract`, `retract_own_send`, `send_promote`,
`interrupt`, `interrupt_reason`, `stop_all`,
`send_ids`, `head_sender`, `head_backup`, `sender_succession`, `template_datetime`,
`system_text_default`, `rich_ui_stamp`, `streaming`, `live_events`, `run_cause`, `subscribe_lanes`,
`session_outline`, `message_senders`,
`run_tool_calls`, `finish_reason`, `max_steps`, `max_output_tokens`, `temperature`, `no_tools`,
`turn_directives`, `user_commands`, `tag_read`, `tag_read_history`,
`admission_reports`, `retention`, `session_retention`, `fork_answer`, `attachments`,
`media_only_send`, `media_refs`, `tool_media_refs`, `output_refs`, `saved_output`,
`reply_method`, `stopped_reply`, `answer_check`, `block_order`, `hooks_at_acceptance`, `hook_plan_id`,
`hook_structured`, `pre_user_replace`, `ordered_hook_phases`, `serves`, `agent-data/v1` and
`harness_move` and `causes`. With `app_readers`, the modules a plan
names in `readers` (Chat Views, say) may read the session's head, its raw and display pages, a
run's status, result and tool calls, and its subscription; any other module is refused
`scope_owner_mismatch`, and a reader may not send. The delivery modes are `tool_result`,
`steer` and `idle_start`. `max_bytes`,
`session_capabilities_from`, `retention` and `session_retention` are as above. Its
`extensions` are `["harness.host_start"]`, which with `session.adopt` starts a head moved
here. Its `step_events` and `fork_idle_s` are as above. Its `step_hooks` are
`["pre_user", "pre_tool", "post_tool"]`, and it declares `ordered_hook_phases`,
`hook_plan_id`, `hook_structured`, `hooks_at_acceptance` and `pre_user_replace`. The
`pre_user` hooks run on every message, also on one that goes into a running turn.

These work as on the other hosts, with what is particular to Antigravity:

- **Withdrawing and "Send now".** A waiting message can be withdrawn until the agent has it.
  For one that goes into the running turn, that is when the model request it goes in front
  of is held: from then on `session.retract` answers `already_started`, since the agent's
  turn is being stopped for it. `session.promote` makes a queued message such a one.
- **Part numbers** (`tag_read`). The gateway numbers a request only in a chat whose plan names
  a compaction provider, and records each number before the request goes out, so any other
  number is `unknown_tag`. A message the agent has emptied since is served with its original
  words, from the module's saved copy.
- **A run's calls** (`run.tool_calls`) are rebuilt at each read from the agent's stored steps
  and the tool server's records. A call the module never sent to a tool is `not_executed`.
- **An interrupting message** stops the turn with the agent's own cancel and starts its own
  turn once the agent says the stopped one is over. A message that was waiting to go into the
  stopped turn starts a run of its own after the interrupting one.
- **Live events.** A run's `run_started` comes before anything else of the run. The host holds
  the first words until the runner has stored that start, and drops them, with a log line, if
  the turn ends without one. Each stored step of a running turn is announced with
  `message_started` and then `message_finished`, tool results as steps of their own; a call's
  `tool_started` follows its step.
- **When Google can't answer.** The gateway asks again itself after a lost connection, an HTTP
  408, 429 or 5xx: up to eight times over two and a half minutes, or at the time Google names
  if that is at most two minutes away. The run shows this as a provider retry wait. After the last
  try, or at once for any other refusal, the run ends with Google's status and words. Across
  all four harnesses, a provider safety refusal that ends the run is `permanent` with code
  `content_filter`; its `content_refused` cause names the subject when known. Google has eleven
  minutes from the end of the upload to its first byte. A request that it left without an
  answer for so long isn't sent again, nor to a second host, and its billing row has no counts.
  A connection that breaks is another matter: the request is asked again even if all of it had
  gone out, because the answer is lost either way. Google can then count both.
- **Long chats.** The agent sends its whole history with every request until it writes its own
  checkpoint. Past 12 MiB (64 MiB without a compaction provider) the gateway reports a nearly
  full context to it, so that it writes one. With a compaction provider the model never sees
  that checkpoint, since the gateway puts every message back; without one it reads the
  agent's summary from then on. A request over
  128 MiB ends the run, and the error says that the chat is too large.
- **The model's thinking** isn't served yet: neither live nor in the stored pages
  (`runner::thinking::SERVED` is off until the llm-runner contract allows the two additions
  named here). Turned on, it streams as `reasoning_delta` under part `thought`, comes first in
  the step's display row as a reasoning part of that name, and is beside the message of a
  `session.read` with `include_display_facts`, as
  `display_reasoning: [{part: "thought", before: 0, text}]`. There it counts towards
  `max_bytes`; an entry that fits one frame only without it goes without. The message itself,
  `session.entries` and the model's requests stay as they are.
- **`finish`** is Google's reason, which the gateway reads from the response each step stores.
  A step whose request another module instance forwarded has none. When Google cuts a reply at
  its output limit, the gateway tells the agent that the reply ended, since the agent would
  throw it away otherwise. Its words stay, a call that came whole before the cut runs, and a
  run that ends with such a reply is `completed` with `finish: "length"`. A reply cut before
  its first word, while the model still thinks, is thrown away: the agent asks again up to
  four times, and if every reply is cut, the run ends `error` with `finish: "length"`.
- **`generation.max_output_tokens`.** The gateway lowers the output limit of each request of a
  run to the send's, or to the one routing names with the run's account if that is lower. It
  never raises the agent's own. The requests that the agent makes for itself, for a title or a
  summary, keep theirs.
- **`tools: []`.** The agent declares three tools of its own in every request. In a session
  without tools the gateway takes them out, so no request has `tools` or `toolConfig`. A call
  that the model makes anyway is answered with an error and runs nothing. A run that asks for
  structured output in `submit_tool` mode is offered `submit_result` and nothing else, as on
  OpenCode 2 and Claude Code. In a session with tools, the plan's tools and those three stay.
  A tool that a newer agent declares beside them is taken out, and the log names it once.
- **"/" commands** (`user_commands`) are relayed from the session's owner alone. The agent
  shows no menu of them and never hears of one.
- **`stop_when.max_steps`** counts the model steps the agent stored for the run, before and
  after a restart that cut it. The tool
  server refuses the calls of the last allowed step unrun, and the gateway keeps the request
  that would follow them.
- **Expiry and `session.release`** erase the chat's folder: the agent's own files and the
  saved copy of its steps. Such a chat is billed by payer rows alone, which stay until
  Astrocyte has read them, so the folder waits for no reader. An agent's head on Antigravity
  is backed up as on the other harnesses, so its `retention_policy` may ask for `backup: true`.

Samples: [`thalamus-antigravity-parity-a-v1`](../crates/thalamus-harness-module/test-vectors/thalamus-antigravity-parity-a-v1/).

A steer reaches an Antigravity run after the tool calls that are running. Google's agent
takes no message during a turn, so the module's gateway keeps back the model request that
follows the finished results: nothing goes to Google, and no account, spending check,
billing row or model step is counted for it. The host ends the agent's turn there and sends
the steer as the next prompt. The next model request carries the whole results and then the
steer as a user message of its own.

- The run stays the same: it ends once, and its usage covers all of it. The steer's receipt
  is `as: "step"`, naming the message, once the agent has stored it.
- Several steers go in order, with no model request between them.
- The running calls that can hand back are asked to, as on the other hosts (`call_yield`,
  `notice_yield`), so a person's or an urgent message goes in within seconds. It waits for
  every other running call to end.
- A steer that finds no later tool call, because the model is writing its last answer,
  starts a run of its own when that run ends (`as: "turn"`). Others left with it join that
  run. The same holds for a steer whose run was stopped before the agent got it. A steer
  sent with a delivery list goes back to the queue instead, where `idle_start` can start it.
- A module restart cuts the running run, which [goes on by itself](#runs-cut-by-a-restart).
  A steer the agent had stored isn't sent again, and one it hadn't joins the resumed run
  after the finished tool results.
- A steer that expires while the tool call runs isn't given to the agent and reads
  `expired`.

Samples: [`thalamus-antigravity-steer-v1.2`](../crates/thalamus-harness-module/test-vectors/thalamus-antigravity-steer-v1.2/),
with an app's reads; [`v1`](../crates/thalamus-harness-module/test-vectors/thalamus-antigravity-steer-v1/)
holds the first recording.

A send whose list names `tool_result` goes to an Antigravity chat's model with a plan tool's
result. The agent keeps what the module's tool server answers and repeats it in every later
request, so the tool server puts the text at the end of the answer, in the form the other
hosts use, and nothing adds it again.

- **When it counts as delivered.** Once the agent has stored the result that ends in the text.
  Until then the send is `pending`, and it can't be withdrawn any more
  (`already_started`), as the agent may have it. If the call ends without storing the answer
  (it was stopped, or the agent or the module ended), the send waits again. The runner's record
  says which call to look at, and the agent's stored step what became of it, so a restart
  neither loses a send nor repeats it.
- **Room.** The agent shortens a result over 10,240 bytes, or 49,115 bytes for a failed one,
  and would cut the text off. The tool's own result is never shortened for a send. One that
  doesn't fit takes the next mode of its list at the next model request, and so does one that
  waited through a round of calls without a plan tool. Results with a picture carry none.
- **Reads.** `session.read`, `session.history` and `session.entries` show the tool's own words,
  and name the send in `notices` (in `delivered` on an entry's part). The notice stands on the
  message that holds the result, which follows the reply that made the call.
- `turn_system` is not declared.

Samples: [`antigravity-notices-v1`](../crates/thalamus-harness-module/test-vectors/antigravity-notices-v1/),
with a call handed back.

An Antigravity chat takes PNG, JPEG and WebP pictures with a message; any other type is refused
`media_unsupported` at `session.upload_begin`. A message needs words. A picture sent during a
turn goes in with its message.

- **Where they are.** The agent keeps a person's picture as a file in the chat's folder, and a
  tool's small one in the step of the result. A tool's large picture has only a file, too. The
  runner stores no bytes: when it takes a step in, it writes one row per picture with its type,
  size, dimensions and SHA-256 (`harness_runner_step_picture`). Every read of the bytes checks
  that SHA-256. If a file is gone, the chat still reads the same, and `session.media_read` serves
  the upload the message was sent with, or answers `unknown_media`.
- **What differs from the upload.** The agent makes a person's large picture smaller before it
  stores it. Readers then get that picture and its digest, because the model sees it.
- **Reads.** A person's picture is an `inlineData` part after the text. A tool's stand in
  `functionResponse.parts`, in the tool's order, and are the `files` of the result's display row
  and the `attachments` of the call's part in `session.entries`. A plain read has markers
  instead, `media: "blocks"` the bytes, and the reference reads the references. `digest` and
  `part_digests` cover the bytes in every one of them.
- **Paths.** The agent ends a result's text with one line per picture that names its own file.
  No reader, package or sealed file gets these lines, and the model doesn't either. A line that a
  tool wrote itself stays, whatever it looks like.
- **What the model gets.** The gateway adds a tool's large picture to the result, where the agent
  sends only the line. It puts the limits of the Model Catalog on each request as on Claude Code.
  For a model without one, a request holds at most 14 MB of picture bytes: a picture that would
  pass it takes the oldest ones out, down to half, so that old messages seldom change. Each one
  left out is named by a `[media not shown: …]` note, as is one whose type Google's models don't
  take or whose file is gone.
- **Older messages.** A step stored before the module kept these rows is served, and sent to the
  model, as it was then.
- **Failed results.** The agent keeps only the text of a failed tool result, so its pictures are
  lost.
- **Harness switches.** A chat brings its pictures and takes them along, in the package and in the
  sealed files with their bytes.

Samples: [`antigravity-pictures-v1`](../crates/thalamus-harness-module/test-vectors/antigravity-pictures-v1/).

An Antigravity session takes a plan change (`session_change`) under every rung, and under
`notes_until_rebuild` (`plan_notes`). A change waits for a run whose first request rebuilds
the prompt anyway, by the rules under [Plan changes](#plan-changes-session_change): another
model, a new view that changes the head of the chat, a flush, and, in a chat with a
compaction provider, an effort change that loses the model's cache. Until then every
request keeps the bytes of its tools and system text, after a module restart too. Three
things differ from the other hosts:

- The agent reads its tool list before it builds a run's first request, so the module
  decides from the request it foretells. A view that the compaction provider hands over
  before the run counts. One that only comes while that request is made doesn't: the change
  goes on waiting, and under `on_next_view` it applies at the next run.
- There is no `mid_run_apply`. A point reached inside a run changes nothing in that run.
- No plan note is ever written: a request to Google has no place inside the chat for the plan
  owner's words. A tool that a `notes_until_rebuild` change removes is refused at the call
  from acceptance on, with the removal sentence, and an added one comes with the change.

`cache_lapsed` never happens here, since Google states no lifetime for its cache. A
compatible new version of a tool (`tool_versions`) comes at the same points.

A change goes on the running agent at that run's start, before the prompt; the agent's
process and conversation id stay the same:

- Tools: when the change's tools differ from those the agent listed, the module's
  plan-tool server lists the new ones and the agent's MCP config names them, and the
  agent is sent `notifications/tools/list_changed` on each of its MCP connections. The
  prompt waits until every connection has listed the tools again, plus a short settle,
  within the bound the first prompt of a session has. An agent that doesn't list them in
  time gets back the tools it had, the change stays pending with the reason recorded,
  and the run ends `error` (`host_relaunch_failed`, reason `plan_tools_unlisted`)
  without its prompt being sent.
- System text: the agent keeps the text its session started with, which its custom
  agent file holds for the session's life. The gateway renders the plan in effect's text
  in its place in every request's `systemInstruction`, byte for byte, leaving Google's
  wrapper sections and the agent's `<mcp_servers>` section as the agent wrote them. A
  request whose system text doesn't hold the start text exactly once is refused, and its
  run ends `error` (`step_refused`, reason `plan_render_failed`).

A change that keeps the system text and the tools leaves the request bytes as they were.

A changed model or effort (`head_selection`) holds from the next run on: the module starts
the agent's process again on the new model and resumes the same conversation. It refuses
a model its Antigravity release doesn't serve, and an effort the model doesn't have.

`session.plan_view` lists the plan's tools in the frozen plan's order, which is the order
the agent declares them in, and names the newest planner request the gateway forwarded.
Samples: [`thalamus-antigravity-plan-changes-v1`](../crates/thalamus-harness-module/test-vectors/thalamus-antigravity-plan-changes-v1/),
recorded while these sessions took changes only under `immediately`: the two refusals in it
no longer happen.

OpenCode 2 and Pi declare Fast and Ultrafast for a ChatGPT sign-in and for an OpenAI API key
(`openai-platform`), and Fast for an Anthropic API key (`anthropic-platform`): by provider in
`service_tiers_by_provider`, and in `service_tiers` for the ChatGPT wire alone. A Claude
subscription has no faster speed. Standard is the default and does not need a declaration.
Claude Code and Antigravity do not declare speed choices. A `role.describe` request
without a harness gets the union of speed levels across the hosted harnesses.
Fast goes out as `service_tier: "priority"` to OpenAI, and as `speed: "fast"` with the beta
`fast-mode-2026-02-01` to Anthropic. A provider that refuses the speed ends the run with
`provider_code: "service_tier_unavailable"`, class `permanent`, and its own words; the run
isn't sent again at Standard.

On every harness, `retract_own_send` lets a submission's recorded sender
withdraw it before it starts, using the caller's daemon-attested identity and
the pending reply's `submission_id`. Session owners can still retract any
pending submission, including older ones that have no recorded sender.

A legacy `delivery: "queue"` send (or an absent delivery) behind an active turn waits
in the runner as `["idle_start"]`, answering `pending` with a `submission_id` and no
run yet, and starts its own turn once the active turn ends. On OpenCode 2 and Claude Code,
idle and first legacy sends keep their immediate start and run identity; Pi also uses the
internal ordered queue for idle legacy sends. `send_promote` (`session.promote`, "Send
now") is built on this queue and declared on every host. It moves a queued send into
the active turn at its next step; if that turn ends before the step, the send starts the
next turn instead, and a send already delivered is answered `delivered` without advancing
its run or transcript.

Every host declares `serves`. A `role.describe` with `{"serves": true}` also answers the
providers and models the module can run, by harness (llm-runner 0.10.0): OpenCode 2
lists the models the shared server's catalog offers for each provider it drives. For
Claude subscriptions, Opus and Sonnet 5.6 require an active Anthropic sign-in plugin
at version 2.27.0 or later. Hosted Pi lists only the IDs in its own inventory, including
for Anthropic. Until the first successful read after startup or an installation change,
Pi lists no models. A failed refresh keeps the last list for that installation. A
successful empty read clears it. A sign-in extension can signal that its first model
discovery is pending. Only then does Thalamus wait, within the inventory read's existing
deadline. A ready notice
invalidates the cache and refreshes the list when it comes from the attached head the
catalog is using. Without a running Pi there is no such refresh signal; the catalog does
not start a Pi periodically to check for changes. Claude Code lists `anthropic` plus each
active vault gateway account that serves Anthropic models. It excludes Opus and Sonnet
5.6 until the executable reports Claude Code 2.1.354 or later. A harness left out of
the answer is not read yet; an empty list means it serves nothing. `absent` stands beside
the lists, also when it is empty, and says why no program can run for a harness (llm-runner
0.10.83): `not_installed`, `switched_off` (the settings switch it off, or the deployment
file), `broken` (a program is there and can't be used on this computer; `harness.status`
has the reason) or `not_allowed` (a company's settings on this computer keep CortexKit from
running it; a message to such a chat is refused with what they say). An empty list without a reason there means that the harness runs and no
login fits it, or that it waits until somebody needs it. For OpenCode 2, after its plugins
settle, the runner waits up to a minute for all enabled, supported providers to list
models, except a provider whose sign-in plugin the vault holds no login for. It can publish a partial list at that point if a catalog read succeeded, or
retry a failed read later. The answer's `generation` changes whenever a list does. A
describe without the flag is unchanged.

On OpenCode 2 and Pi, `openai-platform` and `anthropic-platform` are paid API-key
providers registered by claustrum-auth. Each advertises only the model IDs the host
reports under that name. Routing keeps the provider names distinct from ChatGPT
(`openai`) and Claude (`anthropic`) subscriptions even when they share a model ID; it
does not fall back between them. Paid routes use `openai.responses` (Pi API
`openai-responses`) and `anthropic.messages` (Pi API `anthropic-messages`), respectively.

Legacy queue records persisted by older builds keep their original host handoff;
promoting one still answers `delivered`, never resending words that may already have
reached the host. This compatibility edge lasts only while those old sends wait across
an upgrade. Follow `session.send_status` for their actual receipt.

The module also serves the `compaction-runner/v1` ops (`session.entries`,
`session.apply_view`, `session.applied_view`) to a session's own compaction provider
(see [Compaction](#compaction)). A group joins a host's list only once that host serves
it end to end; anything else is refused when a send or plan asks for it.
OpenCode 2 and Pi advertise `session.export` in `ops` as a Thalamus-specific
operation outside the llm-runner contract (see
[Moving a head to Broca](#moving-a-head-to-broca-sessionexport)). `thalamus-harness` adds
`cache_policy` to an OpenCode 2 or Pi session's capabilities only while its configuration
lists, for that host, a provider whose auth plugin reads the policy, which none does by
default, and to every Claude Code session's capabilities while its host runs (see
[Session cache policy](#session-cache-policy-cache_policy)). It adds `restart_survival`
for a session whose host is kept across a module restart: an OpenCode 2 session or a
hosted Pi head, while the module's `carry_containment` setting is on (the setting that
keeps hosts running through a restart; see the [module surface](module-surface.md)). A
Claude Code session never declares it.

Each host also adds `fork_tools` to the capabilities when its `fork_tools` setting is
enabled. The `fork_tools` member lists providers with their framing placement.

Every host declares `tool_versions` alongside `session_change` and `live_events`. They install compatible newer tool definitions at run-start reconcile
points, report default-provider major-version and schema refusals (`tool_major_changed`,
`tool_schema_changed`) as `tool_changed` on `session.subscribe`, one per refused call, and
accept `session.refresh` with `refetch` to reload named providers. On Claude Code a
version keeps the tool's name, so the run's first request carries it: the gateway renders
the new definition, and the module's tool lane runs the call on it. A plan change that
adds a tool still reaches Claude Code only one run after its point is reached, since it
calls only the names it listed. So Claude Code doesn't declare `refresh_relaunch`, which
promises that a change to the host's own tool set applies at its point by restarting
the host.

### Claude Code citations and marks

Claude Code declares the five groups a citation reader needs: `tag_read`,
`message_senders`, `message_marks`, `client_message_id` and `read_display_facts`,
as well as `notice_with_speaks_for` and `notice_keep`. `session.read {tag, call_key}`
is an owner-only selector on the session's plain route, not a page request. Its
`call_key` is `<provider message id>/<tool_use id>` for a call this runner dispatched.
The answer is `{entry, part}`: an ordinary read entry with display facts always on,
and the zero-based stored top-level part index the tag named. The runner reads the
message bytes from Claude Code's session file and joins the send receipt for its
sender, client message id and marks; none of those facts changes the stored body.

Resolution uses the numbers and shown-number set the gateway already recorded for
the citing call's request under its compaction view, never today's view. An unknown,
foreign or removed call is `unknown_call`; a number never assigned or not shown to
that call is `unknown_tag` (with `detail.cause: "numbers_unknown"` when its historical
number cannot be placed). Other callers are refused `scope_owner_mismatch` before
lookup. Without a compaction provider the gateway forwards unnumbered messages as
before; declaring `tag_read` does not add numbering to that path. Reader samples
from real Claude Code 2.1.318 are in
[`claude-code-attest-v1`](../crates/thalamus-harness-module/test-vectors/claude-code-attest-v1/).

### Reply links to earlier messages

OpenCode 2, Pi and Claude Code declare `tag_read_history`. On the session owner's
plain route (not a flow- or run-scoped route), use
`session.read {tag, call_key, window: "history"}` to link a reply
to a part on the session's active path when the citing request was rendered, even
if that request did not show the part or a compaction cut hid it. The answer has
the same entry, part index, display facts and host attribution as a request-window
read. An absent `window` and `window: "request"` both require the part to have
been shown to the citing call; use that window for quotations and verified words.

History lookup does not use a number's later assignment after an undo. It refuses
`unknown_tag` for a number above the citing render's numbering, an imported or
transferred source number, or a part a later undo removed. If the number lies in
a stretch whose part numbers cannot be established, the refusal adds
`detail.cause: "numbers_unknown"`.
Foreign, imported, or undone calls still refuse `unknown_call`. An unknown window
value, or an explicit `window` on a runner without `tag_read_history`, refuses
`invalid_params` naming `window`.

Reader samples: [`thalamus-tag-read-history-v1`](../crates/thalamus-harness-module/test-vectors/thalamus-tag-read-history-v1/).

## Sessions

- **Folder and scope.** A new session takes its folder from the route's scope stamp
  (`workdir`). A route with no scope stamp is refused
  `invalid_params {field: "scope", problem: "scope_required"}`, and a stamp without a
  folder `problem: "workdir_required"`. Only the owner of a plain scope, one that names
  no flow or run, may start a session under that scope. OpenCode 2 refuses creation of a new
  native session if the scope's folder cannot be resolved. It checks before admitting
  the plan, and again before creating the native session. A missing folder does not
  prevent attaching to an existing OpenCode 2 native session. Claude Code requires the
  folder to resolve when registering the session with the host, and Pi when it starts for the
  chat. For Pi a file in the folder's place counts as a missing folder. A folder refusal is
  `invalid_params {field: "scope", problem: "workdir_missing", path}`, where `path` is the folder.
  A message to a chat that this runner already has gets the same refusal, on every host, while
  the chat's folder isn't there. Nothing of the message is kept, and it can be sent again once
  the folder is back. A message that joins a running turn goes out, and a send that was
  recorded before is answered from its record.
- **A project folder that moved** (llm-runner §9.37, group `follows_folder`, every host).
  Before each turn the runner takes the `workdir` of the scope's newest epoch. If that is
  another folder, the chat goes on there: its program stops, its files move along, and the
  turn starts in the new folder. A turn that is running stays where it began. Another
  spelling of the same folder, for example through a link, moves nothing. While the scope's
  folder isn't known, a message to an idle chat gets `transient`, and a queued one waits. A
  new folder that can't be opened is refused as above, with its `path`
  ([samples](../crates/thalamus-harness-module/test-vectors/thalamus-follows-folder-v1.1/)).
- **A model that no turn can run on** (llm-runner §12.1, every host). A message is refused as
  `provider_not_signed_in {provider, model}` when the credential vault answered and holds no
  active key or sign-in that the host would use for the provider, and as
  `model_unknown {provider, model}` when the host doesn't have the model. It is judged by the
  model that its turn would run on: its own, else the session's. As with the folder, nothing of
  it is kept, the same `send_id` works later, a message that joins a running turn goes out, and
  a recorded send is answered from its record.

  The vault's listing answers for a minute when it shows a login. When it is older, was
  overtaken by a notice of the vault, or shows none, the vault is asked again before the message
  is judged, for at most two seconds. A vault that doesn't answer refuses nothing. A model is
  unknown when the harness's `serves` list names its provider without it, when the host can't
  select it, or when the host says so at the launch. A list that is missing or doesn't name the
  provider says nothing, and neither does one that lacks a model which a running Pi offers.

  A message that waited is judged again when its turn starts. If no turn can run on its model
  then, it ends `not_delivered` with reason `start_refused`, and its run ends `error` before
  anything reaches the host, with class `permanent`, the same code as `provider_code`, and the
  same `detail`. The messages behind it go on. A plan that is
  being admitted is judged before the message and keeps
  `invalid_params {field: "plan.model", reason: "unsupported_model"}` in all these cases: at
  `harness.host_start`, at `session.refresh`, and on a send that creates a session.

  Reader samples: [`thalamus-model-unavailable-v1.1`](../crates/thalamus-harness-module/test-vectors/thalamus-model-unavailable-v1.1/).
- **A scope that ends** (`scope_end_wait`, every host). A scope can end and be registered
  again under a later epoch, and the daemon opens no route under the earlier one. The
  session and its live runs take the later epoch from any call of the owner. They also take
  it from the daemon: when a route of the session is refused with `scope_ended` or
  `scope_not_live`, the runner asks the daemon `scope.describe`, and opens that route once
  more if a later epoch is live. Nothing was sent on the refused route. The runner asks once
  at a time for each scope, and never on a turn whose routes open. While no epoch is live it
  asks again after 1, 2, 4 and 8 seconds, then every 15 seconds, as long as something wants
  a route or a run is live. Each answer is logged as `asked the daemon which epoch of a
  scope is live`. A later epoch whose stamp names a flow, a run or another agent isn't
  followed. If the daemon doesn't list `scope.describe`, the session waits for its owner's
  next call.
- **A run whose scope is gone.** A live run ends `error` once the daemon has named no live
  epoch for 60 seconds, with class `permanent`, `provider_code: "scope_ended"` and the
  message "This chat's access has ended. Send a new message to go on." The host's turn is
  stopped as `run.cancel` stops it, and the log line is
  `a run ended because its scope has ended`. The 60 seconds count only while the answers say
  `owner_synced: true` or `owner_configured: false`. An answer that says otherwise, or none,
  starts them again, so a run waits for an owner that hasn't registered its scopes since the
  daemon started.
- **OpenCode 2 workers.** The first `session.send` admits the session: the runner checks
  and fetches the plan (below), creates the native session and freezes the plan in its
  record. A send that would start a run is refused as `invalid_params` on `model` unless
  the send, the session's plan, its recorded model selection, or `opencode2.providers.model`
  supplies one. With `opencode2.worker_server` enabled, new worker sessions use the workers
  server; otherwise they use the heads server.
- **OpenCode 2 heads.** `harness.host_start {send_id, plan, model}` (llm-runner §9.5.1),
  a harness operation outside the role's ops that `role.describe` advertises in its
  `extensions`, starts the head for the native session the route is bound to and
  applies its plan. It records the caller as owner, writes no message and starts no
  run; `session.adopt` then confirms the same plan. An exact repeat replays the first
  reply, and an identical start sent while the first is still under way waits for it
  and replays its reply too: starts and sends of one session are taken one at a time.
  Claude Code heads start the same way. Listed Pi heads do not (their Pi attaches itself).
  Both operations take the applied plan or, while an accepted change still waits, that change's
  plan, and answer with the identity of the plan in the request; the change goes on waiting. Any
  other plan is `plan_drift`, with one exception: while the head's program is at rest, as after an
  archive, `harness.host_start` checks another plan like a refresh and accepts it as a change.
  An imported Pi head follows the [imported-head flow](module-surface.md#importing-a-chat):
  prefrontal calls `harness.host_start` after saving its view.
- **Refused starts.** A refused start records nothing. When the refusal comes after the
  host launched the session (Claude Code couldn't declare it for billing, say), the
  launch is undone: a host session the launch created is deleted, and one the host
  already held (a head moved in with its history) is left as it was, for the next start
  to take up.
- **Pi heads.** The module runs each listed head's Pi headless, and the Thalamus
  extension in it opens the session (see the
  [architecture](../ARCHITECTURE.md#a-pi-head)); the module asks core for its plan then.
  Core adopts it with `session.adopt` and the plan it answered.
- **Callers.** Session ops are the owner's, except where a frozen plan grants more: the
  plan's named senders may send and read send status, its named readers may read, and
  the session's compaction provider may read through its own route. With a `readers` list
  in the plan, even an empty one, `run.result` and `run.tool_calls` admit the callers of
  `session.read`, and a named sender for the runs that its own sends opened, not for a run
  it only steered. Without the list they stay the owner's.
  `role.describe` answers everybody until a plan carries the list. From then on it admits the
  owner, the listed readers, the compaction provider and the person's local tools; a module that
  only sends can ask under a session name that no chat has.
  An account named in `awaits.person.on` goes only to the owner, the listed readers and the
  person's local tools; everybody else gets the wait without it.
- **Model.** A send's model is `{provider, model, variant?}`; a provider the host does not
  load is refused naming `model`. A plan's model can select the model of later runs,
  and a send may name its own run's model (`head_selection`). OpenCode 2 also honors a
  model selected in the server's own interface. On Pi the selection starts as the model
  Pi reported at attach; the module tells Pi over RPC which model to use before each
  run's first prompt.

## Plans

A plan has the shape core's `PlanSpec` produces: `tool_items`, `system_text_items`,
`step_transform_items`, `composition`, `composition_digest`, and optionally
`compaction_item` and `fork_callers` (see [Forks](#forks-fork_answer)). Admitting one:

1. checks it without contacting any provider: known members, item encoding, duplicate
   providers, canonical composition order, that every listed provider appears in the
   composition, and the composition digest;
2. fetches each tool item's catalog from its provider with `tool.catalog`, under the
   route's scope, and checks the answer against the composition;
3. fetches the system-text items and joins them in plan order;
4. checks each step-transform item against its provider's declaration
   (`transform.declare`). A provider that can't be reached or doesn't answer in time
   refuses the plan as `fetch_unavailable {provider, reason: "timeout"}`. When the
   provider answered with a refusal, `reason` is `refused` and the detail also has `op`,
   `provider_code`, `message`, `field` when the provider named one, and `retryable`: with
   `false`, sending the same plan again can't help. An answer that isn't a declaration has
   the code `invalid_answer`. A preset that the provider doesn't know makes the plan
   `plan_stale`. The hooks `pre_user`, `pre_tool` and `post_tool` are served, and of
   `pre_tool` the phases `mutate` and `validate`. Any other hook or phase, and `ops` on
   `pre_tool`, are refused with the member's place in `plan.step_transform_items`. The
   user's grants are read from `plan.user_grants` and nowhere else; a malformed list is
   refused `invalid_params` naming that member. The runner takes a grant as it stands and
   doesn't ask the user about it. Of `pre_user`, only a provider with a grant and the
   plan's compaction provider may name `replace`;
5. refuses a `compaction_item` unless the host renders each step from a compaction view.

Admission and refresh leave unknown top-level plan members uninterpreted. Their JSON
values enter the plan's identity along with the known members. The runner stores that
identity and the fields it uses, not a copy of the input plan for readback.

The frozen tools are the session's whole tool surface: the host's built-in tools are
removed (OpenCode 2) or switched off (Pi). A later send that repeats the plan is a no-op;
a different plan is `plan_drift`.

### Tool names at the model boundary

Tool names belong to the plan. A name of up to 64 ASCII letters, digits,
underscores or hyphens, starting with a letter or underscore, goes to the model
unchanged. Other names get distinct aliases in the same grammar. Tool definitions
and runner-generated instructions use those aliases when addressing the model.

Calls are translated back before dispatch and hook matching. The tool provider,
run records, live tool events and display rows use the plan name; the served
`message` bytes and `session.entries` retain the host's spelling. The runner
derives aliases from the plan rather than storing them, including after a move
or backup restore.

Antigravity keeps its `mcp_thalamus_` prefix in native history, but leaves it off
in Gemini requests when the prefixed name would exceed 64 bytes. A long plan
name that itself starts with `mcp_thalamus_` is an exception: the returning name
is indistinguishable from an already-prefixed one.

### Remote tool calls (`tool_routes`)

OpenCode 2, Pi and Claude Code declare `tool_routes`. The owner enables routing
by sending a `routes` member on a head plan's tool item. Plans without that
member keep the same rendered tool definitions. Only tools marked `remote: true`
in the item's provider catalog gain the optional string argument, typically
`machine`. The description can point to a list of paired computers; the values
are not an enum in the schema. A plan with an invalid route or a routing argument
that clashes with a marked tool's schema is refused before admission.

A call without a machine, or with the value for this computer, uses the plan
item's provider. An unknown value is an error before dispatch. The runner strips
the machine from dispatched arguments and uses the original schema pin. A parts
result from a different computer ends with one text part, `Ran on <name>.`. A
provider error keeps its code and detail, with `Ran on <name>.` at the end of its
message. A schema refusal from that computer does not raise `tool_changed`, since
the default provider's tools did not change. The model's original arguments remain
in the transcript. `run.tool_calls` shows the stripped arguments, and tool-call
reads name the target in `dispatched_to` and include `tool_route: {argument, value}`
only for a non-default dispatch.

The runner records the resolved provider before sending, so recovery never follows
a changed machine mapping. Only `fed_*` codes are federation refusals. Only those
that prove non-delivery, such as `fed_not_sent` or `fed_peer_away`, permit retrying
a mutating call. The allowlist comes from Callosum fed-wire §8.8.1; `fed_partition`
and other unlisted federation codes do not prove non-delivery. A mutating call's
outcome is unknown in that case or when its route is lost. An explicitly pure call
is safe to retry, but a refusal returned to the running model does not trigger a
new automatic retry. The runner's own errors and federation refusals do not say
where the call ran.

Each daemon tool route uses its own connection. If the daemon ends a route, the
runner closes its connection once the last in-flight call settles, even if the
session still holds a reference to the ended route.

### A tool call while its provider is away

A call that comes while its provider restarts waits for it, and then runs once, under its own
key and schema pin. The model sees only a slower call. This holds for a call the provider
certainly never got:

- its route couldn't be opened, because the daemon refused it with a retryable code, didn't
  answer in time or couldn't be reached;
- the session's route had closed before the request was written to it;
- the daemon refused the request before forwarding it (`module_reloading`).

A request that may have been forwarded is never sent again. If its answer is lost, the call
ends `outcome_unknown`, or takes the result its provider kept.

The runner asks again after 1, 2, 4 and then every 5 seconds. It gives up at the first of
these limits:

| The daemon's refusal | The call waits |
| --- | --- |
| `expected_back: true` (also a stop for an update), or no verdict | until 240 seconds after the session's first refusal by that provider that no answer followed |
| `expected_back: false`, and the state is not `disabled` or `failed` | 60 seconds from the call's first such refusal. The daemon also says this of a module it is moving |
| `expected_back: false` with state `disabled` or `failed`, or reason `role_not_provided` | not at all |
| any code that isn't retryable, such as `unknown_module` | not at all |

The wait also ends at the call's own reply deadline. A call that wasn't sent by then fails
with `provider_unavailable`. A stop of the call ends the wait at once as `cancelled`. When the
module or the call's host starts to stop, the call ends at once as `call_not_run`, which says
that it did not run and is safe to repeat. A call on another computer (a `fed:` provider)
waits only while the daemon expects the provider back, and has no such end at its deadline.

A call that waited longer than a second, or failed as unavailable without being sent, leaves
the log line `a tool call's wait for its provider ended` with the provider, the tool, the
milliseconds waited, how it ended, and the code, state, `expected_back` and reason of the
last refusal.

### Picture types of a tool's result (`image_types`)

A call that a chat's model made names the picture types that this model takes in `image_types`,
for example `["image/png","image/jpeg","image/webp"]`. The tool's provider can then answer with
the smallest picture that the model takes. The list comes from the Model Catalog
(`capability.image_formats`) and is the one of the model of the chat's latest request, so after a
change of model in a running turn the next call names the new model's types.

The call carries no list when the catalog names none for the model, in a side question, and in
people's own OpenCode and Pi. It can also lack one after a restart of this module, until the
chat's next request. The provider then sends PNG or JPEG.

A chat can go on with a model that doesn't take a picture's type. Each request to it carries a
short text in the picture's place, and the recorded result stays as it is.

### Waiting for a running tool

When a provider advertises `call-keepalive/v1` and the runner opts in on the route,
the provider reports progress at least every 30 seconds. Only progress on the call
itself counts. After 90 seconds of silence the runner cancels the request and reports
`outcome_unknown`. It never repeats a call on that evidence.

For a tool without a declared reply limit, the hard limit is 24 hours with this
agreement and two minutes without it. Progress never extends an explicit limit or
a side question's deadline. If the provider replies that it has kept the call to
finish later, this wait ends. The separate rules for late results then apply.

### Plan changes (`session_change`)

The owner changes a session's plan with `session.refresh {plan, policy, generation}`.
The runner fetches the new plan's items as admission does and holds them as the
pending change. Its policy says when it applies: `immediately`, or at a reconcile point.
A full-prefix rebuild reconciles every deferred policy. At a run's first model request,
this includes a request that rewrites the prompt from the history's first message, starts
on another provider or model, or follows a proven cache lapse. For `on_history_rebuild`,
`on_next_view` and `notes_until_rebuild`, a run's first request that keeps no cached history also
reconciles, even if its first history message is unchanged. The deferred plan change
applies to that request. The other deferred policies do not reconcile for this
history-only case. Until then each request keeps the system text and tools in effect byte
for byte, so the provider's prompt cache holds. An undo or restore is not a
reconcile point by itself: it keeps the first message. `session.refresh_policy` moves the
change to another policy, and `session.flush_prefix` applies it at the next run boundary,
not between requests in an active run. On OpenCode 2 and Pi the plugin or extension
installs the new tools and system text in place at the first model request of the next run.
Pi and Antigravity use only this run-boundary path. The `on_next_view` rung, between
`on_history_rebuild` and `immediately`, also reconciles when a request renders a view
whose version is newer than the one the last request rendered at acceptance. A view
that only drops parts of earlier messages counts; a refused or deferred view doesn't
count until it renders. Send this rung
only when `session.baseline` lists it in `baseline.rungs` for every changed surface;
otherwise `session.refresh` and `session.refresh_policy` refuse `rung_unsupported`.
An existing session with the older standard rung list advertises the new rung after it
records a rendered view on this build. A session whose admission baseline advertises
`baseline.session_capabilities.mid_run_apply` can apply an eligible `on_history_rebuild`
or `notes_until_rebuild` change on OpenCode 2 or Claude Code at a later request of the
active run, when no cached history survives. Mid-run apply cannot add a tool name the
process does not already list, change step transforms or compaction, or make a required
tool change that needs relaunch. A change that touches neither tools nor system text
never applies mid-run: unless it must take back plan notes the model was already sent, it
waits for the next run's start under every rung and asks for no ride. The same rules apply to `on_next_view` on those hosts:
the runner tells the compaction provider that the surface changed (`compaction.ride`
with cause `surface_change`) and renders the newest view the provider left it. Pi instead
applies at the next run boundary when it first renders a view inside a run. Changes that need relaunch
also wait for a run boundary; fork and code-mode requests never apply the change.
The recorded rendered and acceptance versions survive restart. On OpenCode 2 and Pi,
the run-boundary change takes effect after the
plugin or extension confirms the install. A failed install leaves the change pending and
`session.baseline` reports the failure; a `required` change that fails ends the starting
run `error` with `host_relaunch_failed`.

A change may add a `compaction_item` to a session that has none. The item waits with
the rest of the change and applies at the same run start; from then on the session is
compacted by that provider (see [Compaction](#compaction)). Until it applies, the
provider is refused on its route as `compaction_not_permitted` with reason
`no_compaction_item`. Any other change to the item (another provider, preset or
`params`, or no item) is refused `invalid_params {field: "plan.compaction_item"}`. A
change to whether the session is interactive is refused on its own, as
`invalid_params {field: "plan", problem: "fixed_member_changed"}`. A plan naming a
compaction provider is admitted on OpenCode 2, Pi and Claude Code alike: each host
renders its steps from a compaction view.

The owner may also choose `notes_until_rebuild` (`plan_notes`).
A refresh must include a short `system_note` if its system text differs from the last
accepted plan, even if that plan is still pending. To decide whether to show a note to
the model, the runner instead compares with the applied plan plus delivered notes.
Undoing a delivered change appends a correction; undoing an undelivered change that
restores the applied surface sends no note to the model. Even an unchanged
surface waits if applying would retire a delivered note. The change waits for the
reconcile point as above. On a route that supports notes, the runner places a plan note
right after the next run's prompt, holding the owner's note and `Tool "{name}" is no
longer available. Do not call it.` for each tool the new plan drops. The note is a
runner record, never a stored message: every later
request, after a module restart too, carries it at the same place with the same bytes
until the change applies. A dropped tool's calls are refused with that sentence from
acceptance on, while requests still offer it. OpenCode 2.2.3 sends such a message to
the model as a system message only on Anthropic Messages to Claude Opus 4.8 and Claude 5
or later, and as a `developer` item on OpenAI Responses; on any other route it would
reach the model as the person's text, so there no note is sent and the change, to the
system text or to tools, keeps waiting for a reconcile point like any other. No age
forces a waiting change to apply. Pi would fold a system message into the
leading prompt, so on Pi anthropic-auth places the note in the request it signs.
If the runner cannot record the note on Pi's first request, it logs the refusal, lets
the request go out without the note and leaves the change waiting for the next run.
The Claude Code gateway uses the same Anthropic model rule as
OpenCode 2. It adds the note to Claude Code's system message after the prompt when
there is one, and otherwise places the note according to the provider's message-order rules.

## Sends and runs

- **`session_class`.** No host declares the group. A well-formed label is accepted and
  ignored: nothing stores, freezes or compares it, and a retry with another label is the
  same send. A malformed one (`null`, not a string, or outside `[a-z0-9_-]{1,32}`) is
  refused `invalid_params` naming `session_class` before anything is written.
- **`reasoning_mode` (llm-runner §9.3.7).** Only OpenCode 2 from version 2.6.0 on declares
  `persistent_reasoning`, for models used with an OpenAI API key (`openai-platform`) that the
  model catalog says take it (`capability.persistent_reasoning`). Each model request of the
  run then asks for OpenAI's 24-hour deadline, offers OpenAI's own clock and names no effort,
  and the model's timing items go back with the history. The next run is ordinary again unless
  its send names the mode. A reply that OpenAI cuts at the deadline ends its run `error` with
  `provider_code: "reasoning_deadline"` and stays in the chat. A tool result that comes after
  the deadline is refused by OpenAI, and the run ends with that error: nothing renews the
  deadline within a run. The send is refused before anything is stored:
  - as `invalid_params` naming `reasoning_mode` when it also names a `model.variant` (the
    effort), when the session has no tools (`tools: []`), or when it would join an ordinary run;
  - as `reasoning_mode_unsupported`, with `detail.class: "permanent"` and
    `detail.reasoning_mode` equal to the string as sent, for any other mode, model, sign-in
    (a ChatGPT one too), OpenCode version or harness. Thalamus never falls back to ordinary
    reasoning.

  Pi doesn't keep the timing items, which every later request needs. Claude Code and
  Antigravity run no OpenAI model.
- **Delivery modes.** `queue` (the default) waits in the module until the running turn
  ends. `steer` joins the running turn as the host's own steer, or starts a turn when
  none is running. `interrupt` stops the running turn as `run.cancel` does and starts the
  message as a run of its own. A tool call that runs at that moment is cancelled at once,
  without waiting for its provider to finish. On Pi, a call of the stopped turn that
  hadn't reached its provider yet is refused, and so is the turn's next model request,
  until Pi reports that the turn ended. A module restart in between doesn't lift that. A
  delivery list may put `tool_result` first: the send then rides the next tool result a
  model request carries and is served as a notice on the message holding that result, with
  no transcript entry of its own. A list may put `turn_system_cleared` first: at that same
  request, a send rendered from a plan template goes out as a turn note, a turn-scoped
  system message the session's Anthropic auth plugin places after that tool result and the
  provider clears at the next user message, once the plugin has reported that the
  request's model takes notes; otherwise the list falls through to its next mode. A note
  is also served as a notice on that message, with `delivered_as: "turn_system_cleared"`,
  and its live `notice_delivered` event carries the same `delivered_as`; a ride's event
  leaves the member out, which means `tool_result`. The plugins list every live note
  through the routing accessor's `turn_notes()`, except on a request to a model the auth
  plugin reported takes no notes, which leaves the note out.
- **A stopped run starts no tool call.** Once a stop of the running run is recorded
  (`run.cancel`, `session.stop_all` or an interrupting send), a plan tool call that hasn't
  gone to its provider is refused on every host with "The turn was stopped before the call
  ran.", for as long as the host still ends that turn. A call that its provider already has
  is cancelled. If a person stopped the run (`run.cancel` with `reason: "person_stopped"`,
  `session.stop_all`, or an interrupting message of the person's own), the provider is told
  first: `tool.withdraw` with the same `reason` goes out for each such call, also for one
  that waits for an approval, and the request is cut once the provider answered or after two
  seconds. A provider can then close the question that the call left open. Any other end of a
  run gives no reason. A provider that refuses the `reason` gets the withdrawal once more
  without it. In a person's own OpenCode or Pi, stopping the turn counts as the person's.
- **Datetime templates (llm-runner §9.7).** OpenCode 2, Pi and Claude Code declare
  `template_datetime` in `role.describe`. Composers send plans with these slots
  only to runners declaring the group. A slot declared as
  `{"type":"datetime","format":"utc_minute"}` takes integer Unix seconds in
  `[0, 4102444800)`. The runner renders `Ddd DD Mon HH:MMZ` in UTC with English
  weekday and month names, zero-padded numbers and seconds discarded. For example,
  `1795042320` fills `Now: {now}` as `Now: Wed 18 Nov 22:52Z`. An invalid value is
  refused as `invalid_params` naming `template`; a runner without the group refuses
  the plan as `invalid_params` naming `plan.senders`. Deploy a build with the
  llm-runner 0.8.62 decoder before deploying the declaration. Once a datetime
  plan is stored, don't roll back below that decoder.
- **`turn_system_cleared` and `turn_system`.** OpenCode 2 and Pi declare
  `turn_system_cleared`, llm-runner 0.8.29's name for the turn note, and not
  `turn_system` (`runner::TURN_SYSTEM_CLEARED`, on), and the owner's `session.head`
  grant lists the same modes. A list naming `turn_system` goes out by its next mode, and
  one naming only `turn_system` is refused `delivery_unsupported`. Notes that landed as
  `turn_system` on a build with the switch off keep that name and are listed as before.
  Send records store the name `turn_system_cleared`, so a build with the switch on may
  roll back only to a build with llm-runner 0.8.29's decoders or later. With the switch
  off, these hosts declare `turn_system` in its place, and a send naming
  `turn_system_cleared` before a declared mode is admitted and stored without that name.
- **Hooks.** The plan's `pre_user` hooks run on every prompt the runner writes, and on
  every message a person types into the host, before it is stored; see
  [Hooks on a message](#hooks-on-a-message).
  Its `pre_tool` hooks run on every call of a plan tool; see
  [Checks before a tool call](#checks-before-a-tool-call). Its `post_tool` hooks run on
  every result of a plan tool; see [Hooks on a tool's result](#hooks-on-a-tools-result).
- **Receipts.** Each send is a delivery in the module's ledger (see the
  [delivery receipt contract](delivery-receipt-contract.md)). `delivered` reports `turn`
  for a send that started its own run and `step` for one that joined a running turn;
  `unknown` means the host's history can't confirm it landed. With `step`, `ref` is the `mid`
  that `session.read` serves for the stored message: the send's own, or, for a send that went
  out with a tool result, the message that holds the result, beside `call_key`. OpenCode 2
  keeps a result in the reply that made the call. Pi, Claude Code and Antigravity store it in
  a message after that reply. A send can land before that message is stored. The receipt and
  the live `delivered` event then have no `ref`; the receipt gets it in the transaction that
  stores the message, without another `delivered` event, and it never changes again. If an
  undo or a compaction takes the message away before, the receipt stays without `ref`.
  Receipts that builds before this rule gave for a send on a tool result keep the call's key
  as their `ref`.
- **Provider retry waits.** The run stays `active` in `run.status` and `session.head`
  while its host waits at least one second to retry a model request. `awaits` has
  `party: "runner"`, `since_ms` and `attempt`, with `next_ms` only while the scheduled
  retry is still in the future. The reason is `rate_limited` for rate limits,
  `server_busy` for overload, and `provider_retry` for other retries or when the host
  only reports error text (as Pi does). A `run_status` live frame reports the wait and
  another reports when it clears. The host decides whether and when to retry; the
  runner only reports the wait. A routing wait takes precedence: `concurrency_full`
  pauses the run, while `account_selection_unavailable` leaves it active. If the
  routing wait clears first, the outstanding host retry is shown.
- **What a run waits for** (`run_awaits`, `held_calls`, every host). `run.status`,
  `session.head` and the stream name the same state, `reason` and `awaits` for a run. Beside
  the host's retries and routing's waits above, that covers:
  - A call that its tool provider holds (`held-reply/v1`), for example until a person
    approves it. The run stays `active` with `reason: "tool_held"` and `awaits {party:
    "runner", reason: "tool_held", since_ms}`, and `held_calls` lists each such call with
    the provider's own reason. There is no deadline: the tool's own time limit stops
    counting once the provider holds the call. A call that a daemon upgrade cut off is
    listed too, with reason `daemon_upgrade`, until its outcome is known.
  - A model request that waits for its compaction provider's view for more than a second:
    `reason: "compaction_wait"`. `deadline_ms` says when the runner stops waiting for it at
    the latest.

  The stream gets a durable `control` event (`runner_event: "run_status"`) with these
  members when the list of held calls changes, and when a wait for a view begins and ends,
  and a live `run_status` frame beside it. A run that ended with an error carries `awaits`
  on every surface, saying who acts next. `run.result` of a run that hasn't ended has none.
  A `deadline_ms` or `retry_at_ms` that has passed is left out.
- **Run limits** (OpenCode 2, Claude Code and send-started Pi sessions). `tools: []` on
  the admitting send gives a session no tools: not its plan's, not the host's own, and not
  one a plan refresh adds, on every run and after a restart. On Pi the extension switches
  off every tool Pi has, and stops a run whose request would still declare one. A listed Pi
  head can't have it: its Pi's attach creates the session, not a send, so every send to it
  is a later one, and `tools` on it is refused `invalid_params {field: "tools"}`.
  `generation.max_output_tokens` and `stop_when.max_steps` are frozen at admission; the
  plugin sets each request's output cap, and the last allowed step's tool calls do not
  run.
- **Temperature** (`generation.temperature`, all four hosts). A number from 0 to 2, for the
  run that the send starts and no other; anything else is refused `invalid_params` naming the
  field. A send that joins a running turn may repeat the run's temperature or leave it out,
  but not name another. When the run starts, the runner fixes what the model catalog says of
  its model (`capability.temperature`, `limit.temperature_min`, `limit.temperature_max`), and
  each model request of the run carries the nearest value the model takes: 0 to 1 when the
  catalog names no range. The send isn't refused when the model takes no temperature; the
  request then has none. That is so for a model the catalog says it of, for every model on a
  ChatGPT sign-in, for an OpenAI model on an API key that the catalog doesn't know, and for a
  Claude model that thinks before it answers. Claude Code
  lets its current models think in every request, so there a temperature reaches only a model
  that can't think. A question about the chat (`session.fork_ask`) and the requests a harness
  makes for itself, for a title or a summary, carry none.
- **Routed limits** (all three hosts). At account admission, the runner freezes any
  context window and output cap resolved by routing. Later admissions for the same
  run can lower either number, but cannot raise it. When routing supplies an output
  cap, the request uses that number, lowered by `generation.max_output_tokens` if
  supplied. The module marks the cap as exact with `limits.output_exact` when it
  answers a host's request for the run's rendering instructions or for the next step.
  Compaction uses the routed context window when present and reserves exactly the
  same output cap the request uses. Between runs, compaction keeps the last run's
  routed limits while the model is unchanged. After a model change it uses host
  figures until another account admission supplies limits. Changing only the
  effort does not reset those limits. Thalamus does not estimate prompt size to fit
  the routed output cap; the provider reports context overflow.

  OpenCode 2 and Pi render before their sign-in plugins ask routing for an account.
  The first request of a new session still uses the host's cap, lowered only by a
  caller-supplied cap. A request during an account move still uses the previous cap.
  Admission records the new cap before answering the sign-in plugin, so the next
  request uses it exactly. A new run on an unchanged model can use the previous
  run's exact cap for its first request. The plugins take that cap from the run-start
  surface and reuse it on unasked steps. When admission changes the exact cap, the
  next step asks for it; a routed cap alone does not make every step ask. Claude Code
  applies the cap after choosing the account for the request.
- **Host output bounds** (all four hosts). Without a routed output cap or
  `generation.max_output_tokens`, each step uses the model's output maximum as
  known to the host, or 32,000 tokens where the runner must supply a bound and the
  host knows none. The provider enforces the limit; Thalamus does not count tokens
  in the stream.

  | Route | Default output bound |
  |---|---|
  | OpenCode 2: Anthropic Messages, Chat Completions, OpenRouter, Ollama Cloud | The catalog's output limit |
  | OpenCode 2: OpenAI Responses, including OpenCode Go's Responses models and direct OpenAI | The catalog's output limit, or 32,000 tokens |
  | OpenCode 2: Google Antigravity | The model's native maximum set by antigravity-auth |
  | Pi: Anthropic through anthropic-auth | The model's `maxTokens` |
  | Claude Code | Claude Code's model default |
  | Antigravity | The agent's own limit, 65,536 tokens |
  | OpenCode 2: ChatGPT through openai-auth | Unbounded by the runner until openai-auth passes `max_output_tokens` through, even when the run supplies a cap |

  When the output limit cuts a tool call's arguments, the runner records it as
  not executed (`arguments_incomplete`) and the model can try again. Three such
  length stops in a row end the run with `output_limit`. The model receives the
  host's own error text. Pi fails the entire tool batch on a length stop and warns
  that the arguments may be truncated, without suggesting smaller calls. Claude
  Code reports that the arguments could not be parsed as JSON. OpenCode 2's Chat
  Completions driver can also fail calls that had complete arguments because it has
  no separate end-of-tool marker.
- **Tool loops.** The runner looks for cycles of 1–8 rounds among the last 160
  rounds of calls in the run. A round is the calls of one step of the model; the order in
  which they run doesn't count. A cycle repeats the same rounds in the same order: the same
  tool names and arguments, with byte-identical results. JSON object member
  order in the arguments does not matter. After 19 repetitions, the runner refuses
  the call that begins the cycle again. It does not
  dispatch that call and ends the run with a permanent `tool_loop` error. When a round of
  several calls comes next, it runs a 20th time first, because its first calls don't tell
  yet whether the step also asks for something new. For one
  repeated call the message is “The same tool call returned the same result 19 times
  in a row; the next call was not run.” For a longer cycle it is “The same {k} tool
  calls returned the same results 19 times in a row, in the same order; the next call
  was not run.” For the calls of one step it leaves out the order. A host step ID tells which calls belong to one round. Without one, calls that
  run at the same time do, and a call that runs alone is a round of its own. A call of another
  step that starts while calls still run resets the streak.

  After the third repetition and on every later result while the cycle continues,
  the model receives `Tool repetition guidance:` in the tool result. The note names
  the tool for a one-call cycle; for a longer cycle it says how many calls repeated
  with the same arguments and results, and in the same order if they came in several steps. Both advise using different arguments
  or another tool, or answering with what the model already has. The runner prefers
  the shortest matching cycle for both the note and the stop and compares raw results
  before adding the note. On OpenCode 2, Pi and Claude Code, the note is appended to
  a string result, an `output` string, or a provider error message. A `content[]`
  result gets one extra text part. Replies with nothing for the model, scalar results,
  outcomes without a message, and infrastructure outcomes such as provider
  unavailability or an unknown outcome (including a closed provider route) get no note.
  Neither does a result the note would push past its host's own limit (see *What the
  model reads of a tool's reply*), because the host would then shorten the whole result.
  They all still count toward the stop. A new run starts with empty history, and the history is not restored
  after a restart.
- **What the model reads of a tool's reply** (every host). A reply's `content` is for the
  model: its text and images, in order. Everything beside it, `structuredContent`
  included, is for programs and never reaches a model, whatever its size. A tool that
  doesn't answer in `tool-result/v1` may give an `output` string instead, which is then
  used in place of `content`. The runner reads a reply as `tool-result/v1` only when the
  tool and the connection both declared it, never because the reply looks like one.

  A reply with no usable `content` gives the model the error “Tool returned no
  model-facing content.” The call reads as failed, which doesn't prove that the tool
  failed. An empty `content` list from a tool that doesn't answer in `tool-result/v1` is a
  valid empty result.

  The model reads at most 51,200 bytes and 2,000 lines of a result. Only the text for the
  model counts: not the JSON around it, images, or data for programs. A longer result
  keeps its start, cut after the last whole line that fits, or within the first line when
  that alone is too long. It ends with a note on its own line, such as
  `[The runner cut this result: 12 more lines (840 bytes) were left out.]`. The note is not
  counted. Images stay, a failed result stays failed, and a refusal keeps its code while
  its message is cut the same way. The tool is never run again to see the rest.

  The whole text of a cut result is kept in a file (`saved_output`), and the note names it:
  `The output is saved in <path> until <date> at the latest; read it with a line range.`
  It is the text after the last `post_tool` hook. There is a file only if the session's
  frozen catalog has a tool with the tag `output.read/v1` that runs on this computer. A
  session with `keep: "none"` has none, and neither has a result that a hook got only in
  part because it was over 1 MiB. The file's folder belongs to the harness and session that
  the call's tool route carries, so only that session's calls can open it. A chat that moved
  to another harness, and one from another computer, keeps the notes but not the files.

  A call waits one second for its file. If that isn't enough, or the disk refuses, the
  result goes on with the short note, and the module logs a warning with the kind of the
  error and the call's key. A result within the limits touches no disk. The files are
  described under [saved tool outputs](module-surface.md#saved-tool-outputs).

  Some hosts shorten long text results themselves. The runner fits those results, with
  the note, to the host's own limit first, so the model sees one cut and one note: 11,024
  UTF-16 units for failed results on Claude Code, and 49,115 bytes for failed and 10,240
  bytes for successful results on Antigravity. Those limits apply to results made only of
  text. Antigravity can still shorten long text beside an image a second time.

  The cut is made once, when the reply arrives and the plan's `post_tool` hooks have seen
  all of it, and the cut result is what the session stores and every later request repeats. Late results, results of handed-back calls and
  results in a fork follow the same rules. Results stored before a runner had these rules
  keep their text. Display rows report what was left out as
  [`cut`](data-model.md#stored-data).
- **Uploads** (OpenCode 2). `session.upload_begin`, `_append`, `_status` and `_commit`
  stage a file for a send, verified by size and SHA-256 before it can be sent. A send's
  uploads go into its prompt as OpenCode's inline files, refused by name when the model's
  listed input kinds lack their type. A `text/plain` file is the exception: OpenCode sends
  it to the model as text (a line naming the file, then its text), so every model takes
  one, and under a compaction provider it is numbered as any text part is.
  `session.media_read` reads stored media by digest, only for digests the session's
  history references. On OpenCode 2, Pi and Claude Code the runner drops its bytes of a sent
  file once the harness stored the same ones with the message (`SECURITY.md`); every read
  goes on as before, and `session.upload_status` still answers `committed`. A send can name
  such an upload again as long as the harness has the message; afterwards it is refused
  `upload_gone`.
- **Pi uploads**. The same upload operations hand committed images to Pi's `prompt`
  and `steer` RPCs. Pi accepts PNG, JPEG (`image/jpeg` and `image/jpg`), GIF and WebP;
  other MIME types are refused `media_unsupported` at upload begin. Sends also check
  the selected model's image support. Pi journals the image itself; the upload's
  original digest stays readable while its message remains in history, even if Pi
  normalizes the image. Ordinary reads show media markers, descriptors and
  `media: "media_refs"` show media refs, and `media: "blocks"` returns Pi's stored
  blocks. Pi adds a note to a message's text for each image it resizes, converts or
  leaves out (`[Image: original WxH, displayed at ...]`), for the model. Inline and
  `media_refs` reads serve the message without those notes, as its sender wrote it;
  blocks and descriptors reads serve it as stored.
- **Pi photos without words** (`media_only_send`). A send may carry images and no
  `prompt`, idle or as a steer. Pi builds each prompt as a text block followed by its
  images, so the extension drops the empty text before Pi stores the message: the journal
  and the model request hold the images alone. When Pi resizes such an image, the note it
  adds for the model is the message's only text; blocks and descriptors reads serve that
  note, and the others leave it out.
- **Antigravity photos without words** (`media_only_send`). A picture without a `prompt`
  starts a turn or joins one. The agent stores a prompt without text, and reads serve the
  picture alone. The agent wraps the message for the model in its own words, as it does
  every message. That wrapper takes no message number.
- **Claude Code uploads**. The same upload operations accept PNG, JPEG, WebP and PDF.
  Claude Code accepts an upload-only send. Reads refer to the media Claude Code
  records in its session file, which can differ from the original upload if Claude
  Code resizes it.
- **Media references** (every host). A `session.read` or raw `session.history` read with
  `media: "media_refs"` serves each message as an inline read does, with the same pages
  and limits, except that a photo or file holding its own bytes becomes, in place, the
  `media_ref` a `descriptors` read serves for it. Large text, tool arguments and
  reasoning stay inline, and a file named only by URL stays as it is. A tool's output
  stays exactly as the inline read serves it, its pictures as omission markers, unless
  a `session.read` asks `tool_media: "refs"` (below). The ref's
  `sha256` is what `session.media_read` takes. A runner not declaring the group
  refuses the mode as `invalid_params` naming `media`. Display rows carry each photo as a
  file part with the same reference on every host.
- **Tool-result pictures** (`tool_media_refs`, OpenCode 2, Pi and Claude Code; on Antigravity
  every read with references has them, with or without the option). A `session.read` with
  `media: "media_refs"` and `tool_media: "refs"` lists an indexed picture a tool returned
  (a `read` of a PNG, say) under its call as a `media_ref`, with the shape photos have.
  Unindexed pictures still appear as omission markers. The bytes stay in the host's
  store: OpenCode 2's tool file, Pi's tool-result image data, Claude Code's tool-result
  source. `session.media_read` serves them by the ref's `sha256`. Other read modes,
  `session.history`, and runners not declaring the group refuse the option as
  `invalid_params` naming `tool_media`.
- **Hand-back** (`call_yield`, every host). A plan may mark one sender `person: true`, the
  app that carries the person's own messages. When that sender steers, and its send is
  neither a `notice` nor words spoken for an agent, the runner first stores the send. It
  then asks each provider that declares `call-yield/v1` to hand back the session's
  waiting calls whose tool carries the `call.yield/v1` tag (`tool.yield`, reason
  `person_message`). While that steer is still waiting to reach its run, the runner also
  hands back an eligible call that starts after the send. This watch ends when the steer
  delivery settles or the run ends. A provider that accepts answers the waiting call with a
  held reply marked `yielded`, whose content says where the work stands. The call ends at
  once on that content, and the person's message goes in at the next step boundary beside
  it; no host step is cut short. The call is stored as handed back, and it is never run again.
  When its real result reaches the provider's late-results feed, the result reaches the
  session as a notice from that provider naming the call, and a restarted module still
  delivers it. A queued message, a notice, a relayed peer message or a message from an
  unmarked sender never hands a call back. Stop still reaches the provider as a cancel.
- **Urgent hand-back** (`notice_yield`, every host). The session's scope owner, which
  composes the plan, may mark any sender entry `yields: true`, including another module's.
  Without a scope owner or without `notice_yield`, even `yields: false` is refused
  `invalid_params` naming `plan.senders[i].yields`, whether the plan comes with the session's
  first send, a `session.refresh` or a Pi head's start, before the plan's providers are
  asked for anything. A send carrying `yield: true` from an attested, marked sender,
  steering first (`"steer"`, or a list starting with it), hands back the session's calls
  already waiting, as the person's steer does on arrival, with `tool.yield` reason
  `urgent_notice`. Unlike the person's steer, it does not watch for calls that start later;
  it may also carry `notice: true` or `speaks_for`. From any other sender, or with any other
  delivery, `yield: true` is refused `invalid_params` naming `yield` before anything is
  written. A call that a provider agreed to hand back is never asked again. One that it
  refused for now (`not_yieldable`) is asked again by the next message, and while the
  message waits: after two seconds, then ever more rarely, at least every 30 seconds.
  With no call waiting, the send is an ordinary steer. A handed-back call's late result
  reaches the model as the same notice for either reason, which says the call was handed
  back so a new message could go in.
- **Letting a held call go** (`held_release`, every host). The same two messages also reach a
  call that its provider holds, for example until a person approves it. If the tool carries
  `call.yield/v1` and the provider declares `held-release/v1` beside `call-yield/v1`, the
  runner sends `tool.yield` with the same reasons, on a route of its own under the call's
  session and scope. A provider that accepts puts a final result on its late-results feed
  within five seconds. That is the call's result, the run goes on with it, and the message
  goes in at the next step. The provider tells the session itself how the work ends, so no
  notice names the call. A call is asked for once in a module's life, by whichever message
  comes first. Only a request that never reached the provider is sent again. If the provider
  refuses or doesn't answer, the call goes on waiting. A daemon shutdown asks no held call.
- **Relayed agent notices** (`notice_with_speaks_for`, all three hosts). Under
  `message_marks`, a send from the scope owner may carry `speaks_for` and `notice: true`
  together (another agent's words relayed as an automatic message), and `speaks_for` may
  name the agent (`name`, 1-64 printable ASCII bytes, for display only). The name is kept
  with the send's mark and served wherever the mark is: reads, raw history, display rows,
  riding `notices` facts and `notice_delivered` events. It is part of the send's retry
  identity: a resend whose name is added, removed or changed is refused `send_id_reuse`
  naming `speaks_for`. On Claude Code, the send record supplies the marks for the
  message read back from its session file. All three hosts also
  declare `notice_keep`: an owner's `notice: true, keep: true` send keeps its own
  transcript entry and serves both marks on opted-in reads, raw history and display
  rows. A kept notice cannot ride a tool result.
- **Provider notices.** A tool provider sends background-command notices as ordinary
  `session.send` calls with the `notice` mark, under its own sender grant. A session's
  tool routes open on demand for tool calls or late-results reads, not for notices.
  Pushes on a tool route are drained and dropped; the first push on each route logs a
  warning naming its provider and frame kind. This build takes such notices only as
  `session.send`.
  A handed-back tool call's terminal result reaches the session through the
  late-results feed as a notice from the provider. Its stable call key identifies the
  send so a retry or module restart cannot deliver the result twice.
- **Stop everything** (`stop_all`, all three hosts). `session.stop_all {request_id, run_id?}`,
   from the owner or a plan sender granted `interrupt`, ends the addressed run (or the
   running one) as an immediate `run.cancel` does. It polls for the run to be terminal or
   absent before asking providers on the session's own route (`tool.stop_session`). A
   failed store read also ends polling. The provider set includes the session plan's
   tool providers, those on the other computers that its `routes` name, and, when `run_id`
   is explicit, the providers recorded for that run's calls. The reply copies valid
   provider items and counts, or reports an outcome such as `not_declared`, `unreachable`
   or `no_answer`. An entry for another computer has that computer's name in the plan as
   `peer`; one that isn't connected is `unreachable`.
   Cancellation, polling for the run's end and provider calls share a 15-second budget.
   Until every provider has answered or the budget is over, no waiting message starts a
   turn: a provider stops whatever runs for the session when it is asked. If the turn
   hasn't ended within the budget, no provider is asked and nothing is stored, and the
   refusal is `stop_all_turn_not_ended` (transient); the same request can be sent again. Once the
   session has begun a later turn, that repeat is refused for good (`stop_all_superseded`),
   because the providers would stop the later turn's work, too. The first complete reply is
   stored before it is sent, and an authorized repeat gets it, also one that came while the
   first was still at work. The runner lists none of its own work yet (`runner.items` is
   empty).
- **Routed accounts.** When routing admitted the account a run's model requests went
  out on, the runner reports on that admission (`route.account_observe`, under its
  `admission_id`). Handing on a chosen account queues one `admission_started`, naming
  the run, with event id `<admission_id>:handed:admission_started`; it does not wait for
  the reply to end. A later request that reuses the admission under a routing decision
  sends no second start. Starts wait in memory for an outbox writer so account selection
  never waits on the store; a process crash can lose a pending start, whose reservation
  routing then lets lapse. An auth plugin's `served` report becomes one `attempt`, with
  the run, served account and credential ids, even without headers. Only after routing's
  `role.describe` advertises `account_observe_success`, a report confirming the latest
  admission's account and credential while its run is open also carries
  `attempt_outcome: {status: "served"}`. This lets routing clear the block that admission
  was retesting. Unknown capabilities or missing ids leave the plain attempt unchanged;
  a report after the run ends sends no attempt. Reports reuse their event id on replay,
  so routing applies a completed reply only once; a different reply on the same admission
  has its own event id even when a restart resets the report counter. The runner
  pairs the counter with the model request id, or with the plugin delivery id if
  the report has no model request id. Only the former identifies a model request.
  When present, headers
  have lowercased names and carry the known upstream origin. If the plugin served another
  account, the attempt names the reported account and credential (when supplied), but
  carries no headers or origin; a limit or refused-key report for another account is
  dropped. A proved usage limit becomes `account_limit_exhausted`: a qualifying 429
  from the Claude Code gateway, or a matching auth plugin's `exhausted` report. A run that ends on a
  transient provider failure that is no rate limit (an overloaded provider, a 5xx, or a
  stream cut after the response started) becomes `transient_backoff` on the run's most
  recent admission unless the last request is known to have received no HTTP answer from
  the provider. An OpenCode 2 `provider.transport` error without an HTTP status, or the
  Claude Code gateway's own 502 carrying the detail code
  `thalamus.claude_code.upstream_unreachable`, sends only the ordinary `run_finished`.
  A genuine upstream 502 and response-header timeouts keep their backoff. Pi's behavior
  is unchanged because its errors don't distinguish a failed connect from a cut stream.
  Missing or unknown evidence otherwise keeps the backoff. Its `retry_at_ms` is the run's
  recorded end plus the wait the provider asked for, or plus 5 seconds when it named none.
  The relay reads only structured error fields, never the message, for every sign-in
  method. A run that ends on a rate limit (an HTTP 429, or OpenCode 2's rate-limit type)
  sends nothing more when routing already heard of it as `account_limit_exhausted` on
  that admission. Otherwise, the run's end sends `transient_backoff` and logs the session,
  run and provider. For a plain Claude Code 429, the backoff starts when the gateway
  received the response headers; for a limit reported only at run end, it starts at the
  recorded end. An auth plugin's `exhausted` report counts only when it names a 5-hour
  or 7-day window. A run that ends because the provider refused its credential (class
  `auth_required` with an HTTP 401 or 403, or OpenCode 2's `provider.auth` type) becomes
  `credential_refused` on that same admission, only when routing's `account_for` answer
  named the admitted credential's method as `apikey` (pooled keys included), so routing
  stops handing that key out. Separately, the Claude Code gateway reports HTTP 401 or
  403 on a matching `gateway` admission as `credential_refused` (see [gateway
  upstreams](claude-code-gateway-upstreams.md#forwarding-errors-and-pricing)). A refused
  subscription sign-in (`oauth`, `chatgpt`,
  `antigravity`) needs signing in again and sends nothing, and so does an admission whose
  answer named no method, since its kind can't be told. The run's error says the same to
  apps: a refused key, also a company gateway's, has `cause: "key_refused"` beside
  `auth_required`, and so has its `awaits.person`, because the person has no sign-in to
  renew. The run's end then releases each
  of its admissions with `run_finished`. A run routing admitted nothing for sends nothing.
  A committed start survives module restart. The module treats a recovered admission as
  used, since it cannot know whether the request went out. If the run already ended, the
  module queues any remaining finishes at startup.
  Since every admission is the runner's own and routing hears each of these from it,
  OpenCode 2, Pi and Claude Code sessions declare `admission_reports` (llm-runner
  contract §9.3.3, in `cortexkit-role-llm-runner`'s CONTRACT.md), so the session's owner need not report them or wall the accounts off itself.
- **A run that ended for want of an account.** A run that ends `error` because routing
  gave its request no account, or because the account it ran on reached its usage limit,
  is an account wait (llm-runner contract §12.1 and §12.2): its error is built from
  routing's answer, never from the host's text, and the host's error is logged once at
  INFO with the session and run. The error reads:

  | What happened last for the run | `provider_code` | `class` | `routing_code` | Timing |
  |---|---|---|---|---|
  | Routing refused the request an account and the module sent nothing: `account_pool_exhausted`, `account_pool_reserve_limited`, `account_hold`, `account_quota_unknown`, `no_eligible_account` | `account_limit_exhausted` | `transient` | routing's code | routing's wait, as `retry_after_secs` |
  | The same, with `account_selection_unavailable`, `pin_generation_conflict`, `store_error`, `internal_error` | `account_selection_refused` | `transient` | routing's code | routing's wait, as `retry_after_secs` |
  | The same, with any other code, including one this module doesn't know | `account_selection_final` | `permanent` | routing's code | routing's wait, as `retry_after_secs` |
  | The same, with `account_unservable` for the reason `spending_placement_changed`: the spending limit was checked for another sign-in or a lower cost than the request has now. The error has that word as its `cause` too, also when the run was paused at a spending limit and asked again. The check's hold stays, because another request may use it | `account_selection_final` | `permanent` | `account_unservable` | absent |
  | Routing couldn't be reached, didn't answer in time or answered something unreadable, and the module sent nothing | `account_selection_refused` | `transient` | absent | absent |
  | The same, on a run that held no account yet, while the module held the request to ask again (see "When routing doesn't answer" below) | `account_selection_refused` | `transient` | `account_selection_unavailable` | absent |
  | Routing answered `auth_required` (the only usable account needs a new sign-in) and the module sent nothing | `auth_required` | `auth_required` | `auth_required` | absent |
  | The same, with `keys_withheld` as the refusal's `detail.cause`: routing has no permission to list some types of saved keys, so it can't tell whether one fits. The error has that word as its `cause`, and its message asks for the permission, not for a sign-in | `auth_required` | `auth_required` | `auth_required` | absent |
  | On Claude Code and Antigravity: the vault gives out the login that routing chose no more, because it was removed or this module may not read it | `account_selection_refused` | `transient` | absent | absent |
  | The same, because it has to be signed in to again | `auth_required` | `auth_required` | absent | absent |
  | The account the run was admitted on reached its usage limit: an accepted auth-plugin `exhausted` report for that admission, or a Claude Code gateway 429 with evidence of a usage limit, after which routing named no account to go on with | `account_limit_exhausted` | `transient` | absent | the provider's reset the report or the gateway carried, as `resets_at_ms` |

  An ordinary Claude Code gateway 429 is not reported as account exhaustion. If the run
  ends on that attempt, the runner reports a timed backoff for its routed account.

  When Routing gives both a time and a delay, the time wins. `retry_after_secs` is the
  number of seconds from the answer to the hold's `until_ms` or Routing's `reset_at_ms`,
  rounded up. Without a time, the runner uses the delay. Routing's times say when to ask again, which can be
  routing's own recheck, so none of them becomes the run error's `resets_at_ms`. On an
  `account_limit_exhausted` error, `resets_at_ms` is only the provider's own reset of the
  limit, from an auth plugin's `exhausted` report or the Claude Code gateway's 429. A
  time nobody named is absent, never zero. For an account event synthesized from routing,
  an auth-plugin report or the Claude Code gateway, `status` is absent, except for the
  gateway's 429.

  An `account_limit_exhausted` error also names the usage limit that stopped the run in
  `limit_window` when the module knows it: routing's `detail.limit_window`, an auth
  plugin's `exhausted` report (`5h` is `five_hour`, `7d` is `seven_day`), the gateway's
  429 (`five_hour`, `seven_day` or `credit`), or an OpenCode Go limit that OpenCode 2
  reports with Console's `limitName` (`5 hour`, `weekly` or `monthly`, as `five_hour`,
  `seven_day` or `monthly`). Absent means the window is unknown. Routing's window on a
  refusal that maps to another code stays out of the run error. An auth plugin that asked
  to be told of refusals gets the same `limit_window` in its `refused` answer. An event synthesized from
  those sources has one fixed sentence per code. An OpenCode Go limit error that no
  routing or account report replaces instead keeps the host's message, any HTTP status it
  supplied, and class `provider_unavailable`; its provider code is
  `account_limit_exhausted`. The error stays the host's
  when anything shows the run went on after the account event: a later account routing
  chose, an auth plugin's `served` report for the session, or a stored finished answer
  of the run. Claude Code's gateway withholds a request on a routing refusal. So does
  Antigravity's gateway, which sends nothing upstream and ends the agent's turn at once
  with the error routing's answer builds, as the agent doesn't end a turn whose request
  was refused. OpenCode 2
  and Pi auth plugins can opt into typed refusals with `refusals: true` and withhold the
  request too. Without that opt-in, they receive a null choice, so a routing refusal
  does not replace the host's own error. A Pi `exhausted` report can explain a run's
  end when it matches an admission; without an admission it is dropped. On Claude Code
  a request refused by the gateway also counts a step without usage: Claude Code
  writes its own error row for the request the gateway answered itself.

### What a stop keeps (`stopped_reply`)

A person can stop an answer (`run.cancel`, `session.stop_all`, or a message sent with
`delivery: "interrupt"`) while the model is still writing it. What a chat shows as part of
the conversation is what the model has, and the unfinished part of such an answer is
neither. On every harness:

- **Nothing of that reply is stored**: no text, no reasoning and no call that wasn't handed
  to a tool. No read, export or fork has it. It takes no ordinal and no `§N§` number, so
  the next message gets the one it would have had. The steps of the run that ended before
  the stop stay, with their calls and results.
  On Pi, the next prompt's `parentId` still names it: readers get Pi's entries unchanged,
  and Pi names the entry before each one.
- **The model isn't told.** The next request holds neither the unfinished part nor a
  sentence about the stop.
- **The harness still has the reply** in its own store. The runner keeps its id on the
  session's list of left-out messages, the list a restart also uses for the reply it cut,
  and every read and every request goes by that list, whether or not runs are resumed after
  a restart.
- **Its usage counts as before.** The provider bills what it wrote before the stop, so the
  run's and the session's usage, `run.status`, the `step.finished` event and the payer
  record all include the stopped step.
- **Live readers** hear `display_reset`, then `run_finished` with `cancelled`, and no
  `message_finished` for the reply. A reader that shows the part it had seen keeps
  what the reset withdrew until the run's next event. One that attaches later gets none.

`crates/thalamus-harness-module/test-vectors/thalamus-stopped-reply-v2/` holds recorded
stopped answers for all four harnesses.

A reply stays an ordinary message, stored whole, when it ended by itself in the moment of
the stop, or when one of its calls was already handed to a tool: the model has to know what
was done. The rule says nothing about a run that the module ends itself (at a step limit, an
output cap or a refusal), nor about a reply that a restart or a lost connection cut. A
stopped reply that an earlier version stored stays too, since leaving it out now would
change requests that already went out.

### A message that waits for an account (`wait_for_account`)

The runner declares this group for every harness. When talking to an older runner, send
`wait_for_account: true` only if its `role.describe` declares the group. It requires a `send_id`;
`false`, `null` and other values are refused. Repeating an accepted send with or without the
member keeps the original send and its choice to wait.

A send with `wait_for_account: true` doesn't start its turn while the plan's limit closes every
path of the chat's model. It stays `pending`, and its `send_awaits` says so:

```json
{"party": "runner", "reason": "account_limit", "since_ms": 1000, "next_ms": 2000}
```

`next_ms` is the next reset that routing knows of. It isn't there when routing names none, and it
is no promise: another limit can still stand in the way.

A sign-in that has ended but can be renewed also leaves the send pending. Its `send_awaits` has
`party: "person"`, `reason: "auth_required"` and `person.action: "sign_in"`, without `next_ms`.
Only readers who may see the account in a run's wait may see `person.on` here. A missing key or
a provider without any login is not a renewable sign-in.
The first send to a new chat can still be refused if the host cannot identify its model while
signed out, even where a later send to an existing chat would wait.

The runner asks routing before it hands the message to the program (`route.pool_block`, on a
router that names `pool_block_runner`), because nobody can take a message back out of the
program's own history. Routing gives out no account for this. The program's own first request
asks for the account as always, so the chat keeps the account whose prompt cache is warm.

- The runner looks again within a minute, sooner when it knows the reset is due, when routing
  names a shorter delay, or when the vault reports a change. It also checks after another send,
  a chat model change, or a restart. A message that names its own model keeps it.
- The chat's later sends wait behind the first one, in their order. A `session.retract` takes a
  waiting message back. One with `expires_at_ms` ends `expired` at that time. The runner sets no
  deadline of its own. If the model or the last usable sign-in is removed, the send ends
  `not_delivered` with `start_refused`; the run's error says why.
- If routing or the vault can't answer, a send already waiting on that answer keeps waiting.
  One that doesn't wait yet starts its turn as without the member. A change between waiting for
  a limit and waiting for sign-in keeps the original `since_ms`.
- `session.head.waiting_send` gives the oldest account-waiting send's `{send_id, since_ms, awaits}`.
  The wait is the one shown in `session.send_status`. A session hold hides it without resetting
  its age, and no new turn starts while the hold is in force. Changes notify the sender.

A send without `wait_for_account` does not wait in the queue for routing to prove
the plan is used up. It starts as today. If its turn later receives a usage-limit
error, it follows the rules below.

### An answer that waits for the plan's reset

If the provider's usage limit stops a turn in a person's chat, the runner keeps
the same run open and continues it automatically. Worker jobs, a spent balance,
spending limits, sign-in failures and ordinary rate or concurrency limits do not
enter this wait. The failed request's account admission is released and the next
request makes a fresh choice. Tool calls and their results already received stay
part of the run; the program's failed reply is not an answer to the chat.

- `run.status` and `run.result` say `state: "paused"`, `reason: "account_limit"`,
  with the structured account error. Both have `awaits` with `party: "runner"`,
  `reason: "account_limit"`, `since_ms` and, when there is a known time, `next_ms`.
- `run.status` and the head's `last_run_state` also carry `resume_not_before_ms`
  when the time is known. The stream records `run_paused` with the same reason,
  wait and time. If routing changes the time, the stream sends a durable
  `run_status` control with the updated wait. The time is not a promise that an
  account will be available then.
- The run asks again at the time Routing gives it or at the provider's reset.
  The runner can spread retries over three seconds. If Routing had proved a block
  and no longer finds it, the run can try earlier. Without a fresh time or a
  lifted block, repeated attempts wait 1, 5, 15, 30 and then 60 minutes.
  Restarting the module does not clear the wait.
- An ordinary message waits behind the run. A send naming another model ends the
  wait with the original account error and can start its own turn. The person can
  cancel the waiting run. After 14 days without progress the run ends with the
  original error. The pause itself does not emit a turn ending. An attempt to
  freeze the chat for a move or program change answers `paused: "account_limit"`;
  the caller can stop the run and request the freeze again.

A run that ends with the account error without resuming has no structured output,
just like a run whose restart wait ends without resuming.

When Routing reports a `pool_reset`, `awaits.pool_reset` on a paused turn tells the app
how many accounts could serve the request apart from their limits. It can also name
the earliest known reset and its usage window. A count alone gives no date. This is
for display only: the runner never schedules a retry from it. The next reply from
Routing replaces the snapshot or clears it if it has none.

On a turn that ends at the limit, `run.status` and `run.result` carry the snapshot
in `error.pool_reset`. `session.head` includes it in `last_run_error` only if that turn
is the one named in `last_run_state`. A reset beside the snapshot in `resets_at_ms`
still belongs to the individual account that refused the request.

### Runs cut by a restart

A run whose model step is cut by a module restart, a daemon cut or its host ending
normally keeps its `run_id` and reports `paused` with reason `restart` until it
continues. `run.status` and `session.head` show `awaits {party: "runner", reason:
"restart", since_ms}`. When the module and the host are back, the runner replays the
cut step from the stored history, leaving out the half-written reply.

The host may have finished the turn before the cut, with the runner stopped before it
ended the run. So before the resume is sent, the runner checks the host's history it
holds; OpenCode 2 first brings in what its server stored since the runner's last look.
The turn counts as finished when the run's newest reply is the run's final answer, or a
reply ending the turn with an error the host reported, with no message after it and
every tool call of the run answered. That reply may be one the runner took in before
the cut or one the host stored after it. A host that retries a failed reply within its
turn must also report that the turn failed. Then nothing is sent to the host. The run
ends from that history, as it would have ended without the restart: `completed`, or
`error` with the host's error. A history that doesn't prove the turn finished, or can't
be read, resumes the cut step.

On an accepting daemon shutdown, the runner gives a tool call it dispatched but
could not finish an `outcome_unknown` result: the call may have run. If the host
records that result before the cut, the run can continue under the same id without
dispatching the call again (llm-runner §12.3, §14.6).

The run ends instead when continuing could repeat or lose work:

- `interrupted`, with the stop's reason, when the host could not record a result
  for a dispatched tool call before the cut;
- `interrupted` with `restart_loop` when the same step is cut a third time;
- `interrupted` with `restart_expired` when it couldn't go on within 14 days of the cut, in a
  chat that a person talks to (the daemon stamps its scope `head`), or within an hour in any
  other session;
- `cancelled` when its owner had asked to cancel it.

An OpenCode 2 server or a hosted Pi that a module restart keeps running is not cut at
all, because the host makes the model request itself. A Claude Code session, whose
requests pass through the module, is started again on its session file.

An Antigravity session's requests pass through the module too. Its agent is started again
on its session and goes on only when it gets a prompt, so Thalamus sends one of its own.
Neither that prompt nor the agent's notice after it reaches the model or any reader: the
gateway takes both out of every request, so the model is sent the cut request again, byte
for byte, and the message reads leave both out, with no ordinal and no tag number. When the
agent never stored the run's own prompt, that prompt is sent again instead, followed by the
agent's notice, as after any message that follows a restart. A tool call the agent has no
result for ends the run `interrupted`, and `indeterminate_tool_calls` names it.

An Antigravity agent can also throw a reply away by itself, for example one past the output
limit before its first word, and ask again. If it has words, they reach a live reader as they
stream and are taken back with a `display_reset`. The reply is in no message read and takes
no ordinal. A reply that a person's Stop ended keeps the words it had.

### Runs paused at a spending limit

When a runner declares `on_spend_limit`, a `session.send` with `on_spend_limit: "refuse"`
ends its own run at the person's spending limit instead of waiting; omitting the member
or setting it to `"wait"` keeps the pause, and a steer doesn't change the run it joins.
For `"refuse"`, the runner sends `card: "never"` to Spending Tracker and to AI Model
Routing when Routing declares `account_for_card`. Until Routing answers what it
supports on this connection, the runner treats it as unavailable. An older router
that answers without `account_for_card` can still open a card.

When an account reaches its own limit, a continuation can carry `card: "never"`
only if Routing also declares `account_continue_billing`. With continuation support
but no way to suppress the card, the runner can continue a subscription. For a
pay-per-use account it keeps the original limit instead of asking for a second
reservation.

Before hand-over the send ends `not_delivered`; after hand-over it keeps the host's receipt
because its words may already be in the chat's history.
An older auth plugin that doesn't ask to receive refusals can't stop a request this way.

A pay-per-use account can come with a budget hold when the person set a spending limit.
Routing returns the hold with its chosen account. Thalamus stores the hold on the run
with the `admission_id` of the routing answer that carried it.

When Thalamus and Routing both support switching keys at a spending limit, a step can
go on with another paid key from the same provider. This happens only when the first
key hit its own limit. The new key must pass the spending check for the whole step.
The model stays the same, finished tools do not run again, and each step is billed to
the key that sent it.
Antigravity uses a Google subscription sign-in, not an API key, so it has no key
to switch to.

Thalamus does not look for another key if the account was fixed for the run, the run
must not cost anything extra, or an approval is already open. It does not switch keys
for side questions or for requests that only keep a cache warm. If there is no key
with room or a shared limit stops the search, Thalamus makes one more spending check
on the current key. This last check can ask you for approval. With
`on_spend_limit: "refuse"` Thalamus ends the run instead. If an answer is lost,
Thalamus repeats the same question; it does not treat the missing answer as permission
to spend.

When Thalamus asks for a spending decision, it names the agent and project from
the session's own scope, where present. A worker names the agent it works for.
Another program may send a message to the chat, but its identity does not change
whose limits apply. This also applies to an initial check with a zero estimate.

Routing can refuse a main step with `spend_limit_reached`. On OpenCode 2 and Pi,
Thalamus translates that to the plugin's `routing_code: "spend_limit"`. The first step on
a hold with an unknown price isn't asked about again: routing placed the hold for that
step, so it is already checked. For a later main step on a held account, Thalamus asks
the budget owner before the step goes out. A replay covered by an existing verdict grant
does not ask again. The budget owner is the Spending Tracker, discovered as a `budget/v1`
provider. Thalamus calls `budget.verdict` with the hold id, the credential id and, when
it knows one, an estimate of the step's cost. The estimate is a proxy: Thalamus prices
the preceding held step's recorded usage.

- **The price is unknown** when the catalog has no rates for the model, a rate that the
  recorded usage needs is missing, or the preceding step has no recorded usage. Thalamus
  then asks without `est_cost_nanos`, if the running budget owner lists
  `budget-unpriced-extend/v1`. Thalamus reads that from the daemon's catalog before every
  such question, so it follows a budget owner that is replaced during a run. An owner that
  doesn't list it isn't asked, and the step goes out unchecked.
- **The price is known to be zero** when the catalog states rates and they come to zero
  for the recorded usage. The step costs nothing, so it goes out without a question.

A run on a sign-in that is paid by use can have no hold, because no limit applied when it
started. Thalamus then asks before every main step, without `hold_id`, whether a limit applies
by now. What the step will cost isn't known, so the question has no `est_cost_nanos` where the
owner lists `budget-unpriced/v1`. A limit that the person set meanwhile and that is already
reached stops that very step. An `allow` with a hold covers the step, and the later steps are
checked on that hold. When another key can be looked for, this question has `card: "never"`. At the
key's own limit Thalamus then places a hold for zero, which passes, and checks the step on it, so
that the search for another key comes before any card. An owner that doesn't list it is asked for zero: it gives its hold, too,
but the step in hand goes out even when the limit is reached.

A question on a hold is saved before it is sent. A retry, a re-ask and a restarted module repeat
it unchanged, so a question never gains or loses its estimate.

A budget owner that lists `budget-run-approval/v1` can let one approval cover a whole run.
It gets the run in `run_id` with every question, and a side question names its own. The
saved question doesn't have it.

`allow` lets the step proceed. `refuse` and `pending` pause the run. A `pending` answer
can put an approval card in the paused run's `spend_limit.card_id`. When the person
answers no to that card, the refusal's `limit.reason` is `declined`, and the run ends with
`spend_limit_reached` instead of waiting: raising the limit later sends nothing of it. Before
hand-over, its message ends `not_delivered`. When no account was ever chosen for the run, no
request of it left this computer, and its error says `nothing_ran: true`. The head repeats
that and the limit in `last_run_error`. A stopped step is
neither sent nor billed. When no usable answer comes, see
[When spending can't be checked](#when-spending-cant-be-checked).

The pause is durable. The run stays open with the same `run_id`. Its readers show the
pause as follows:

- `run.status` and `run.result` have `state: "paused"` and `reason: "spend_limit"`.
  Their `spend_limit` member carries the limit and its optional `card_id`. `run.status`
  also has `awaits {party: "runner", reason: "spend_limit", since_ms}`.
- `session.head` puts the same state, reason and `awaits` in `last_run_state`. It puts
  the limit in `last_run_spend_limit`, beside `last_run_state`.
- `session.subscribe` emits a `run_paused` control event. Its `run_id`, `reason`,
  `spend_limit` and `awaits` members show the same pause.

While paused, Thalamus repeats the question that stopped the step. A routing pause asks
routing again. A budget-verdict pause asks the budget owner again. While an approval card is open, the first re-ask is due after 3
seconds and the waits grow slowly, up to 15 seconds. Otherwise the first one is due after 30
seconds and later ones after a minute each. A newly reported limit reset can make an earlier
re-ask due. A new module process asks without waiting for the old process's timer. No answer
leaves the run paused.

An allow from the budget owner, or an account chosen by routing, moves the run into the
ordinary [restart recovery path](#runs-cut-by-a-restart). The runner resumes the stopped
step from stored history under the same `run_id`. The runner, not the caller, drives that
replay.

A new ordinary `queue` send stays `pending` behind the paused run. It has no `run_id`
yet and is not offered to the host. The owner can end the paused run with `run.cancel`
at `now`; its final state is `cancelled`. `session.stop_all` also cancels it before
asking the session's tool providers to stop. A late allow cannot restart a cancelled
run.

When a run ends, Thalamus queues a release for its budget hold. The release worker calls
`budget.release` so the owner can release the unused reservation. It retries until the
owner answers or the hold expires. The release record survives a module restart.
The same owner is told in `ended_run_id` that the run is over, so an approval for it ends.
A hold that is only replaced by another says nothing of the kind, and neither does a
paused run or a restart.
A hold that no step was let through on, for example because its account came after the person had
stopped the run, is given back with `nothing_sent: true` where the owner lists
`budget-release-unused/v1`: the owner stops counting it at once. When a request may have gone
out, the runner leaves the word out.

An approval that still waits for the person when the run ends is taken back. The runner
saves this debt with the write that ends the run, and repeats `budget.withdraw` until the
owner's answer can be read, also after a restart. `withdrawn: false` is such an answer:
the person had already answered, or the approval had expired. The run's end doesn't wait
for any of this, so the next run can start at once, and for a moment the person can see
both approvals. A yes to the old one starts nothing. If a question's own answer comes only
after the run has ended, the runner takes back the approval or returns the hold that came
with it. An approval that routing asked for goes back through
[`route.account_release`](#when-routing-doesnt-answer).

### When spending can't be checked

A limit also holds while the Spending Tracker is away, for example while it restarts.
Thalamus remembers whether any limit was set when the Tracker last answered. If none was,
or no Tracker runs on the computer because it isn't installed or was switched off, the step
goes out. If one was set, or that isn't known, the step waits:

- **A run that has finished a step** pauses, without an end time, and goes on by itself when
  the Tracker answers.
- **The first step of a run,** and every step of a run with `on_spend_limit: "refuse"`,
  waits for up to 60 seconds. Then the run ends `error` with `spend_check_unavailable`. A send
  that wasn't handed to the host yet ends `not_delivered` with the same word.
- **A side question** waits for up to 60 seconds, or as long as its caller waits.
- **Keeping a prompt cache warm** is left out until its next time.

The Tracker can also answer that it still adds up earlier charges, for example right after a
restart. Thalamus then repeats the same question for up to 30 seconds. After that the run ends
`error` with `spending_unsettled`, also when it had finished steps.

While a run waits, its state is `paused` with the reason `spend_check` or `spending_unsettled`,
and `awaits` has the same reason and, where the wait has an end, `deadline_ms`. There is no
`spend_limit` member, because no limit was reached. A restart of the module keeps the wait and
its end time. Claude Code and Antigravity keep the open request for up to 20 seconds of it, so
that a short interruption doesn't stop their step.

If the sign-in, the price or the model of the waiting step has changed by the time the
Tracker's answer comes, AI Model Routing can refuse the step for good. The run then ends with
`spending_placement_changed`, and a new message starts with the new values.

Routing takes part in both only if it lists `account_continue_billing`. With an older version,
the question that chooses a run's account doesn't wait, and Routing never refuses a waiting step
for good. Later steps wait all the same, because Thalamus asks the Tracker about those itself.

### Where the hosts stop a request

- **OpenCode 2 and Pi** use the auth-plugin contract in
  [Spending limits](#spending-limits). The plugin receives a final refusal. It sends and
  bills nothing, and it does not hold the request open. The runner owns resumption.
- **Claude Code** is checked by the gateway on every main-thread request. The last check
  uses the selected account lease immediately before forwarding. On a pause, the gateway
  sends and bills nothing. It answers HTTP 403 with `x-should-retry: false` and a
  `spend_limit:` message. The host stops the Claude Code process that sent the request.
  The resume path relaunches Claude Code on the same session file.

## Structured results (`structured_output`)

On OpenCode 2, Claude Code and send-started Pi sessions a send may carry `structured_output {mode, schema, name?}`
(llm-runner §9.4). The first send of a run freezes it; a later send of the same run must
carry the same member or none, and a different one is refused naming the field. Pi's
harness-wide `role.describe` declares `structured_output` and `submit_streamed_siblings`,
but Pi heads registered with `pi-head add` refuse the member; Pi serves it on send-started
sessions (see `test-vectors/structured-output-pi-v1/`).

- **`submit_tool`.** The run's tools gain `submit_result`, whose input schema is the
  frozen schema, in every request of the run. The run's first `submit_result` call is
  the one counted: its input is validated against the schema, stored, and answered, and
  the run ends `completed` once that reply is stored. The plugin then refuses the session's
  next model request without calling the provider, which ends OpenCode's turn.
- **Calls after it (`submit_streamed_siblings`).** OpenCode starts a tool call while the
  reply is still streaming. A call the model emitted before `submit_result` runs as usual.
  One emitted after it waits for `submit_result`'s answer, then is answered
  `skipped_after_submit` without running.
- **`final_text`.** The result is the whole text of the run's final assistant message,
  validated against the schema.
- **Enforcement.** OpenCode can't send the schema to the provider in strict form, so
  every result says `enforcement: "best_effort"` with reason `host_unsupported`. The
  runner still validates every result: `run.status` and `run.result` carry
  `structured_output {mode, enforcement, reason, validation, value?, errors?,
  skipped_siblings}`. `validation` is `passed`, `failed` (with the schema errors, at most
  32) or `absent` (the run never submitted).
- **Restarts.** The counted submit, the skipped calls and the run's end are written in one
  commit when the step's stored reply comes in, so a module restart rebuilds the same
  outcome from what OpenCode stored.

On Claude Code the same rules hold, with these host differences:

- **Tools.** `submit_result` is served by the module's MCP server with the run's other
  tools. Claude Code starts read-only calls while the reply still streams, so which calls
  come after the counted `submit_result` is decided by the order their blocks streamed
  through the gateway, not by the order the calls arrive.
- **Ending the turn.** The gateway holds the request that carries the counted
  `submit_result`'s result, the module interrupts Claude Code's turn on stdin, and the held
  request is then refused. No request reaches the provider after the submit step, and the
  run ends `completed`.
- **Later requests.** Claude Code records `[Request interrupted by user]` after that tool
  result and sends it with every later request of the session. The gateway leaves it out
  of each one, so a follow-up prompt doesn't read as a person stopping the agent.
- **`final_text`.** The schema instruction is added to the system text the gateway sends
  for that run's requests.
- **Restarts.** The commit is rebuilt from Claude Code's session file.

Pi uses the order of calls in the assistant reply it writes to its journal before it
runs any of them. On a `submit_tool` run, an execute must identify one reply row and
one call in it. The first `submit_result` in each reply is the boundary: earlier calls
may run; every later call is skipped, even if it arrives first or Pi rejects it before
execute. Ordinary and `final_text` runs do not install the synthetic tool or use this
gate.

A keyed submit that passes validation is recorded before it is answered; a retry gets
that answer again. The extension stops only that Pi turn before its next model request
and clears the stop at turn end. Display history omits an empty aborted row only if it
immediately follows that accepted reply's tool results. Without an accepted execute,
the journal alone cannot prove a pass. An attempt with no tool result remains pending
while the turn is live. At run end, the last accepted submit wins; otherwise the last
failed attempt supplies the bounded errors, or the result is `absent` if there was no
attempt. Pi validates the whole final assistant message for `final_text`. In both modes
it reports `best_effort` with `host_unsupported`; it cannot ask the provider for strict
validation.

On every host, a run that ends `interrupted` because the host interrupted its own turn
while its process kept running carries the reason `host_interrupted`. `host_exited` means
the host process exited.
`promotion_unconfirmed` means Pi already stored the promoted message, but the runner
couldn't confirm that the successor turn started a model step.
`superseded_by_new_run` means OpenCode 2 stored assistant output attributed to a newer
run in the same history line while an earlier run still appeared active, and the runner
had no evidence of how the earlier turn ended. A newer prompt alone does not close the
earlier run. If the earlier turn has a stored provider failure, the run ends `error`
with that failure instead.

## Auth-plugin account questions

OpenCode 2 and Pi auth plugins ask their session's routing accessor with
`accountFor({provider, modelId, warm_credential?, candidates?, hold_wait_max_s?, refusals?, waits_for_capacity?, waits_for_selection?, mode?, request_id?, after?, exhausted?, step?})`.
The accessor relays these to the module's
`/oc2/routing` or `/pi/routing` endpoint as
`{op: "account_for", provider, model, warm_credential?, candidates?, hold_wait_max_s?, refusals?, waits_for_capacity?, waits_for_selection?, mode?, account_request_id?, after?, exhausted?, step?}`
(OpenCode 2 also includes `session_id`; Pi uses its attached session scope).
The accessor forwards `waits_for_selection: true` and `step: "main"` only with
`refusals: true`.
Both accessors also send `deadline_ms`, the plugin's own deadline for the ask (at most
2 s). The module's routing budget is 300 ms shorter, down to zero, to leave time to
return an answer before the plugin gives up on the ask.

### When routing doesn't answer

Routing gives no answer when its route can't be opened, when the daemon refuses the
request before routing reads it (`route_busy`, `module_warming`, `module_reloading`,
`target_unavailable` and the like), when the module's wait for the reply runs out, when
the reply can't be read, or when the module can't read its own records of the run. The
llm-runner contract (§12.1) counts that as `account_selection_unavailable`: the run must
not go out on a credential the runner chose itself. Only routing's answered
`account_selection_disabled` means "use your own credential", as does a stack with no
routing module at all. A routing module that is installed and restarts, or has stopped by
itself, gives no answer; only one that is missing or switched off means that there is none.

- **A run that already holds an account** keeps it: the plugin is answered `null` as
  before and goes on with the login it is using, and the Claude Code gateway answers
  503, so Claude Code retries the request.
- **A run with no account yet, on Claude Code or Antigravity**: the gateway holds the
  request and asks routing again after 1 s, doubling the wait each time routing stays silent, up to 30 s.
  Meanwhile `run.status` and the head show the run `active` with
  `awaits {party: "runner", reason: "account_selection_unavailable", since_ms, next_ms}`.
  The wait ends when routing answers, the request is abandoned (an agent can give up on a
  request without response headers after some minutes and send it again, which waits the
  same way), the run is cancelled or ends, or the module stops. Claude Code gives up after
  about six minutes. Google's agent would after five, so the Antigravity gateway sends it
  the head of an answer after one minute and keeps it waiting.
- **A run with no account yet, on OpenCode 2 or Pi**, for a plugin that asks with
  `refusals: true` and `waits_for_selection: true`: the plugin is told
  `{refused: {code: "account_selection_refused", routing_code:
  "account_selection_unavailable", retry_after_secs}}`, with the same 1 s to 30 s
  backoff, and asks again after that long. The run shows the same `awaits` meanwhile.
  A step of the conversation itself (`step: "main"`) whose run the module doesn't know yet
  gets the same answer for up to a minute. After that its run has ended, and it is told to
  send nothing.
- **A plugin that doesn't send `waits_for_selection`** is still answered `null`, and may
  send on a login of its own. This is a deliberate transition: a plugin that can't wait
  would fail the run on the refusal instead. It ends once every pinned auth plugin
  re-asks on that refusal and sends the flag.

If the run ends while it waits, its error is `account_selection_refused` with
`routing_code: "account_selection_unavailable"`.

When a run ends for good, the runner takes back account questions that did not
yield an admission it could start. It uses `route.account_release` to withdraw
any spending approval card for the question and return any unstarted reservation
and its hold. A question with no answer is released again after the runner's
deadline for that question: a release can reach routing before the original
question does. This also covers a refusal while waiting for account capacity,
and the separate questions for forks, titles and summaries. A pause or a restart
that leaves the run open does not take anything back. A question that was later
answered with an admission instead follows the normal `run_finished` path.
Releases wait in the routing outbox and are sent only to a router that advertises
`account_release`. Releasing or expiring a chat queues what is still owed before
its runs are erased.

### Waiting for capacity or a saved reset

Routing can answer "ask again at this time" instead of an account:
`no_route {reason: "concurrency_full", reset_at_ms}`. A place on an account may be taken,
or, with `waiting_for: "saved_reset"`, every account the run may use is at its limit and
a saved reset (a credit that sets a limit back early) is being used. Routing repeats that
answer for at most about a minute and then names an account or gives its normal refusal,
so nothing here counts the time. The run reads `paused` with
`awaits {party: "runner", reason: "concurrency_full", since_ms, next_ms}` meanwhile.

- **OpenCode 2 and Pi**: the plugin waits. One that asks with `refusals: true` and
  `waits_for_capacity: true` is told
  `{refused: {code: "concurrency_full", routing_code, resets_at_ms}}`, and
  `reason: "saved_reset"` too when that is what routing waits for. Any other or missing
  `waiting_for` leaves the answer without a `reason`. A question with `mode: "continue"`
  is answered the same way. A continuation `hold` with `waiting_for: "saved_reset"` is
  told as `concurrency_full` as well, with the hold's `until_ms` as `resets_at_ms`. Every
  other hold, and a plugin that doesn't set the flag, gets the refusal it always got.
- **Claude Code and Antigravity**: the module's gateway holds the agent's request and asks
  again at routing's time. That covers the first request of a run and a later one that has
  to ask for an account. It also covers a request the provider refuses with a proved usage
  limit before any reply was streamed. The gateway reports that limit, asks routing to
  continue the run, and sends the same request again on the account routing names. That can
  be another account, which writes the conversation to the prompt cache once more. An
  account that already refused the request is used again only when routing first said to
  wait. When routing names no account, the run ends on the provider's limit: Claude Code
  gets the provider's own 429. An overload, a plain 429, a 5xx, a 401 and a 403 never start
  such a question.

The wait ends at once when the agent closes the request, as it does when a person stops the
run, and nothing is sent then.

### A plugin naming the run's error

An auth plugin can't set a run error's `provider_code` on OpenCode 2, but OpenCode 2
keeps the body of the provider response a plugin returns instead of sending the request.
When its own cap ends a wait for an account, or a sign-in is needed, the plugin returns a
response (status `400` or its usual one, `application/json`) whose body is
`{"type":"error","error":{"type":"cortexkit.runner_error","provider_code":"account_selection_refused","message":"<text>"}}`,
or the same with `provider_code: "auth_required"`. The run's error then has that
`provider_code`, the contract's class for it (`transient`, or `auth_required`) and the
plugin's message; every other member is ignored. Only a body that is JSON with exactly
that `error.type` and one of those two codes counts; anything else is read as before,
and a provider's length refusal still ends the run `context_overflow`. Pi keeps no
response body: pi-ai writes `<status>: <body>` into the turn's `errorMessage`, and the
same rule reads the body from there.

A plugin whose cap fires inside account choice, before anything is sent, can only
throw. OpenCode 2 records a thrown hook error as the turn's session error of type
`unknown`, with no status and no body. Under that type, and only when the whole message
is exactly one of these texts (llm-runner §6.1), the run's error takes the named code,
its contract class and the text as its message:

| Message | `provider_code` |
|---|---|
| `No account is available yet. The wait for an account ended; send the message again to keep waiting.` | `account_selection_refused` |
| `The account for this agent needs a new sign-in. Sign in again, then send the message again.` | `auth_required` |

Auth plugins must keep emitting these exact messages until the runner recognizes their
replacements. The same text with anything added or removed, or under another error type,
is read as before.

### A connection that ends at a certificate or a proxy

A request whose connection ended at the provider's certificate or at the computer's proxy was
never sent. The run's error then has no status and one of the contract's codes:

| `provider_code` | `class` | What happened |
|---|---|---|
| `tls_untrusted` | `permanent` | nobody this computer trusts has signed the certificate, as behind an antivirus program or a company network that inspects encrypted connections |
| `tls_expired` | `permanent` | the certificate isn't valid at this computer's date and time |
| `tls_wrong_host` | `permanent` | the certificate belongs to another address, as behind a Wi-Fi that wants a sign-in first |
| `proxy_unreachable` | `transient` | the proxy can't be reached or doesn't answer |
| `proxy_refused` | `permanent` | the proxy doesn't connect to this server |
| `proxy_wants_sign_in` | `permanent` | the proxy wants a sign-in that it didn't get (status 407) |

On Claude Code and Antigravity the gateway reads this from its own connection. It doesn't
repeat a permanent one, but Antigravity's asks Google's second host when the proxy refuses the
first. The message names the proxy's host and port.

On OpenCode 2 and Pi it's read from the words of the program, and only in an error about the
connection: a `provider.transport` without a status, or a Pi message that begins with
`Connection error.`. For a certificate it's the name that OpenSSL or Node gives the fault, for
example `UNABLE_TO_VERIFY_LEAF_SIGNATURE`. A sign-in plugin that sends a request itself keeps
that name in the error it throws. For a proxy it's the status with which it refused the tunnel.
Both programs try such a request again before they give up: OpenCode 2.6.7 for about 85 seconds,
Pi 1.11.0 for about 15. Neither tells a proxy that doesn't answer from a server that doesn't, so
`proxy_unreachable` comes from them only for a proxy whose name isn't found, where that is
certain; otherwise the code stays `provider.transport` or `ProviderError`.

Routing gets no backoff for any of them, because nothing is wrong with the account.

### Spending limits

A run on a pay-per-use account can carry a spending hold, when the person set a limit
for it. A plugin marks each ask for one of the run's own model steps with
`step: "main"` (and `refusals: true`). It never marks a side request such as a title, a
summary, a compaction call or a cache warm. For a new main step on a held account after
the hold's first, Thalamus asks the budget owner before the step goes out, also when it
can't estimate the step's cost. A replay covered by an existing verdict grant does not
ask again (see [Runs paused at a spending limit](#runs-paused-at-a-spending-limit) for
what goes out unchecked).

A request stopped by a spending limit receives
`{refused: {code: "account_selection_final", routing_code: "spend_limit", spend_limit}}`.
This pauses the run for a main step; a side ask refused by routing does not pause the run.
A request that no longer belongs to the current step or run receives
`{refused: {code: "account_selection_final", routing_code: "run_ended"}}`, without
`spend_limit` or `budget_verdict`. Read run state separately. The plugin sends and bills
nothing and doesn't wait: the module resumes a paused run itself once the limit allows it.
A plugin that asks for refusals must treat `account_selection_final` as final even if it
does not recognize the other members. Legacy plugins that do not ask for refusals do not
receive this refusal object and can still use their own login.
For a budget-owner denial, the `refused` object also contains `budget_verdict:
"refuse"` or `"pending"`. A pending answer's optional approval card is
`refused.spend_limit.card_id`.
See [runs paused at a spending limit](#runs-paused-at-a-spending-limit) for the reader
and stream shapes, resumption, cancellation, hold release and Claude Code's behaviour.

### Sign-in a host can't hold

When routing answers `auth_required` (the only usable account needs a new sign-in), none
of these hosts can hold the request while a person signs in, so the module doesn't
declare `account_continue_signed_out` and never sends a `signed_out` continuation. A
plugin that asks with `refusals: true` is told `{refused: {code:
"account_selection_final", routing_code: "auth_required"}}` and sends nothing. The Claude
Code gateway refuses the request with HTTP 400. Claude Code can resend a refused
400 despite `x-should-retry: false`; no refused attempt reaches the model. The run ends
`error` with `provider_code: "auth_required"` (class `auth_required`), whose expected
party is the person, to sign in (`errors::expected_party`). Work continues with an
ordinary new send once the person has signed in. No `credential_refused` is sent for an
OAuth sign-in. An unreachable vault or unreachable routing is not this case: routing's
silence gets the account wait above, and the Claude Code gateway answers an unreachable
vault with a 503 Claude Code retries.

Per-run reuse is on by default because anthropic-auth 2.19.0 and later switch logins only
by asking `continue` or removing the old login from `candidates`. Rolling back to
anthropic-auth 2.18.0 or earlier requires a Thalamus build with reuse off: those releases
stop reporting to routing if they get back the login they just retried.

The module keeps routing's chosen account in memory for
the run, requested provider and model. It also keeps the admission id, which identifies
routing's authorization to use that account on the run. It answers later requests
from that choice, including ordinary retries and requests made while routing is
restarting. The Claude Code gateway follows the same rule. Without a matching spend-resume
grant, the first post-restart account question goes to routing. The stored admission is
used to report the run's eventual end, not to answer a new account request. A non-choice
(including a hold, refusal, capacity pause, or unavailable answer) ends reuse until
routing chooses an account again. If the plugin supplies candidates, the held
credential must still be among them.

A continuation can offer the run's own account again, when a later reading shows that its
limit was set back. The offer must name both the account and the credential of the run; one
that equals only one of them is malformed. The run keeps its admission, and the account
counts as open from the time of the offer: a report of a limit met by a request sent before
then is dropped, however late it comes. A report without `started_at_ms` counts as sent
before when the question it names was answered before the offer.

`mode: "continue"` bypasses per-run reuse. If a matching
exhausted-account report and routing's `account_continue` capability are available, the
runner sends a typed `route.account_for` continuation under the original admission and a
fresh selection ID. Otherwise the request is plain; a typed answer is not followed by a
plain ask. An `exhausted` report of a spent usage window also ends reuse when the report
matches the held credential, even if an older host accessor strips the `continue` marker.
A new chosen answer becomes the held choice.

A plugin can send a `request_id` (1–256 UTF-8 bytes) with its account question and
repeat it on reports about that choice. The bridges carry the question's ID as
`account_request_id`, separate from the transport and routing admission IDs. A report
can include `started_at_ms` (when the model request went out) and, for an `exhausted`
report, `observed_at_ms` (when the limit was seen). These are positive integer Unix
milliseconds; a time over five seconds ahead of the relay is ignored. A success does
not lift a standing limit for its login and model unless the request started after
the limit was seen. For older plugins, the relay uses the admission's original choice
time and the limit report's arrival time. Neither time is persisted.

A continuation can name the earlier question in `after` and include an `exhausted`
proof. The proof uses `account`, `credential_id`, and `limit_window` (`five_hour` or
`seven_day`), with optional `observed_at_ms`, `started_at_ms`, `pool`, `resets_at_ms`,
and `retry_after_s`. It does not use a standalone report's `account_id`, `window`, or
`resets_at` names. An auth plugin's `signed_out` proof is ignored rather than treated
as a quota limit. The relay takes the proof first if `after` belongs to this run; a
typed continuation uses only that question's evidence and only while its admission
is still the latest choice. A later report of the same proof is not sent twice.

A non-empty string `warm_credential` is relayed as it is; other values
are silently omitted by the accessor. The module accepts only a non-empty string
of at most 256 bytes, warning without the value when a supplied hint is malformed.

The hint names the credential the session is already warm on: switching accounts
can miss the provider's prompt cache and rewrite the whole conversation. The module
forwards it on `route.account_for` only for the run's own model and only when routing
advertises `account_warm_credential`. Routing alone decides whether it matters.
When routing advertises `account_first_step`, the question also says how large the run's
next model request is (`request_input_tokens`): what the provider measured for the chat's last
request plus the run's new messages, or the plan's text, its tools and those messages in a chat
without an answer. A chat that changed its program, or was imported or restored, has no measured
request here at first: then its history counts by the bytes that the next request will hold of it,
four to a token. `expected_cache_read_tokens` says how much of it the provider still has in its
cache, and stays out when nothing told the runner how long that lasts. `run_id` names the run.
Routing prices the placement by them, also for a model that a running turn changes to. A
question that is repeated keeps its numbers. Side questions carry none of the three.
A placement that answers with `first_step_nanos` covers the run's first request, so the budget
owner isn't asked about it again. There are two exceptions:
- Messages have more than doubled the request since. It is checked like a later step, for the
  added input alone, because the hold already reserves the placement's price. When the added input
  can't be priced in time, it is asked about as of unknown price. An approval that answers a
  repeated question keeps the size that was priced, too.
- The request goes to another sign-in after a failed attempt, on the same hold. It is checked for
  all its input, because the price was made for the first sign-in.
Capabilities are learned by a background `role.describe` on the existing routing
route, started at module startup and when a routing identity is first discovered.
A question without a hint never waits for describe. A question with a valid hint
can wait up to 300 ms for a pending read, within the account question's overall
two-second routing budget, not in addition to it. If support is still unknown at
that bound, the hint is omitted and one warning per routing identity records that
fact without the value. A failed read is retried only on a later question after
30 seconds; questions during that spacing do not wait.
For a retried plugin request id, the first hint decision (including no hint) is kept
with its admission attempt, so a retry after a module restart repeats the same
question even if capabilities or the plugin's hint changed.

## Session cache policy (`cache_policy`)

On OpenCode 2, hosted Pi heads and Claude Code, a caller may ask how a session's prompt
cache lives and is kept warm (llm-runner §9.3.5):
`cache: {ttl?, keep_warm?, hours?: {from, to, tz}}`. The runner carries the policy to the
component that sends the provider request: the OpenCode 2 or Pi auth plugin, or the
module's Claude Code gateway. The runner tracks cache expiry using the cache touch
reports from the plugin or gateway.

- **Declaring.** On OpenCode 2 and Pi, `thalamus-harness` declares `cache_policy` only
  while the host's configuration lists at least one provider, by the provider id the
  host uses:
  `opencode2.hosts.cache_policy` for OpenCode 2 and `pi.hosted_heads.cache_policy` for Pi
  (for example `"cache_policy": ["anthropic"]`). List a provider only once the auth plugin
  release loaded for it reads the policy through the routing accessor's `cache()`:
  declaring tells callers their request reaches a plugin that acts on it. Both lists are
  empty by default, so nothing is declared. Undeclared, a plan's `cache` is refused naming
  `plan.cache` and a send's top-level `cache` naming `cache`, as before the group existed.
  Claude Code declares it for Anthropic whenever its host runs: the gateway applies
  the run's policy directly. Claude Code also declares `cache_tool_waits` whenever its host
  runs. OpenCode 2 and Pi declare it beside `cache_policy` only while their configuration
  lists a provider. Their `keep_warm: tool_waits` support requires anthropic-auth 2.20.0 or
  later. A session may ask for the mode when its host declares it.
- **Claude Code warming.** The gateway warms the way anthropic-auth does on the other
  hosts. A warm resends the session's last real request unchanged up to its last cache
  marker. It sets `max_tokens` to 0, drops `stream`, drops a fixed thinking budget, and
  drops an `output_config` that asks for a `format`. It goes out on the same account,
  `min(5 min, ttl/2)` before the cache would expire. A failed warm is tried again 20, 40
  and 60 s later, never in the last 5 s. `auto` stops before its warms since the last
  real request cost as much as writing the cache once, at Anthropic's price ratios.
  `always` and `hours` stop after 24 warms. `tool_waits` warms as `auto` does, but only
  while the session's run is in progress with no real request on its way: a Claude Code
  run then waits on a plan tool call, or on an account for its next request. Claude Code
  sends a real request after each call, so each wait starts its cost cap afresh. A due
  warm finding the run ended stops warming (`run-ended`). Whatever the mode, a warm that
  finds the run waiting at a spending limit stops warming (`session-ended`), and the next
  real request starts it again. On a sign-in that is paid by use, each warm first asks the
  Spending Tracker, for a hold of its own, under a `request_id` that begins with `warm-`.
  It names no run, sends `card: "never"`, and states what reading the cached tokens costs,
  or no amount when the price is unknown. A used-up limit stops warming (`spend-limit`).
  Without an answer the warm counts as a failed one and is tried again. Its payer row
  carries that id as `admission_id`, and the hold goes back once the row is stored or the
  warm didn't go out. Without a Spending Tracker on the computer nothing is asked. Each
  warm is a `keep_warm` payer row and a `warm` cache touch. A warm that reads no cache, or
  an account the vault no longer serves, stops warming (`unsupported`). Each warming session's last request, account
  and counts are saved owner-only in its session folder (`keep-warm-v1`). A module
  start resumes warming from that file while the cache is still alive. The file is
  deleted when warming stops.
- **Where it goes.** A plan carries it as `plan.cache`. A session without a plan may carry
  it as a top-level `cache` on its creating send only: any later send carrying `cache` is
  refused naming `cache`, even with the same value, and so is a send carrying both a plan
  and a top-level `cache`.
- **Checks.** Before anything is accepted the runner checks the request's shape with the
  contract crate (`cache::check_plan` for a plan, `cache::check_send` for a send) and
  `hours.tz` against the IANA time zone database compiled into the module, the same on
  every platform. Each refusal is `invalid_params` naming the contract's field, such as
  `plan.cache.keep_warm` for `ttl: none` with a warming mode or `cache.hours.tz` for an
  unknown zone. A refresh's `plan.cache` is checked the same way.
- **Frozen per run.** The session keeps the latest accepted request; a refresh replaces
  it at once, even while the rest of the plan waits for its policy's point. A run takes
  the request in effect when it starts and keeps it to its end, so a refresh reaches the
  next run to start, including one whose send was accepted before the refresh, and
  never a run in progress.
- **What the plugin reads.** Each model request's answer from the module lists the
  request its run renders under, as `cache`, with `keep_warm` always stated (`off` when
  the request left it out). So does the answer at each run's start (a prompt's admission
  on OpenCode 2, the run's surface on Pi), since a run's first request can go out without
  asking the module. A run whose plan carried no request, and a request to a
  provider the configuration doesn't list, get `null`, and the auth plugin keeps its own
  settings. Core states a request on every plan it sends a runner declaring the group,
  so `null` remains for sessions created before it did, which keep the warming they had.
  The runner itself warms nothing for a run without a request. The bridge plugin or the
  Pi extension hands the value to the auth plugin through the routing handle's
  synchronous `cache()`, which is also `null` before the module has answered any request
  of the session since the host started, and always for a fork's session
  (`session.fork_prepare`), which never warms its head's cache. On OpenCode 2 and Pi the
  handle's `tool_wait()` answers `{since}`, the time the oldest plan tool call of the
  session still running in the module was handed to it, or `null`.
- **When the account is chosen again.** On OpenCode 2 the handle's synchronous
  `account_choice()` answers a name for the model, effort and speed of the session's newest
  request, 1 to 256 bytes, or `null`. A sign-in plugin that keeps one account for a whole
  turn reads it before it sets the account's headers, and asks for an account again when the
  name differs from the one it last asked with. The name changes on the request that first
  uses a choice made during the turn, and changes back if that request is refused and the
  turn returns to the earlier model. `null` means that the module can't change a turn's
  model, or is too old to say so. The plugin then asks once per turn.
- **Reports.** The auth plugin reports through the handle's `report`:
  `{kind: "cache_touch", at, ttl_ms, source}`, with the lifetime the provider applied in
  milliseconds or `"implicit"` and `source` `response` or `warm`, and
  `{kind: "cache_warm_stopped", at, reason}`. The bridge numbers them with the session's
  other reports, and sends the newest touch it couldn't deliver again just before the
  session's next report. The module keeps each session's newest touch, which sets its
  cache expiry (`at + ttl_ms`; none for `implicit`), and its newest stop with the reason
  as given. Both are kept in memory: after a module start the expiry is unknown until
  the next touch, and a session that expires, is deleted or ends for good drops them. A
  `warm` touch moves only that clock: it is never a step, a notice or spend, and never
  moves `last_prompt_tokens`. That clock is not copied onto `step.finished.v1`. On
  OpenCode 2 and Pi a hint carries cache facts only if a billing report with those facts
  was matched to its row before the hint was built (`cache` on the report's end part:
  `ttl_ms` or `implicit`, and
  `warming` and `chain` when sent). `chain` reports whether the cache continued from
  the preceding request, with a reason when it did not. A malformed `chain` (for example,
  a non-boolean `continued`) is omitted without dropping the other cache facts. Absent
  on those hints means unknown. Claude Code uses the run's policy and the gateway's
  warming reports instead of a billing match (see its step hints below).
- **Cache expiry for compaction.** For a session whose model's provider is listed, the
  compaction Setup lists `cache_expired` among the ride causes the runner detects (the
  compaction contract's rule RD5), and a step rides with `cache_expired` exactly when the
  clock proves expiry (its rule RD3): a touch arrived since the module started, the
  newest one states a lifetime, and that lifetime has passed. An unknown clock or an
  `implicit` lifetime proves nothing. Any other provider's Setup leaves `cache_expired`
  out, since its plugin reports no touches the runner could trust.

## Reads

`session.read`, `session.history` and `session.head` serve the session's history from
the runner's index. Each entry is one host message: the runner fills the envelope
(ordinal, message id, role, times, tool calls, the run it belongs to, its sender) and
the body comes from the host's own store, in the served form the runner recorded a
digest of when the message arrived (a Pi message its journal does not hold yet is
served from the copy the runner keeps until it does). A body that no longer has that digest is refused,
never served under the same id. Only finished messages are entries.

Each run copies the session's rich UI stamp (`dialect`, `catalog_digest`) when it starts;
this is its initial stamp. A mid-run apply durably records a changed stamp after the last
stored entry before the apply. Later replies of the same run use the new stamp; earlier
replies keep the old one. Readers can receive a `rich_ui_changed` live control for the
change. A pending system-text answer can update the stamp of the same provider item before
the rest of its plan applies when the runner's per-item text-byte hashes match and the
resulting effective answers' stamps agree; the run-start transaction durably records only
those stamps, not a plan application.
The stamp describes the text already taught to the model, so identical text needs no
rebuild; older records without per-item hashes keep their stamp until a change applies.

The messages behind the newest summary of an agent's chat are also sealed in files of the
runner's own, in one form for every harness. An ordinary read answers them from the harness for
as long as it has them. With `sealed_first: true`, `session.read` and `session.history` answer
every sealed message from the files: the harness isn't asked, and the row has Model Runner's
message form (`row_shape: "broca"`). Each such page and `session.head` say with
`sealed_through` up to which message that goes. The number rises with each summary and doesn't
change `history_version`. It is lower than the summary's end while the files are being written,
and 0 when nothing is sealed or the files can't be read; the harness's own rows then stand in.
When a message can't be sealed, or the sealed files are damaged, `session.head` says so with
`seal_blocked: {reason, message}`: changing the harness of this chat would be refused now with
`sealed_history_unavailable` for the same reason. A cause that passes by itself, such as a full
disk, isn't said, and the member can be missing because the runner hasn't looked yet. After a
restart it looks again.

`session.outline` says what a chat holds without its words: for each message who wrote it, how
much text and how many files and thoughts it has, which tools it called and how the calls ended,
and which run it belongs to. A reader that shows few of many messages finds them this way
(`select`) and gets the others as counts (`stretches`), also of their thoughts and of the messages
that a module sent. It then reads just those with `session.read` and `ordinals`:
1 to 200 numbers in ascending order, in place of any other position. The rows are the ones that an
ordinary read serves. `next_ordinal` names the first number of the list that the page left out,
because `max_bytes` was reached or because the next message isn't sealed while the page's are. A
number that the chat doesn't show refuses the request (`unknown_ordinal`). An outline covers up to
20,000 messages whose facts are at hand, and reads at most about 400 others; `covered` says how far
it got. The facts come from the same rows that the two reads
serve. Those that can't change any more are kept in memory, for up to 100,000 messages of all chats
together, until the module restarts.

Text a host writes into a session's messages on its own, which nobody sent, can be kept
from the model and from readers alike. A session is recorded, when it is created, with
the version of its host's rules for such text (`host_text_rules` on its stored launch;
absent is version 0, which changes nothing), and keeps that version, so a deploy never
changes what an existing session's requests or reads hold. On Claude Code, version 1
takes out the note Claude Code 2.1.318 adds after a prompt's photos, naming the copy it
saved in the session's private folder: `[Image: source: <path>]` and `[Image source:
<path>]` go, and a shrunk photo's note keeps only its size sentence, `[Image: original
WxH, displayed at wxh. Multiply coordinates by F to map to original image.]`. The
gateway takes the notes out of every request it forwards, and the session-file reader
out of every message it reads, by one rule, so the model and every read see the same
messages. That holds for a chat from another computer, too, whose notes name the folder it
had there. A note's text typed by the person stays. Version 2 takes out two more things
the same way, on both sides by one rule each. The same notes Claude Code writes inside a
tool's result, after the result's images, go as they do from a prompt. And when a run's
output cap held Claude Code's own request to go on with a cut answer (see Claude Code
notes), Claude Code merges that continuation, `Output token limit hit. Resume directly —
…`, and the `[Request interrupted by user]` marker the held request left in front of the
person's next prompt; that exact adjacent pair, each with the line feed the merge adds
and a text block after it, goes, so neither the model nor a reader sees an instruction
the run never gave or a stop the person never made. A continuation Claude Code sends on
its own when no cap held the run stays, and so does the marker of a turn the module ended
for another reason than a stop. A session an earlier build created keeps its version, and
with it these texts.

A person's stop (`stopped_reply`) leaves two things in Claude Code's session file: the
blocks of the answer that were finished, as an answer without a stop reason, and a row
`[Request interrupted by user]`. When the run ends, the runner decides about both. It leaves
the unfinished answer out of the chat, unless one of its calls ran, and always leaves out
the row, and it keeps their ids with the session. Claude Code itself goes on sending both:
the answer as a message, and the row's words merged into one user message with the prompts
or tool results next to them. The gateway takes the answer out of each request and sends
the merged message as the messages it was made of, without the row's words. The
session-file reader names the history the same way, so a prompt that was stopped before its
answer began keeps its number and its bytes. A stop that an earlier build stored stays as it
was, so no request that already went out changes. If Claude Code's process ends before it
writes the row, the chat keeps what the file holds.

A message a module's send wrote names that module as `sender`, and, beside it, the
`send_id` that send carried (`send_ids`, all three hosts): on `session.read` with
`include_display_facts: true`, and on every raw `session.history` entry. It is the value
a notice of the same send names. Both come from the send record the runner keeps beside
the message, never from the message, so neither changes its bytes, its digests or the
history version. Every send is keyed: an unkeyed `session.send` is refused before
anything is stored, as `invalid_params` naming `send_id` from the session's owner and as
`scope_owner_mismatch` from anyone else (llm-runner §9 lets a runner refuse unkeyed
non-owner sends). So no `submission_id` ever stands in for a send's `send_id`.

Claude Code can write several sent messages into one stored message: each in a text part
of its own during a turn, or joined by line feeds when they waited for the turn to end. A
message whose turn ended without an answer becomes one with the next message, too, each in
its own text parts; the runner then ties the first send to the joined message, in the same
write that replaces the first message. So a notice that follows a person's unanswered
words doesn't take them over. Then `joined_sends` on that entry and on its display row
names every send with the exact place of its words, and the entry's own members name the
first one. The runner finds the places from the digests that it kept of the sends. If they
don't account for the whole text, or there are more than 16 sends, the list is left out
and the message reads as its first sender's. Versions up to 0.1.5 named the last sender
alone for such a message; when this module starts, it corrects the chats that they left
so, and raises their history version. A Pi reply streams before Pi gives it an id; its entry
and its display row name the provisional id as `live_id`, also after a restart. Sealed
files and move packages carry neither `joined_sends` nor `live_id`.

An assistant entry names the model that wrote it as `reply_model: {provider, model}`, on
`session.read` with `include_display_facts`. OpenCode 2, Pi and Claude Code store it with the
reply. Antigravity's journal names no model, so there it is the run's. When the provider answered
with another model than the one asked for, it is the one that answered. A reply that no model
wrote, or whose id the contract doesn't allow, has none; the session's selection is never put
in its place. Sealed files and move packages carry it, so a reply keeps it when its session
changes harness.

The runner marks supported parts of a user message that the host wrote rather than the
person. A Claude Code session marks the interrupt markers it keeps (`host_code`
`interrupted` or `interrupted_for_tool_use`; Claude Code 2.1.318 writes them as
`[Request interrupted by user]` and `[Request interrupted by user for tool use]`, with a
line feed only where it merged a later message after one) and the note Claude Code adds
below an uploaded image, as far as the module keeps it in reads (no code), found from Claude Code's own rows, never from the text alone: a person's
prompt of the same text is never marked. It also marks the words Claude Code 2.1.318
adds when an answer held only reasoning, `[Your previous response had no visible
output. Please continue and produce a user-visible response.]` (`host_code`
`no_visible_output`), which it writes as a meta row of its own and merges into the user
message before that answer. `session.read` with `include_display_facts`
lists them as `host_parts` by stored part key, and the display row marks the same parts
`host`. On OpenCode 2, only a native `synthetic` row whose entire text equals one of
OpenCode 2.2.3's three fixed continuation sentences carries a code:
`continued_after_interruption`, `continued_after_output_limit` or
`continued_after_restart`. A delivery receipt naming a runner send excludes the row,
even if its words match. Reads, display rows and `tag_read` name the same text part by
the key the contract's projection gives it, `0`; compaction entries name it by its
stored key, `text`. Other synthetic notes keep only the uncoded `tag_read` host fact. Compaction entries
carry those three facts on pages and notices only after this process's Setup read
`compaction-host-parts/v1` in the provider's catalog. The marks are outside every
checksum and part digest; providers without the declaration receive the old bytes.
Claude Code compaction entries use the journal's same part keys and only its two
interrupt codes. Image notes remain unmarked there: they represent the person's
attachment and must survive summaries, including a message whose only content is an
image. Other Claude Code host facts remain read-only facts, not compaction marks.
Pi marks nothing. Raw
`session.history` entries carry no host facts. The facts are computed at each read and
never stored, and model requests don't change.

Every entry of the active path is numbered when it is stored, from 1. Pages are bounded
by count, bytes and the 4 MiB frame; a single message too large for one frame is
`reply_too_large`. `session.history` pages forward and backward with opaque cursors
anchored to an entry and the session's history version. A rewrite of history (a revert,
a resync, a store restore) raises the history version, and a cursor whose anchor moved
is `cursor_expired`. `session.head` carries the history identity, the latest run's
state, usage and the caller's own sender grant. A latest run that ended `error` has
`last_run_error`: the `class`, `retry_after_secs`, `resets_at_ms`, `provider_code` and
`limit_window` of the error `run.status` serves for it, from the same record, so a
reader can tell an account wait (`account_limit_exhausted`, `account_selection_refused`)
from a failure on the head alone.

For a chat brought in with host history, `session.adopt` schedules the first history
intake without waiting for it to finish. Background intakes run one at a time. A send
that starts a turn can move its chat ahead of the queue, but its prompt goes out only
after the history is in. `session.head` reports `history_intake: "running"` until that
first intake is complete, also while it waits in line or for its host. Then one durable
control event says `runner_event: "history_intake_ended"`, and a head read after it leaves the
member out. A template send waits
for the history before rendering its prompt, since part numbers can depend on the whole
transcript. After a restart, an interrupted intake can
continue when its host runs again or a send needs it; the restart alone doesn't start
a host for intake. A chat begun by the runner does not report `history_intake`.

A message has its host's own id. Antigravity only numbers the steps of a conversation, from
0, so its messages are `step-<N>`. A chat that changed its harness and left its closed messages
in sealed history starts a new conversation there, and the chat may have been on Antigravity
before. Message ids are unique in a chat, so the messages of such a conversation also name it:
`step-<first 8 hex digits of the conversation id>-<N>`, for example `step-a0d2ad85-12`. A read
of `step-12` in that chat is answered from sealed history. A chat that began on Antigravity,
or moved there whole, keeps `step-<N>`, and no message's name ever changes.

A tool call is named by its `call_key` wherever it is served: display rows, display
facts, notices, send receipts and live events. On OpenCode 2 it is
`<message id>/<tool item id>`; on Pi it is `<Pi session id>/<assistant entry id>/<call
id>`, which the Pi extension sends too when it runs the call in the module; on
Antigravity it is `g:<conversation id>/<message id>/<call id>`. A session
moved here from another runner with `move-sessions` keeps that runner's keys for the
calls it held, and each such call is served with `call_carrier` naming that runner (`call_identity`, `imported_call_carrier`). A call made after the move has this
module's key and no carrier. A chat that changes its harness here keeps its calls' keys in the
same way, together with their pins, times and reasons: in the new session each of them is served
with `call_carrier`, also when this module made the key. So a chat that changes its harness again,
or moves to another computer, still names the runner that made each key first.

`run.tool_calls` (`run_tool_calls`, every host) lists a run's calls in the order the
model made them, each at its reply's ordinal and its position among that reply's calls,
with its `call_key`, its outcome, the module it was dispatched to and, once its result
is stored, that result's size and ordinal. On OpenCode 2 the list is the run's call
records, taken from each reply's tool items as the reply is stored, and the result is in
the reply's own tool item. On Pi it is rebuilt at each read from the run's stored replies
and the `toolResult` entry Pi stores after each reply for each of its calls; a call Pi
reports running from a reply not stored yet is listed `indeterminate` at the ordinal that
reply will take. A Pi call is `succeeded` or `failed` once its result is stored,
`indeterminate` while it is out or if its turn ended without a result, and
`not_executed` when its reply stopped for any reason other than to use tools, since Pi
never runs those calls. On OpenCode 2 and Pi the list reads the same after a module restart:
OpenCode 2's call records and Pi's journal are durable, and on Pi the list keeps nothing
of its own but the paging cursors it hands out.

### A message sent again on a chosen model (`selected_turn`)

An app can send a message again that never reached a model, for example because the plan's
limit was used up and the person then chose another model: `session.send` with
`delivery: "selected_turn"`, the `model`, and `replaces: {send_id}` for the old message. The
runner accepts it only while its own record proves that the old message was never handed to a
harness (`replaced_send_unproven` otherwise) and while the model, effort and speed are the
session's present choice (`selection_changed` otherwise). The message waits in line and always
starts a turn of its own on exactly that model, never on a fallback. When the choice has
changed again by then, it ends `not_delivered` with the reason `selection_changed`.

After a rollback to 0.1.5, such a waiting message stays unsent.

### Another model in a running turn (`mid_run_model`)

On OpenCode 2, Pi, Claude Code and Antigravity a running turn can take another model, effort or
speed at its next request. `session.refresh` takes `model_from: "next_step"` for that, with the
`model_basis` that `session.model_change_costs` gave; without it a change counts from the next
turn. The host keeps running: its next request goes out on the new selection, and the calls
of the earlier model run to their end.

If the new model refuses its first request before it did anything, the turn goes on with
the earlier model, and `model_change_failed` names the causes. The choice then counts from the next
turn. Claude Code states a turn's effort among the messages and keeps it until the turn ends, so the gateway
adds a statement of its own behind the newest tool result when the effort changes in between.

A session says in its baseline's `session_capabilities` that it takes such a change. That is
said at each read and isn't stored.

#### What a change costs (`session.model_change_costs`)

The request of this owner-only read is `{model: PlanModel}`. It reads indexed facts
and the runner's cached model catalog; it writes nothing and does not start or
ask a host, routing, or a model provider.

The reply gives the current selection, the proposed effective selection, and the
`next_step` and `next_run` cost lists. A run that follows the session also supplies
`run_id` and an opaque `basis` tied to that run and its current selection. The app
uses `ask` to decide whether to show the choice, and includes the `basis` as
`model_basis` when applying at the next step. Without a following run, `ask` is
false even when the answer lists next-run costs.

The lists may name `reasoning_lost`, `turn_reasoning_lost` (next step only),
`cache_lost`, `too_long`, `attachments_unreadable`, `effort_replaced`, and
`unavailable`. Cache cost uses the newest finished main request's input, cache
read, and cache write tokens, not the turn's sum. The runner reads at most 512
history entries. A reply by a model that signs its reasoning counts as possibly
carrying it if the reply came after the signed floor, the point through which the
runner already strips signed reasoning from requests. Unknown
facts are omitted, and the app asks when there is a following run and those facts
could affect the choice. Pricing and which account pays are not part of this read.

### The applied plan (`session.plan_view`)

`session.plan_view` (`plan_view`) serves the plan in force as the plan built it, on
OpenCode 2, Claude Code, Antigravity and Pi heads, admitted as `session.read` is (owner,
and the plan's `readers`). It is a read of what the runner holds: it writes nothing and
asks no host or provider.

- `generation` is the applied generation; `system.text` is the plan's providers' system
  text joined as the plan built it. Only the joined text is kept, so `system.items` is
  never served.
- `tools` are the plan's tool definitions in the order the host offers them. On Pi,
  existing active tools keep their relative order and newly active tools are appended.
  Pi reports that order on its attach watch, when reopening, and when confirming a
  plan install. The view follows the reported order. If the report for the applied
  generation is missing or does not list each plan tool exactly once, the read is
  refused `transient` with `detail {cause: "awaiting_plan_applied"}`. A temporary
  `submit_result` tool in an on-demand Pi session is ignored for this check. A login
  plugin or Claude Code's gateway may rename tools afterwards, which is
  why the reply says `as_planned: true`. Each schema has its keys in the order the model
  is offered them, which is sorted. `provider` is the module whose catalog answered the
  tool. The runner records that per plan generation. A session stored by a build before
  that was kept is served from its plan's own composition, which lists each provider's
  tools and is kept with the session's compaction item, when that composition's digest
  is the one the plan in force was applied with. A session that has neither (no
  compaction item, and providers recorded for an earlier plan) is refused `transient`
  with `detail {cause: "awaiting_plan_applied"}` until its next plan change is applied
  (its next `plan_applied` event). That can take hours, so a reader reads again then or
  when its window next opens, not on a timer. `tokens` is the runner's
  count of each offered definition's compact JSON (`name`, `description`, and
  `input_schema`) with the session model's tokenizer family, or an estimate at four
  bytes per token when no model or built-in tokenizer is available, always marked
  inexact because the provider's tool-definition framing is not measured.
  The notice's `tools_tokens` sums those same per-tool counts and its `system_tokens`
  counts the system text, and request sizing reuses these counts without including
  stored tool registration metadata.
- `applied_at_ms` is never served: no build records when a plan applied.
- `newest_step` names the newest model request the runner handed over under the plan in
  force, `at_ms` being the runner's clock when it released the request to its host
  (OpenCode 2, Pi) or forwarded it (Claude Code, Antigravity), not the provider's. It is kept in
  memory only, so it is absent after a restart and after a newer plan applies until the
  next request. `reply_mid` is never served: the runner doesn't link a request to its
  reply.
- `pending` names a newer plan accepted and not yet applied. Its `notes` are what the
  model was told of it through a plan note (OpenCode 2, Claude Code), each text exactly
  as the model got it, as a message (OpenCode 2) or block (Claude Code) of its own, in
  that order; absent while the model hasn't been told. Antigravity tells the model
  nothing before a change applies, so its `pending` carries no `notes`.
- `reply_method` tells readers how the plan expects the assistant to answer: through the `say`
  tool or in plain `text`. OpenCode 2, Pi, Claude Code and Antigravity report the applied method in
  `session.plan_view`. Each assistant reply keeps the method in force when it was
  written, even if the plan later changes. Display history includes it; `session.read`
  includes it only with `include_reply_method: true`. An absent method is unknown.
  Readers following a live turn start with `last_run_reply_method` at the head's cursor
  and follow `run_started` and `reply_method_changed`. A pending plan never changes
  the method. The method is for display only and does not change model requests.
- Where `role.describe` declares `answer_check`, a plan may name an answer tool
  and reminder text: `"answer_check": {"tool": "say", "text": "Answer with say."}`.
  The runner checks the applied plan when a run ends on its own. It checks only
  an offered tool and only a person's message the model had in a request. The
  ending plan decides who is a person, including a named sender's predecessor
  or successor. A successful call must come from a request that carried the
  message itself, not just its summary.
  If there is no answer, the runner sends the reminder once in the same run.
  It goes out as ordinary text and is marked as a host message with no sender.
  It counts as a step and never opens a spending card. Before output, a refusal
  or a retry wait leaves the run completed. The runner stops a waiting host
  before ending the run. Short retries inside the step still work. A stored
  failure is not tried again after a restart. If the prompt never reached the
  host, there is no reminder row. `session.plan_view` does not report this member.
- With `turn_end_stamp`, a reply
  keeps the closing word in force when its step was sent: a string, `null` for
  a plan with no word, or absent when there was no plan or the word is unknown.
  The runner does not use today's plan to fill in an old reply's missing stamp.
  Display history and `run_started` carry
  `turn_end_word`; `session.read` carries it only with `include_turn_end_word: true`.
  `session.head` reports `plan_reply` from the applied plan, without fetching
  the plan or moving `history_version` or `updated_at`. Live readers start with
  that value at the head's cursor, or with `run_started`, then follow
  `turn_end_word_changed` at durable mid-run applies before the next step.
  Readers accept stamps on incoming computer moves and harness move packages,
  and exports include stamps when known. A change of
  harness within the same runner keeps stamps beside messages transferred after
  a sealed border. The older move path without a border requires the switch:
  a rolled-back source build would reject those display facts on a later move.
- `turn_end_word` (the `turn_end_word` group, llm-runner §9.27, on all four harnesses)
  is the current plan's end-of-turn word, the fixed word its guidance tells
  the model to end a turn with when it has already answered through a tool. Apps hide a
  closing line that is that word. It is absent when the plan in force carries none. A
  pending plan's word is never served: the runner keeps it with the pending change
  (`PendingPlan::turn_end_word`) and copies it to the session's record
  (`SessionRecord::turn_end_word`) only when that change applies, by whichever path it
  applies (at a run's start, idle, mid-run, or after its plan notes). A plan without a
  word clears it then. A change that differs from the plan in force only in its word
  touches no surface: under every rung it applies at the next run's start, never idle or
  at a mid-run riding point, and writes no plan note and asks for no surface-change
  ride. The word is display data: it never reaches the model, though it is
  part of the plan's identity like any other member.
  At admission (`plan::PlanSpec::decode_with`, before anything is fetched or written) a
  word is refused `invalid_params {field: "plan.turn_end_word"}` unless it is a string
  of 1 to 32 bytes with no leading or trailing whitespace, control character or line
  break, and on the fallback list, which serves no `session.plan_view` and so can't
  declare it, any word is refused the same way. A build from
  before the group ignores the stored member and drops it when it rewrites the record,
  so after a rollback and a return the view leaves the word out until the next plan
  applies.
- A session without an applied plan, or unknown to the runner, is refused `no_plan`; a
  reply that wouldn't fit the daemon's 4,194,304-byte frame with its 21-byte header is
  refused `too_large`.

The versioned `session-plan-view-v1` sample set in
`crates/thalamus-harness-module/test-vectors/session-plan-view-v1/` records the exact
request params and wire reply bodies for OpenCode 2 and Claude Code, including a
pending change, its application, and the no-plan and not-ready refusals. Its README
describes provenance and deliberately absent fields; `SHA256SUMS` pins every file.

### Earlier messages kept aside

After a restore, Backup and Restore can keep earlier messages when a gap makes it
impossible to join them to the chat. The four hosted harnesses declare `kept_parts`.
`session.head` shows a locally cached count when known and nonzero; it never waits
for Backup and Restore. The count is refreshed every ten minutes and when a list
finds a different count. `session.kept_parts` asks for the current list and says
which parts can be read. Only parts bound to that chat's lifetime are listed,
counted, saved, read or dropped. After a chat moves to a different harness, the parts
stay with the old session, even though its head no longer answers.

To save a part, ask `session.kept_part_file` for a Markdown document. It contains
only what a person could see in the chat and ends with a notice that messages are
missing. Once it is ready, read it in pages of at most 131,072 bytes with
`session.kept_part_read` and verify the whole file against the reported SHA-256
before saving it. `session.kept_part_drop` deletes the part and its prepared file,
not the chat. Only the owner or a recognized app of the person that can read the
session may do that. An operation interrupted by a restart of Backup and Restore
can be retried from the beginning. A file for a deleted chat is `kept_part_gone`,
even if it was ready earlier. The runner does not offer these operations on personal
app sessions.

## Subscriptions

`session.subscribe` replays the session's durable control events from `from`
(`"start"`, `"live"` or a cursor) and then follows them, merged with a best-effort
display lane carrying the text and reasoning a reply is writing. Every frame has a
`seq` per subscription; a `display_gap`, or a gap in `seq`, tells the reader to reattach.
An open subscription waits on the session's change signal instead of polling. A cursor
from another session, an earlier history line or before a store restore is
`cursor_expired`. A subscription ends with the refusal that a new one would get when its
caller may no longer read the session, or the chat went to live
[elsewhere](#a-chat-that-lives-elsewhere).

A reply's words come after the events of the messages before it, also when one of those joined
the turn just before. When the host or the store is too busy to have them stored within three
seconds, the words go first. An attach during a step starts with the words of the step's reply so
far, whether the host has stored the reply already or not.

With `lanes: ["control"]` a reader follows a chat without its live words: it gets every
control event and none of the display lane, and it isn't woken for words either. An attach in
the middle of a step still replays that step's control events. A `display_gap` ends such a
stream when it can't go on, for example after an undo.

With `block_order: true` each block of a reply is announced with its position before its
words, and words wait until every block up to theirs has started. When a reply's words
waited more than half a second, the runner logs one line at the reply's end (target
`thalamus-harness.display`, "a reply's live words were held back from ordered readers")
with the message id, how many pieces waited, the longest wait and the block they waited
for. Antigravity announces a reply's thinking and words as they stream and its calls when the
reply is stored. Its thinking stands beside the stored message, so `part_orders` leaves that
position empty. Claude Code keeps a reply's tool calls behind all of its text, so a reply with text
after a call streams in the order the model wrote it but is stored without `part_orders`.

## Compaction

A plan's `compaction_item` names the session's compaction provider. The runner sends it
Setup, a notice after each durable write and a ride before a request that needs a new
view, and serves it, on the route it opens with `role_versions` naming
`compaction-runner/v1`, `session.entries`, `session.apply_view` and
`session.applied_view`, admitting only the provider the session's applied plan names.
Every model request is rendered from the applied view. A turn whose provider manages no
view of the session (its Setup was refused or went unanswered, and no view is applied)
ends `error` with `compaction_unavailable` before any model call.

An OpenCode 2 or Claude Code session's Setup names no `child_harness`: the provider's
child sessions (its summarizers) run on the session's own harness. Pi and Antigravity prefer
an off-host summarizer: Setup names OpenCode 2 if it can start sessions, then another
harness that can in name order, then the session's own if it can. If no harness can start
sessions, Setup names none and the runner logs a warning without refusing the session.

Every Setup sends `view_anchor: true`, which tells
the provider it may send views with `built_through` and `new_signed`: the runner checks a view's checksum over its `built_through` and `new_signed` and plans
a `new_signed: "strip"` view through the view library's `plan_view`, so the provider may
send both members; on Claude Code the gateway leaves the signed parts such a plan drops
out of the request. `session.applied_view` answers
`applied_by`, the module the daemon attested for the call that handed the applied view
over, or the session's provider for a view a ride answered; a view applied by an earlier
build, and a moved session's first view, answer without it. A plan change may add a
compaction item to a session without one; removing the item, or changing its provider,
preset or params, is refused with `invalid_params` naming `plan.compaction_item`.

An entry for a user message whose send was marked `speaks_for` carries
`speaks_for {agent_id, name?}`, copied from the stored send, so the provider reads the
words as that agent's, never the person's. It goes only to a provider whose running catalog
entry listed `compaction-entry-speaks-for/v1` when the runner last called Setup. Installed
but stopped modules are ignored. Each Setup reads the daemon's catalog again and keeps the
answer, across module restarts, until the next Setup; a catalog that can't be read counts
as no declaration. Any other provider gets
entries byte for byte as before. The member is in no checksum, so marks stored before
entries carried them are served on old messages too, with no digest, history version or
view changing, and gaining one sends no notice.

A session that gains a provider by a plan change sends it Setup at its first model
request after the change applies, naming the history already there. On OpenCode 2 that
is the run's first request, which renders under the change it is offered; the provider
is set up again at the next request, since its calls were refused until the plugin
confirmed it had installed the change's tools and system text for that request. Once
Setup answers `ready`, requests render the existing history unreduced until the
provider applies its first view. The runner requests a new view (`compaction.ride`
with cause `over_limit`) after a model provider rejects a request for its length or
Claude Code's own context guard refuses it, not on the basis of the runner's size estimate.
The flow is described in the
[architecture](../ARCHITECTURE.md#compaction).

On Claude Code the module's gateway renders each main-thread request from the view, and
the host has Claude Code store the view's marker through its `/compact` command. A step
the gateway can't render from the view (a message of the request the session file
doesn't hold within 2 s, or a marker in a shape other than Claude Code 2.1.318's) is
answered with HTTP 400 `invalid_request_error` and `x-should-retry: false`. Claude Code
can resend the request anyway. If every attempt is refused, nothing reaches the
model and the run ends `error` with `compaction_unavailable`. A Claude Code session whose
plan names no compaction provider skips that render. A refusal from the model provider
itself follows the [provider HTTP 400 rules](#claude-code-notes), not this gateway check.

The Claude Code and Antigravity gateways also check before each request that the
[model catalog](model-facts.md#trust) the run started with is still trusted. If it isn't,
nothing reaches the provider or is billed, and the run ends `error` / `catalog_withdrawn`,
`class: "transient"`. `error.cause` is absent for a withdrawal, `model_list_replaced` when
another catalog is trusted now, and `trust_record_unreadable` when that can't be told. An
OpenCode 2 or Pi plugin that refuses a request for the same reasons reports
`catalog_withdrawn`, `catalog_replaced` or `catalog_unchecked`, and its run ends the same way.

A send accepted before a withdrawal stays queued until its own turn is due. If no turn may
start then, it ends `not_delivered` with reason `catalog_withdrawn`, and its run ends `error`
with the same code and no model step, in one write. If only the session's program has to be
replaced, the send waits for the replacement, as during a host update.

A send also ends `not_delivered`, with reason `host_unavailable`, when no host took it within
five minutes of its turn being due. `error.cause` on its run says why. Such a send doesn't go
out later by itself.

When the person switches a harness off, the module starts anew without it, and what waits in
its chats ends at once, not after five minutes. An answer that the restart cut, or that waited
for the plan's limit or for an approval, ends `error` with class `host_unavailable`, cause
`switched_off` and a sentence that names the switch. Every message that no host had taken ends
`not_delivered` as above, and its run has the same cause, the `detail` that a new send would be
refused with, and its sentence. The chat can be read and subscribed to while its harness is
off. A chat on hold keeps what waits in it until it is woken.

Reason `start_refused` says that the send's own run was refused before its first step, and the
run's error says why: no turn can run on its model any more, the session's scope ended, the
program couldn't start with a plan change that the turn needs, or the send waited for the plan's
limit for 14 days. A run whose routing decision was refused ends its send the same way; versions
before 0.1.14 said `routing_refused` there.

A `session.entries` read that needs messages from before the session's window (the
messages after its cut) reads just those messages from the host, and numbers their parts
from the part numbers the runner keeps for each message. The messages a session held
before the runner kept those numbers get them from a fill that runs in the background
after the module starts, one session at a time; a read that needs a message the fill
hasn't reached asks it to serve that session first and waits up to 20 s. Past that the
read is refused `transient` with detail `{"cause": "index_filling", "retry_after_ms":
5000}` (the compaction contract's names from its 0.4.4), and once the fill completes the
session's provider gets one notice with nothing new in it (the next `seq`, the session's
newest entry, no entries, no events), so it reads again. A message the fill wrote below
the window is served only once the fill's count passed its check.

The compaction contract (0.4.5, T9) numbers a session's parts per stretch between two
stored checkpoints. The runner stores none below a window, so its stretches are the
history from the session's start (or a moved session's move cut) up to the window's base,
and a moved session's moved history. When counting a stretch's numbered parts doesn't
land on its checkpoints, or one of its messages no longer matches the body taken in, the
whole stretch's numbers are unknown (`numbers_unfillable` in the log and in health). The
stretch is fixed in the store before any read serves it and never changes after. To a
provider that declares `compaction-numbers-unknown/v1` its entries are served with their
numbered parts carrying no number, the entry checksum over the parts as served, and the
entry marked `numbers_unknown: true`; to any other provider the read is refused
`numbers_unknown`. A `select: tags` read naming a number of the stretch is refused whole,
`numbers_unknown` with detail `{"tags": [...]}`, and llm-runner `tag_read` answers
`unknown_tag` with `detail.cause: "numbers_unknown"` for a number no request recorded.
A view must cut through the stretch's newest message holding a numbered part or later,
else it is refused `cut_before_numbers` with detail `unknown_through`: when the provider
hands it over, when it comes as the answer to a ride (the runner's request for a new view
before a model request), and at each step boundary.

A read before the window that can't read what it needs is refused `transient` too: cause
`read_failed` (`retry_after_ms` 5000) when the runner's store or the session's host
couldn't be read just now, and `index_mismatch` (`retry_after_ms` 600000) when the
runner's index and the host's history disagree (a message the index names that the host
no longer holds, say). Each is logged as one WARN with the session, the selection and the
cause, and counted in health (`read_refusals`). A `read_failed` read is tried again in the
background, first after 5 s and then after a wait doubling up to 5 minutes, two at a time
across the module, until it can be answered; the provider then gets one notice as after
`index_filling`. The retry is dropped when the session writes or its provider reads it
successfully. None of these reads is ever answered by reading the session's whole
transcript instead; only a `tags` read whose numbers no request recorded still does.

## Retention

A send starting an OpenCode 2, Claude Code, Antigravity or on-demand Pi session may set `retention`
in seconds, at most one year. Listed Pi heads refuse this field. An idle session expires
at its last activity plus its retention; the removal is journaled outside the store and
the session's records are erased within five minutes. Reads of an expired session are
refused `expired`.

Every host also serves `session_retention`. A send can set a
`retention_policy` instead of `retention`, and the session's owner can end it
with `session.release`. A released session stays readable while it drains or
waits on Astrocyte. When the daemon catalog confirms Astrocyte is not installed,
cleanup uses the usual retention times without waiting on billing reads. A catalog
that can't be read does not waive the wait. After the runner commits the removal, retries of release
answer `absent`. The host's copy is removed by retried cleanup and can briefly
outlive the release if the host can't be reached.

On Pi, the end of a chat depends on who made its files:

- **A chat a send started.** Once it is idle, its Pi is stopped through its holder. The
  chat stays readable until Astrocyte, if installed, has acknowledged reading the journal,
  usually within a minute. Then the runner erases its records and uploads,
  and Pi's folder for it under `<data>/pi-sessions/`: the journal and the saved fork bases.
  A module restart in between changes nothing. The next send starts a new incarnation.
- **A listed head.** Its journal belongs to the person who listed it and stays, byte for
  byte, as does the listing. Everything the module made for the chat goes: its records,
  uploads and saved fork bases. Its Pi is stopped, and isn't started again while the chat
  stays released, also after a module restart. That is no fault: health stays as it was and
  names the head under `released_pi_heads`, and `pi-head list` names it too, with the
  `pi-head remove` that ends the listing. When the owner adopts the chat again,
  `session.adopt` answers `transient` while the head starts, and then the chat goes on as a
  new incarnation read from its journal. An adoption may carry any `retention_policy`; when
  a `days` or `none` policy runs out, the head ends as at a release.

When `role.describe` advertises `session_retention.release_expect: true`, copy
`incarnation`, `history_version` and, when present, `last_ordinal` from
`session.head` into `session.release`'s `expect` object. An absent `last_ordinal`
matches only an empty transcript. For a live, unreleased session, the runner
first compares those values with the current stored head. A mismatch returns
`revision_changed` with the current `detail.head`. If they match but a run is
active or paused or a send is queued, it returns `run_active` with `detail.state`
set to `active`, `paused` or `queued`. Neither refusal records a release or
schedules cleanup. Read the head and decide again instead of retrying the same
request. Conditional release is still owner-only; pending and absent sessions
answer as they do for unconditional release. For a chat that lives on another
computer or in an archive it is refused as held elsewhere, because only an old copy
is here to compare with; without `expect` that copy is deleted. Omit `expect` to keep
the existing behavior, including release while a run is active.

Releasing a streamed head also schedules a separate check of the agent's identity.
The runner asks Entorhinal `agent.resolve` for the agent from the head's own scope
stamp. It keeps Engram history on a merge or if the agent is still live. Only two
`retired` answers with reason `deleted`, at least one minute apart, authorize
discard. The runner stops writing that head's stream, then asks Engram to discard
its active container and any distinct legacy container recorded for the same head.
Transient failures retry with bounded backoff, and once an hour after the twelfth in
a row, for as long as they last. The `agent_stream_discard` health component shows
that they last, and it shows a permanent refusal, which ends the retries. The scheduled
check and confirmation survive restart. This does not change the release reply
or delay removal of the local session.

### A chat that lives elsewhere

When a chat has moved to another computer or into an archive
([agent moves](module-surface.md#agent-moves)), this computer keeps a copy, so that the chat
can come back without being sent whole. The copy is out of date from the first message
elsewhere, so it answers nobody. Every operation on the session is refused
`session_held_elsewhere`, which isn't retryable, before a host is started: sends, reads, media
and uploads, every status and `run.result`, side questions, the compaction provider's
`session.entries` and `session.apply_view`, the calls of a change of harness and new
subscriptions. A subscription that is open when the copy is closed ends with the same refusal.
`detail` holds `holder`, the other computer's box id if it is known, or `archive`. While a
move isn't final, reads are still answered. The same holds for a session of a restored store
whose chat is known to be in use on another computer. `events_get` still answers: it names an
event that was published, not a session.

Two operations are left: `role.describe`, and `session.release` from the session's owner,
which the coordinator sends once the agent is retired. It deletes what is left here: the
session's records, its harness's own files as at any other release, and its sealed part unless
another session or part names it. The answer is `deleted`, `pending` while the deletion has to
wait (it goes on by itself, also after a restart), and `absent` on a repeat. The name stays
held, so a send never begins a new chat under it. Only a move or a restore that brings the chat
here ends that.

This release never discards the chat's stream in Engram, because the computer that has the
chat writes it. The check of the agent's identity goes on as described above: it begins when
a move closes the copy, and for a restored session with its release. So the stream of an
agent that is confirmed as deleted is still cleared when the computer that had the chat is
lost.

## Forks (`fork_answer`)

On OpenCode 2, Pi, Claude Code and Antigravity a fork answers side questions against a
head's newest model request, without writing to the head's history. It reuses the head's
request prefix so a provider can serve that prefix from its prompt cache.

- **Callers.** A plan's `fork_callers` lists the modules, each by its bare module id as
  in `readers` (never `reserved:<module id>`), that may prepare forks on the session; the owner is admitted only when
  listed, and an absent or empty list admits nobody. Its shape is checked at admission
  and refresh (`invalid_params {field: "plan.fork_callers"}`). A refresh that drops a
  principal revokes every fork it prepared, permanently. A fork is
  bound to its principal: anyone else's ask or end is `unknown_fork`.
- **The base.** A fork's base is the newest model request the head had sent when the
  fork was prepared, exactly as it went out, with the head's answer to it when that
  answer was finished by then and asks for no tool. The answer is rendered as the head's
  own next request carries it, so the fork's request is a prefix of that request. The
  OpenCode 2 plugin builds most requests itself and keeps each session's last eight,
  each stamped with the time it went out. `session.fork_prepare {}` records the moment
  of the prepare and the newest message the head stores then. A stored message alone
  does not prove the head sent a model request; the runner also checks the base with
  the host. It refuses `fork_base_unavailable` if it cannot establish the base or if
  the head's last routing admission does not match its provider and model. Preparing
  is allowed while the head runs.
- **An OpenCode 2 head with no kept request.** The plugin keeps requests in memory only.
  OpenCode unloads a session folder's plugins after an hour without session activity,
  and a replaced server starts with none kept. A head in that state has sent nothing since,
  and its own next request would be rendered in full from its stored messages. Its
  fork's base is rendered the same way: the messages the head stored at the prepare,
  under the system text, tools, compaction view and notes its last request went out
  under, which are the ones in force (a view or plan change handed over meanwhile waits
  for the head's next request). The head's last reply is part of the base when it is
  finished and asks for no tool. Nothing of the head changes, and its compaction
  provider is sent nothing.
- **The OpenCode 2 fork's session.** Prepare creates an empty session of its own on
  the head's server, on the head's model, with no parent: OpenCode 2.3.0 wakes a parent with a
  report of its child's work, which the head must never get. A route whose prompt cache
  follows content (Anthropic) still reads the head's prefix. Nothing of the head is copied.
- **An OpenCode 2 ask.** `session.fork_ask {fork_id, ask_id, question}` posts the question
  in the child session. At the fork's first model request the plugin takes the base, the newest
  request it sent for the head at or before the prepare, and keeps it for the fork's
  life. What the head sends after the prepare never moves the base, before the first
  question or after it. The fork's earlier questions and answers and the new question
  follow the base. A base once taken is also written to a file in the shared server's
  own state folder (readable by this user only, deleted after six hours), so a fork
  keeps answering from it after the server is replaced. An ask is refused
  `fork_base_unavailable`, and reaches no model, when the plugin no longer keeps the
  request for a fork's first question because the head has sent more than eight since,
  when a head with no kept request stored a message after the prepare, when a fork that already asked has
  its base neither in memory nor in its file, or when the head no longer holds the
  message it stored at the prepare or the messages the request carried (an undo, a cut
  of its history). The caller's remedy is a new fork. On a route that marks prompt-cache breakpoints, OpenCode moves the last
  one onto the fork's newest message; nothing else differs from the head's bytes.
- **Answers.** `{answer, finish, usage}`: `end_turn`, `max_tokens`, `tool_call_refused`
  (the text before a tool call; no tool runs, and the fork ends) or `model_error` (the
  question and any partial answer never join the fork). Answers are stored per
  `(fork_id, ask_id)` and replay unchanged, kept at least an hour after the fork ends or
  expires; a different question under the same `ask_id` is `ask_id_reuse`. One question is
  asked at a time (`fork_busy`). A fork expires `fork_idle_s` (600) after its prepare or
  its last answered question; after that a new question is `unknown_fork`, and an ended
  fork's is `fork_ended`. An ask in flight at a module restart is stored as
  `model_error` when the fork is next used.
- **A stopped tool-aware ask.** After a timeout or cancellation, only the ask waits
  up to five seconds for reports on model requests it already granted. No new request
  or tool call starts and no tool result goes back to the model. Ending the fork still
  closes admission without stopping or waiting for the admitted ask. The stored
  `model_error` answer includes the usage of the requests that went out, but the
  partial reply never joins the branch. A cut request keeps what the provider reported;
  once its reply began, missing counts may be estimated from the request and from the
  text, visible thinking and tool arguments received so far. The `cut` payer row names
  the filled counters in `usage_json.estimated` and carries the spending admission when
  there was one. The hold isn't returned as unused after a reply started. Plain asks
  without tool policy or framing keep their existing behavior, as does module restart.
- **Effort (`fork_effort`).** An ask may carry `effort` (`low`, `medium` or `high`), a
  hint that the question may run at a lower effort than the head's request it answers
  from. Effort is only ever lowered, never raised, and only on a model whose per-message
  effort change keeps the head's cached prefix: Anthropic's Claude Fable 5.1 and 5.2, and
  Claude Opus 5.5 and Sonnet 5.5 when the head's request used adaptive thinking.
  Anthropic documents that a per-message effort change leaves everything before it
  unchanged, while a top-level change can invalidate the cache, so the question carries
  one per-message change right before it, and the request keeps the head's top-level
  effort. On OpenCode 2 the module also switches the fork's session to the lowered
  variant. On Pi the extension asks the sign-in plugin for it. On Claude Code the gateway
  places it, when the head's request went with a per-message effort beta. Antigravity
  doesn't declare `fork_effort`: Google serves each effort of a model as a model of its own,
  so a question at another effort would miss the head's cached prefix. The answer names
  `effort_applied` only when the request carried the lowered effort; an answer without it ran at
  the head's effort. `effort` is part of the ask's identity: the same `ask_id` with another effort
  is `ask_id_reuse`.
- **On Pi.** Prepare does not create a Pi process or a journal. The head's extension
  keeps its recent requests and sends the fork's request outside Pi's agent loop. The
  first ask saves a private base beside the head's journal before it sends. A later
  ask can load that base after a restart; the provider, model, API and endpoint must
  still match Pi's live registry. An unasked fork can instead rebuild when the head's
  history and tool declarations still fit. That rebuild uses the current Pi model and
  thinking settings; it does not prove that the entire original request was identical.
  If a used fork's saved base is missing or unreadable, its asks are refused rather
  than rebuilt. On Unix, a private staging file stamped for a failed attempt can
  prove that publication and sending never finished, so an interrupted first save
  can retry the usual first-ask checks. Windows does not use this proof; after an
  answered ask there, a missing base is always refused. An ask on a parked managed Pi
  head uses the session mutation lock to coordinate the wake with other changes to
  that head.
  The fork has a separate session name for auth and billing, but nothing is written
  to the head's journal.
- **On Claude Code.** Every request of a Claude Code head passes through the module's
  gateway, which keeps each session's last eight main-thread requests in memory, as they
  went out and with the time they did, and the reply to each. A photo or file that several of
  them hold is kept once, and past 64 MiB the oldest requests go. The gateway sends a fork's
  request itself, on the fork's account: the kept request as it went out, then the
  head's answer to it when that answer had ended a turn by the prepare without asking
  for a tool, the fork's earlier questions and answers, and the question. No Claude Code
  process is involved, and nothing is written to the head's session file. Prepare saves
  the kept base in a private file beside the head's files, so that fork can still ask
  after a restart empties the gateway's memory. A prepare without a kept request can
  return a fork id, but its asks are refused `fork_base_unavailable`: the gateway cannot
  rebuild Claude Code's request from its journal. Each fork request is billed as one
  `fork_answer` payer row under the fork's own session, which no billing roots file lists.
- **On Antigravity.** Every model request of a chat passes through the module's gateway,
  which keeps each chat's last eight planner requests in memory as it does Claude Code's
  (never a title or a checkpoint the agent asks for itself). The gateway sends a fork's
  request itself, and no agent and no step journal sees it. It is the kept request with
  items after its `contents`: the chat's answer, when it had ended a turn by the prepare
  without asking for a tool, the fork's earlier questions and answers, and the question.
  An answer goes back in the form the agent sends its own: the model's thinking as one
  part when Google signed the words after it, then the words as one part with that
  signature. For a chat that has a
  compaction provider the gateway leaves earlier thinking out of every request, so its
  forks leave it out too. A fork keeps the rule of its base for all its questions. The
  chat's own next request can still differ there by the part number a compaction view puts
  before that answer. Every other member
  is the same bytes, except `maxOutputTokens`, which is lowered to the session's own cap.
  Google's `sessionId` and conversation are the chat's, while the fork has a trajectory
  and request ids of its own, so the chat's step count never moves. Prepare saves the
  base in the chat's folder, and every ask reads it from there. A chat with no kept
  request (nothing sent since the module started) is refused `fork_base_unavailable` at
  the prepare, before it gets a fork id. Each request is billed as one `fork_answer` payer
  row under the fork's own session. When Google reports the account full or suspended,
  routing hears it under the fork's own admission.
- **Saved-base cleanup.** Thalamus retention removes the files of a Pi, Claude Code or
  Antigravity fork when it ends, expires or is revoked and has no ask in flight, also
  while its host is switched off.
- **The head never sees it.** A fork writes nothing of the head's transcript, events,
  notices, conditions or usage and never reaches its compaction provider. Apart from
  waking a parked Pi, the fork does not take a head lock. Its spend is returned in the
  ask's `usage` and kept on the fork's own ask record, under the attempt's own run id.
- **Accounts.** When routing admitted the head's account, each attempt asks routing for
  that account itself (`requested_account`, `hold_wait_max_s: 0`, a `fork:` conversation
  key and admission id, without a `warm_credential` hint) when the plugin asks for its model request, before any model
  call. When routing declares `account_fork_of`, the request names the head's newest
  admission the module holds in memory for the same routing module, provider and model
  (`fork_of`) instead of `requested_account`, and routing admits on that exact account;
  any routing refusal of such a request is `fork_account_held`, with routing's detail. With
  no such admission (after a module restart, before the head runs) the request is as
  above. Another account, credential or tier, or a routing account hold, is refused `fork_account_held`;
  any other routing refusal `fork_account_blocked`. Every admission is released with
  `run_finished`. A fork prepared after a module restart, before the head has run again, has
  no account to ask for: the attempt goes out on the one routing names, and is held when
  routing doesn't answer.
  A pay-per-use side question can have a spending hold of its own. Later requests that
  use that hold are checked before they go out. A limit reached there ends the question
  rather than pausing it: the answer is `finish: "model_error"` with the usage of the
  requests that went out and `error: {code: "spend_limit_reached", detail}`, whose detail
  names the limit. Any other refusal after the first request ends it in the same way, with
  its own code. A question that a timeout or its caller stopped has no `error`. An ended question releases its hold
  unless a granted request may have begun a reply that was cut or whose usage was not recorded.
- **OpenCode 2 billing and cleanup.** A fork's child session is declared to Astrocyte
  in the billing roots file's shared entry before it is created, as its own item:
  `session_ref` is the fork's id and `owner_principal` the head's owner. Once the fork takes no more questions
  (ended, expired or revoked) and has none in flight, the item is marked `done` with
  `done_at_ms`. The child is deleted once Astrocyte's `watermark.get` is at or past
  `done_at_ms` plus 60 s. If the daemon catalog confirms Astrocyte is not installed,
  the published `done` item is enough to allow deletion. The child's item then leaves
  the file. The fork's records go
  once the child is gone and an hour has passed since the fork finished.
  The cut bill uses the account of the request even when the sign-in plugin sends no
  report. A late report with the same provider response id does not create another
  bill. Without that id, a late report may still be counted separately: the runner
  cannot tell it from a different request and does not discard it.

## Moving a head to Broca (`session.export`)

Core moves a head from this runner to Broca, CortexKit's own model runner: it holds the
head (sends it nothing more), calls `session.export {session_ref}` on the session's
route, and hands the file it names to Broca's `session.import`. Only the session's owner
may call it, and `session_ref` must be the route's own session.

- **Files.** All three are written owner-only under temporary names and renamed into place,
  in Broca's import folder, `<data home>/cortexkit/broca/import-sources/` (the data home
  as every CortexKit store resolves it: `XDG_DATA_HOME`, else the platform's data folder),
  created owner-only when missing.
  - The export: on OpenCode 2, the server's own export of the session
    (`GET /api/experimental/session/{id}/export`, its `data` member byte for byte), as
    `<name>.json`; on Pi, a copy of the session's journal up to its last complete line,
    as `<name>.jsonl`. The live journal is only read. Messages the session leaves out, such
    as the [unfinished reply of a stopped run](#what-a-stop-keeps-stopped_reply), aren't in
    the export; on Pi, the entry after one names the entry before it as its parent.
  - The side file, `<name>.sends.json`: a JSON array, one row per send, oldest first.
    A send that wrote a message is `{mid, send_id, client_message_id?, sender, marks?,
    delivered_as, template?}`; a send that rode a tool result is listed by the carrying
    call's `call_key` instead of `mid`, with the `text` it carried. `sender` is the
    sending module's id; `marks` holds only `speaks_for {agent_id, name?}` and `notice`;
    `delivered_as` is `queue` (a plain or interrupting send), `steer`, `idle_start` or
    `tool_result`; `template` names the plan template a send was rendered from. Only
    messages and calls the history still holds are listed. A turn note
    (`turn_system_cleared`, or `turn_system` for one landed with that switch off)
    has no row: it is shown only until the next user message, and the first request
    after the move starts with one.
  - The call facts, `<name>.calls.json`: `{"calls": [...]}`, one object per tool call
    in the exported history's order. Each has `mid`, `tool_call_id`, `call_key`, and only
    the facts reads serve
    for that call: `call_carrier`, `schema_pin`, `started_at`, `finished_at` and
    `unanswered`. When present, `unanswered` is the string reason the provider never
    answered the call, such as `not_executed` for a step-limit refusal.
    A draft tool item that never received a served `call_key` is not
    listed: no call identity was minted for it. Values come from the same builder as
    `session.read`'s `tool_times`;
    missing facts stay absent, including pins for calls dispatched before pins were
    recorded. `mid` is exactly the native export's message id (the Pi entry holding the
    `toolCall`), and `tool_call_id` is the call's id in that message. Both come from the
    message and call used to serve the key, never by parsing the opaque `call_key`.
    Readers join the side file to the native export by (`mid`, `tool_call_id`). No other
    member is included. A call's identity is
    (`call_carrier`, `call_key`), with `thalamus-harness` as the effective carrier when
    the member is absent; each identity appears once, without adding the default carrier
    to the row. Both side files are published before the native export, and removed if
    publishing a later file fails. The snapshot recheck covers their facts too.
- **Answer.** `{path, sha256, messages, newest_mid, tag_floor}` on OpenCode 2, where
  `messages` counts the export's `messages` list, and `{path, sha256, bytes, newest_mid,
  tag_floor}` on Pi. `sha256` is the export file's digest, `newest_mid` the newest
  message the runner stored (an OpenCode 2 message id or a Pi entry id), and `tag_floor`
  the highest part number any of the session's model requests showed, messages since
  undone included, and at least a moved head's numbering checkpoint; `null` when the
  session's requests show no numbers.
  The digest and counts cover only the native export, not either sibling side file;
  neither side file adds a reply member.
- **Refusals.** Nothing is written when it is refused. `session_not_held` while
  anything is still on its way to the session: a run whose prompt hasn't reached the
  host, an ordered send still waiting for the point it may go out at (such as the next
  tool result), a delivery not yet bound to the message it wrote, a pending plan change,
  a started head not yet taken over with `session.adopt`, a moved head's first history
  intake still running, or a session the runner doesn't hold. `session_busy` while a run is active or
  the host can't say the session is idle. Both are worth asking again, and
  `detail.condition` names what failed. What the runner holds is checked under the
  session's lock, and checked again after the host has written the export: a send or
  message that arrived meanwhile refuses it as `session_not_held`
  (`changed_during_export`). A host that can't export (Claude Code) refuses
  `unsupported`.

## Claude Code notes

How a Claude Code session meets the parts of the runner contract where Claude Code
does something of its own. With `KIT_HOST=claude-code`, the conformance kit runs on
Claude Code 2.1.358 by default and also accepts 2.1.357 for rollback (see the
[conformance probe](../probes/harness-llm-runner-conformance/README.md#claude-code)).
The observations below that explicitly name 2.1.318 were made on that earlier release.

- **Provider HTTP 400s.** If the provider answers a main-thread request with a length
  refusal, or with a media refusal when media limits are enabled, only the first
  attempt goes to the provider. The gateway answers repeats on that run's main thread
  with the provider's status and body and writes no additional billing records. Forks,
  new runs and requests after a successful provider answer do not reuse that refusal.
  A length refusal still ends the run `error` with `context_overflow` and asks the
  plan's compaction provider for a smaller view if there is one. For an unrecognized
  400, Claude Code can still try its two feature repairs, for up to three provider
  requests. The host disables the extra passes for deferred tool loading and for
  replaying prior thinking (`ENABLE_TOOL_SEARCH=false` and
  `CLAUDE_CODE_DISABLE_REPLAYED_THINKING_PROBE=1`).
- **A plan with no system text.** Claude Code is launched with an empty system prompt,
  and its requests then carry only its own two fixed lines, the billing header and its SDK
  line. The gateway sends such a request as it is; one carrying any other system text is
  still held with `plan_text_missing`.
- **The output cap.** When an answer stops at `max_tokens` under the run's
  `generation.max_output_tokens`, Claude Code asks the model to go on with its own words
  (`Output token limit hit. Resume directly — …`). The gateway recognises that exact
  request, never forwards it, stops the turn, and the run ends `completed` with finish
  `length`. On the next turn Claude Code merges those words and the interrupt marker the
  stop left in front of the person's prompt; host-text rules 2 take that pair out (see
  Reads).
- **Reused `tool_use` ids.** A model may name a call with a `tool_use` id an earlier step
  used. Claude Code 2.1.318 sends that later answer to the model as `[Tool use
  interrupted]` in its next request (the session file's `api-request-blob` rows show it),
  so the model could never see the call's result. The module's tool gate refuses such a
  call unrun, `thalamus: tool_use id is ambiguous; not run`, and nothing reaches the tool
  provider. The kit's `run_tool_calls_listed_in_dispatch_order` therefore fails on Claude
  Code by design.
- **`run.tool_calls`.** A finished call names the ordinal of the message holding its
  result (`result_ordinal`).
- **A steer that joins a running turn.** Claude Code adds it to the person's own turn, as a
  text block behind the results of the calls that just ended, never inside a result: `The
  user sent a new message while you were working:`, the steer's words, then a sentence
  about how it surfaces such messages. Releases up to 2.1.331 send a `role: system` message
  of its own instead. The history keeps the message as Claude Code sent it, and the model
  gets it unchanged. The reads apps
  use (`session.read`, `session.history` entries and display rows) serve it as the
  sender's own message when the delivery of a send that joined the run landed at it with
  exactly its words: `role: user`, with that send's `sender`, `send_id` and
  `client_message_id`. Its display row has one part, `"0"`, holding the words alone:
  Claude Code's wrapper is left out of the app row, because the stored message is one
  block under the one part key `"0"`, and splitting it would need part keys no stored
  message has. `session.entries`, digests, ids and ordinals stay as stored. A wrapper no
  recorded steer matches stays as it was stored.
- **A steer that comes as the turn's last request is already on its way.** No later
  request of that turn can carry it, so Claude Code ends the turn with its `result` and
  then runs one more turn for the steer, which reaches the model as a plain `role: user`
  message. That turn belongs to the run the steer joined: the run stays open (and
  `run.status` stays `active`) until it ends, its step, usage and answer count to the
  run, and the steer's receipt lands on the run `as: "step"`, for a plain
  `delivery: "steer"` and a delivery list that chose `steer` alike. The host tells that
  Claude Code still owes the steer a turn from its `command_lifecycle` events, which
  report the steer `queued` until a turn takes it. A process that exits first ends the
  steer with it, never sending it again.
- **A run stopped while its steer waits.** Claude Code doesn't drop a stdin message it
  holds queued when its turn is interrupted: it runs a turn of its own for it right
  after the stop. A run cancelled (or otherwise interrupted) before Claude Code took its
  steer in, as its `command_lifecycle` tells (still `queued` at the stopped turn's
  `result`), ends with its stop at once, and the steer leaves it. When an interrupting
  send waited with it, the steer joins that send's run (`as: "step"`); otherwise the
  turn Claude Code runs for it becomes a new run started by that send, like an ordinary
  prompt, its receipt landing there `as: "turn"`, and any other steer that waited with
  it joins that run. Nothing is sent to Claude Code again. A steer Claude Code had taken
  in (`started` before that `result`) belongs to the stopped run's turn and stays with
  it. A steer still `queued` when the process exits ends with it and is settled
  `outcome_unknown` at once (Claude Code had read it, and its session file records the
  enqueue); the runner's reconcile wait then makes its result `unknown`.
- **Messages taken in together.** Claude Code 2.1.318 takes everything it holds queued
  when a turn ends into its next turn together, and writes them as one user row, their
  texts joined, under the uuid of the newest, right after one `queue-operation`
  `dequeue` row per message (those rows name no uuid). The host knows the group from
  the uuid-keyed `command_lifecycle` `started` events between the one turn's `result`
  and the next turn's `system/init`, and lands every member on that one row. When the
  dequeue count before the row isn't the group's size, or no row carries any member's
  uuid once the turn's rows are read, none is landed and each is `outcome_unknown`.
- **Reasoning tokens.** Claude Code writes `thinking_tokens: 0` beside every answer, so a
  step's reasoning count is taken from the provider's response as the gateway saw it, and
  is absent when the response reported none.
- **Step hints.** Claude Code declares `step_events` with `{granularity:
  "per_completed_step", history_key: "harness"}` and publishes `step.finished.v1` for
  each completed model step, including failed or stopped steps. Each hint names the
  runner's session id and reference, not Claude Code's native UUID, and carries the run's
  routing decision, model, usage and start and finish times. Reported zero token counts
  stay zero. Timing and model come from the session's request and response rows, so an
  answer written while the module was down can publish at intake; gateway observations
  fill only facts the journal lacks. Publication follows the durable history write without
  changing or holding a model request. The hint's `cache` reports the lifetime applied
  to the run's cache markers: `ttl_ms` is `3600000` for `long`, `300000` for Claude Code's
  default markers, and absent for `none`. When the run requests warming, `warming` is
  `{on: true}` unless the gateway reported a stop after the session's last real model
  request. Then it is `{on: false, stop_reason}`; a reason the contract does not recognize
  is omitted. Warm touches do not reset this state. Without a warming request the hint
  omits `warming`, and Claude Code does not report `chain`. If neither lifetime nor
  warming is reported, `cache` is omitted.
  A placed reply carries `message_id`, the same `mid` served by `session.read`; failed
  steps without a placed reply omit it. For a reply with non-zero usage,
  `harness_step_ref` is `claude_code_step_ref(requestId)` from usage-steps 0.2.7, using
  the native transcript entry's request id verbatim. An upstream with no request id
  falls back to its message id through the same function. With neither id there is no
  event and a warning names the runner session and mid; no guessed key is published.
  Failed and zero-usage steps keep their existing served-mid key. The session name
  never changes. Independent rollback switches can omit `message_id` (for readers
  before llm-runner 0.8.37) or restore the previous step key and roots shape.
- **Billing roots.** `<module root>/claude-code/roots.json` is a version-1 document
  with a `roots` array. Each entry has `session` (Claude Code's native UUID),
  `session_ref` (the runner's opaque reference), `path` (the canonical private config
  folder), `owner_principal` (the attested owner module), `state` (`active` or `done`),
  and `done_at_ms` (null until retired). `owner_session` is present from the build that
  sends the new request-id step key: it is the runner session name carried by the step
  events, not the UUID or reference. The usage feed records transcript rows under this
  name so they match the apps. Older entries without the member still read. At start,
  attaching the runner fills missing names on active entries from stored runner records
  in one atomic rewrite, without restarting sessions; a second start leaves an unchanged
  file alone. New declarations also supply the name before a process starts. Rolling
  back the step-key switch omits the member on writes as well as restoring the old key.
  An entry for a session received by `agent-data/v1` may also carry the new optional
  `imported_through_bytes`, the byte length of the copied journal. Billing skips lines
  starting before that offset. A journal staged by a harness import does not copy model
  usage, so the import needs no billing cutoff.
- **An answer of reasoning alone.** Claude Code leaves it out of its next request and asks
  the model again (`[Your previous response had no visible output. …]`); the model's
  answer to that is the run's final message. The module leaves Claude Code's retry alone,
  because holding it would make Claude Code drop the answer from every later request and
  put a stop the person never made in front of the next prompt. Those words read as host
  text (`no_visible_output`). If the native turn instead completes without an assistant
  row for its last step, the run-sealing write records an empty assistant entry in the
  runner index. `run.result` names that entry with empty text, and `session.read` serves
  it; the native transcript, later model requests and compaction views do not gain a
  message, and the stand-in adds no model step or usage. A run sealed before its rows
  arrive gets no stand-in. If a real reply is attributed after one was written, the real
  reply becomes `final_message`; the empty entry remains in history before it, still
  without step usage. The kit's `run_result_completed_no_text_is_empty` checks this rule.
- **Tool results with media.** The default read serves a tool result holding an image as
  the one text its parts make, each image's marker in its place, as on OpenCode 2. Images
  don't count toward the limits on a result's text, and a failed result holding one is not
  held to Claude Code's own limit for failed results.
- **Claude Code's own context guard.** Automatic compaction is off, so when the context
  Claude Code counts from its last response's usage is over the model's window, it
  refuses the next request without sending it and writes a `<synthetic>` answer "Prompt is
  too long". The run ends `error`, class `permanent`, `context_overflow` (detail
  `blocking_limit`), and that synthetic answer never reads as the model's. The kit's
  `media_descriptors_frame_budget` ends this way on Claude Code: its step carries 4.4 MB of
  tool arguments, so its second turn is never asked.

## Which plan's hooks count (`hooks_at_acceptance`)

A person decides for each module what it may do with a chat, and can take it back at any
time. So hooks don't wait for the rest of a plan change:

- **A new message and a new run** go by the latest accepted plan, from the moment
  `session.refresh` is answered. Its tools and system text may still wait for a point at
  which the prompt is built anew.
- **In a run that is going on**, what the person takes away counts at the next hook call, and
  what they add counts from the next run. A hook is asked only if the plan that the run
  started with and the latest accepted plan both have it. The same holds for each operation,
  for reading structured data and for each grant. A run can last for hours, and it stays so
  after a restart of the module.
- An answer to a hook call that was already out still counts, and a message whose hooks have
  run isn't given to them again.

Every hook call names the plan whose tools and system text the model sees in `plan_id`
(`hook_plan_id`). The time that a harness waits for a tool includes the budgets of the hooks
that count now. This changes nothing in the tool definitions that the model gets.

## Hooks on a message

A plan can name a step-transform provider for the hook `pre_user`. It is asked about each
message to the session before anything of the message is written: neither this module nor the
harness stores or shows it earlier. That holds for a message that starts a run, for one that
joins a running one, and for one that waits. It works the same on all four harnesses.

- **What a hook may do.** It may add text before or after the message (`prepend`, `append`).
  With an entry `{module, hook: "pre_user"}` in `plan.user_grants` it may also `replace` the
  text, for example to take out a password (`pre_user_replace`). A hook with an empty `ops`
  list only reads.
- **Order.** Providers with that grant are asked first, then all others, the compaction
  provider among them. Within each group the plan's order counts. So everybody without the
  grant sees only what a granted provider left.
- **A hook that gives no usable answer** in time, fails, or answers what it may not. With
  `on_unavailable: "pass"` the message goes on without it. With `"refuse"` the send is refused
  `pre_user_unavailable`, naming the provider, and nothing of the message is kept.
- **What a person sees.** The message shows the new text. When a granted provider replaced
  something in it, `changed_by` names each such module, in the order in which they did it, so
  that an app can say who changed the message. It stands beside the message in `session.read`
  and in both forms of `session.history`, in the live stream, in each entry of `joined_sends`
  when several messages were sent as one, and in the `facts` of a move package, where an
  importer built with llm-runner before 0.10.72 refuses it. A package has it only when a
  message was changed. The compaction provider is never named. A message still says it when the
  runner has sealed it and the chat has switched its harness.
- **Nothing is kept from before.** The runner holds the text from before in memory only while
  the granted providers answer. No store, page, event, receipt, refusal or log line has it, and
  the module doesn't serve it as an original. Of the send as it came, only digests are kept.
  They tell whether a repeated `send_id` says the same; a repeated send isn't given to a hook
  again. Two copies are not covered: the app or module that sent the message keeps what it sent,
  and a provider can keep what it was asked about.
- **Typed messages.** OpenCode and Pi also ask the hooks about a message typed into their own
  window. What a provider replaces there is replaced everywhere, but such a message has no
  `changed_by`; one line in the module's log names the provider, the session and the message.

Samples of a changed message on each harness:
[`thalamus-changed-by-v1.1`](../crates/thalamus-harness-module/test-vectors/thalamus-changed-by-v1.1/).

## Checks before a tool call

A plan can name a step-transform provider for the hook `pre_tool`. It is asked about each
call of a plan tool before the call goes to the tool's provider: a `mutate` subscription may
replace the arguments, and a `validate` subscription may refuse the call with a text for the
model. A subscription's `tools` limits it to those tools. This works the same on all four
harnesses and for the calls of a fork that may use tools. It covers plan tools only, not a
host's own tools or `submit_result`.

- **Order.** Every `mutate` in plan order, each with the arguments the one before left. Then
  arguments that were changed are checked against the tool's schema. Then every `validate` in
  plan order, with the final arguments. A denial wins over a check that couldn't be made.
  Each call goes through its own hooks when the host starts it; calls of one reply don't wait
  for each other. The `machine` argument, which picks the computer, is read from the final
  arguments.
- **A call that isn't sent** ends with an error result, and the run goes on. No dispatch is
  recorded, so `run.tool_calls` has no `dispatched_to` for it.

  | Reason | When | Text for the model | `run.tool_calls` | Display and `tool_times` | `tool_finished` |
  |---|---|---|---|---|---|
  | `pre_tool_denied` | A provider refused the call. | The provider's text | `refused` | `denied` | `denied` |
  | `pre_tool_unavailable` | A provider didn't answer in time, failed, or answered what its phase doesn't allow, and its subscription says `refuse`. With `pass` the call goes on with the arguments it had. | `pre_tool_unavailable: <provider>; the tool was not executed` | `not_executed` | `not_executed` | `denied` |
  | `invalid_arguments` | A rewrite no longer fits the tool's schema. | The provider and what doesn't fit | `not_executed` | `not_executed` | `denied` |

- **What readers see.** `session.read`, `session.history` and `session.entries` keep the
  arguments the model wrote, as every later model request does. `run.tool_calls` gives the
  arguments that ran in `args`. The provider's `note` is stored and served nowhere.
- **Once per call.** The final arguments are stored in the write that says the call goes out,
  and a refusal in the write that ends the call. A host that asks again, also after a restart
  of the module, gets what was stored, and no provider is asked again. Before that write
  nothing is stored, so a restart asks the hooks again.
- **Time.** A hook gets its `budget_ms`, at most 30 seconds. That time is not part of what the
  tool may take: the tool definitions a host gets have the hooks' budgets added to
  `reply.max_ms`. While the hooks are out, a host's request is answered `recovering` after at
  most 50 seconds, and the host asks again.
- **Stop.** A call whose run is stopped while a hook is out is not sent.

Samples: [`pre-tool-hooks-v1`](../crates/thalamus-harness-module/test-vectors/pre-tool-hooks-v1/),
recorded on OpenCode 2.

## Hooks on a tool's result

A plan can name a step-transform provider for the hook `post_tool`. It is asked about each
result of a plan tool before the model gets the result and before anything of it is written,
for example to hide secrets. It may add text before or after a block of the result's text
(`prepend`, `append`). With the user's grant for this provider and this tool in
`plan.user_grants` it may also `replace` a block. A subscription's `tools` limits it to those
tools. This works the same on all four harnesses and for the calls of a fork that may use
tools.

- **The whole text first, then the cut.** A hook gets all of the result's text, and the runner
  cuts what the hooks left to [the limits for the model](#sends-and-runs). Several hooks
  run one after another, each on what the one before left: in plan order, but those whose
  grant covers the tool last, so that nobody adds something behind them. Pictures stay as
  they are. A result without any text is only for hooks that read its data.
- **Structured data** (`hook_structured`). Many tools answer a second time in
  `structuredContent`, for programs. A subscription with `reads_structured: true` gets that
  data as `structured`, and with the grant it may replace or remove it
  (`replace_structured`). The model never gets the data. Data that has no room beside the text
  in the largest hook call is left out of the request and of the result, and the request says
  so (`structured_omitted`). A hook that doesn't read the data isn't told about it.
- **What a hook adds** is not counted and never cut. It stands before or after what the cut
  leaves of its block, and the runner's note comes last. What a `replace` puts in is the
  block's text: it is counted and can be cut, together with what earlier hooks had added to
  the block. Under a harness's own limit added text counts, and the cut makes room for it.
  Only when the added text is over such a limit alone does the harness shorten it itself.
- **The largest hook call.** `blocks` is at most 1,048,576 bytes as compact JSON. When a
  result is longer, its end is left out first and `cut` tells the hook how many lines and
  bytes are missing. The final note counts them too. When what earlier hooks added is over
  that size alone, the next hook isn't asked and counts as unavailable.
- **Which results.** Every answer of a tool's provider: at once, after a wait, for a call that
  was handed back (its interim content, and its final result before it becomes a notice), kept
  by the provider over a restart, on a withdrawal, and a provider's refusal, of which the hook
  gets the message with `is_error: true`. What the runner says itself is not given to a hook:
  a call that `pre_tool` denied, an unknown tool, a call that didn't run, a lost result.
- **A hook that gives no usable answer** in time, fails, or answers what it may not (a
  `replace` without a grant, an operation the plan or the tool's `result_ops` doesn't name).
  With `on_unavailable: "pass"` the result goes on without it. With `"refuse"` the result is
  withheld, and the model gets an error instead:

  | Of | Text for the model |
  |---|---|
  | A result | `post_tool_unavailable: <provider>; the tool was executed, and its result was withheld` |
  | Interim content | `post_tool_unavailable: <provider>; the tool is still running, and its interim result was withheld` |
  | A refusal | `post_tool_unavailable: <provider>; the tool answered with an error, and the error's text was withheld` |

- **Nothing is kept from before the hooks.** While a hook is asked, the result is in memory
  only, and no reader sees it. After a `replace` everything else that could repeat the
  replaced text is left out of what is stored: only `isError`, `errorCode`, the `reason` and
  `yielded` of `held`, and the pictures without their descriptions stay. `structuredContent`
  stays only when the hook that replaced text was given it. The call's record names who changed the result or
  missed it, without any text, and nothing serves it. Two copies are not covered: what the
  tool's provider keeps itself, and the live output of a running command.
- **Late results.** A result on a provider's late-results feed whose call has such hooks is
  not stored as it came. The provider keeps it, unacknowledged, until the call is settled.
  Other calls' results are taken in meanwhile. At most 64 MiB of such results wait in memory
  for one provider; then its feed is not read on until one of them is settled. A provider that
  lets go of an unacknowledged result says so, and the call ends `outcome_unknown`.
- **A restart while a hook is out.** The next instance asks the tool's provider for the result
  again and asks the hook again. When the provider kept nothing, the call ends
  `outcome_unknown` and is not run again, except for a read-only tool, as after any lost
  reply. The hooks are those that the call's run started with, without any that was taken away
  since.
- **Time.** A hook gets its `budget_ms`, at most 30 seconds. As with `pre_tool`, the budgets
  are added to every limit a harness is given for the call, so no plan is refused for them.
- **Stop.** A call whose run is stopped while a hook is out ends as a stopped call.

## Refusals

The codes are the contract's. The ones this runner gives most often:

| Code | When |
|---|---|
| `invalid_params` | A malformed member, an unknown member outside an open object such as the top-level plan, a known member the runner does not honour, or a value that differs from the one frozen at admission. `detail.field` names it. |
| `scope_owner_mismatch` | An owner-only op from anyone but an owner, or an admission from a caller whose identity the daemon did not attest on the route. |
| `send_id_reuse`, `send_retracted` | A `send_id` reused with another payload, or a re-send of a retracted send. |
| `fetch_unavailable` | A plan item could not be fetched at admission. Its provider may be unknown or have refused; the route may not have opened; or the runner may not have received a usable answer. A catalog fetch failure that does not preserve a specific refusal uses `detail.reason: "timeout"`. With `reason: "refused"` the detail also has `op`, `provider_code` and `retryable`: with `false`, sending the same plan again can't help. |
| `plan_stale`, `tool_name_collision` | The fetched tools or digests disagree with the plan, or two providers offer the same tool name. |
| `plan_drift`, `generation_stale` | A later plan differs from the frozen one, or a plan change names an old generation. |
| `pre_user_unavailable` | A `pre_user` hook could not answer and its item refuses on that. |
| `provider_not_signed_in`, `model_unknown` | No turn can run on the model of a send: no active key or sign-in is left for its provider, or the host doesn't have it. `detail` is `{provider, model}`. Nothing was recorded. Not retried: the person adds a sign-in or takes another model. |
| `unknown_mid`, `unknown_run`, `cursor_expired` | A read names a message, run or cursor the session does not hold. |
| `reply_too_large` | One message does not fit a 4 MiB frame. |
| `expired` | The session is past its retention. |
| `session_held_elsewhere` | The chat [lives on another computer or in an archive](#a-chat-that-lives-elsewhere). Not retried here. |
| `session_busy`, `session_not_held` | `session.export` while a run is active, or while something is still on its way to the session. |
| `unknown_fork`, `fork_ended`, `fork_busy`, `ask_id_reuse` | A fork that isn't the caller's (or expired, or revoked), an ended fork, a question already in flight on the fork, or an `ask_id` reused with another question. |
| `fork_base_unavailable` | The head stores no message yet; or the head has sent more requests since the prepare than are kept; or a head with no kept request stored a message after the prepare; or the head no longer holds the messages the base carried or the message it stored at the prepare. Prepare a new fork. |
| `fork_account_held`, `fork_account_blocked` | Routing couldn't supply the head's account for a fork's question now (retryable), or refused it. Where routing says how long its hold lasts, `fork_account_held` has that time as `detail.retry_after_s` and `retry_after_secs`. |
| `transient` | The host is unavailable, its transport failed, or the module can't start yet (the message says why); retrying may succeed. When the host's launch failed, `detail.host_error` names the host's own code, including one this runner doesn't know. `detail.cause` is `disk_full` when this computer has no room to store what the request needs. |
| `host_unavailable` | The host can't start sessions until an operator fixes it: the module's own database is damaged (`detail.host_error: "store_damaged"`), its configuration is invalid, its version or platform is unsupported, or its executable is missing. `detail.host_error` names the host's code (`host_configuration_invalid`, `host_version_unsupported`, `host_platform_unsupported`, `host_executable_missing`). Not retried. When a session's host is relaunched after a module restart and meets one of these faults, the runner stops retrying: it parks the session, recording why the relaunch failed, and the session's next send tries the relaunch again. |
| `catalog_withdrawn` | The [model catalog](model-facts.md#trust) lets no turn start (llm-runner §14.8). Nothing was recorded, so the same `send_id` or `ask_id` can be used again. `detail.cause` is absent while the catalog is withdrawn; otherwise it is `trust_record_unreadable` (neither the trust file nor Model Catalog can tell), `model_list_refresh_failed` (a new catalog is trusted but couldn't be read yet) or, for a fork's question, `model_list_replaced` (the catalog changed since the base was prepared: prepare a new fork). |
