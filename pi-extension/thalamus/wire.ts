// The JSON the module and this extension exchange: a head's routes (`/pi/*`, served by
// crates/thalamus-harness-module/src/pi_head) and the window routes it shares with other
// hosts (`/bridge/v4/shim/*`, bridge/shim_v4.rs). Each route's body and answer is declared
// here, beside the Rust it mirrors, so a change on one side shows which declaration to
// follow. Many answers are built with `json!` rather than a serde type; for those the
// comment names the function that builds them.
//
// Every answer arrives over the network, so the extension still checks each field it
// relies on before using it: these types say what the module sends, not what has been
// verified.
// The envelope of a module answer: accepted, or refused with a reason.
export type Reply = { [field: string]: unknown; accepted?: boolean; reason?: string };

// One plan tool as the provider catalog defines it (runner/plan.rs, `tool_definitions`):
// the catalog's tool definition, serialized as it is, and the provider that serves it.
export type PlanTool = {
  name: string;
  description?: string;
  input_schema?: Record<string, unknown>;
  schema_digest?: string;
  module_id?: string;
  // How long the module may hold a call before it answers (the provider's declared
  // reply limit), and the argument a call names its own wait in.
  reply?: {
    max_ms?: number;
    hold_argument?: { name: string; default_ms: number; grace_ms: number };
  };
};

// One send riding a tool result (`cortexkit_compaction_view` plan ride).
export type Ride = {
  index: number;
  sender: string;
  text: string;
  text_bytes: number;
  send_id?: string;
  forms?: string[];
};

// `cortexkit_compaction_view::render::PlanItem` parts: one contract part a kept entry
// keeps, with how the view renders it.
export type PlanPart = {
  id: string;
  // The part's number, shown as a `§N§ ` prefix when `prefix` is set.
  tag?: number | null;
  prefix?: boolean;
  // Fields the view replaces: `text`, `output`, `attachments` (the kept attachment
  // positions), `delivered`, or `input.<name>`.
  replace?: { field: string; value: string | string[] }[];
  // The text a result with no text of its own is numbered on.
  empty_result_label?: string;
  // The sends the module delivered with this tool part's result, in delivery order.
  rides?: Ride[];
};

// `PlanItem::Entry`: a kept entry and its parts, in render order.
export type PlanEntry = { item: "entry"; mid: string; ordinal?: number; parts: PlanPart[] };
// `PlanItem::Insert`: a message the view inserts, such as a summary of what came before.
export type PlanInsert = { item: "insert"; id: string; role: "user" | "assistant"; texts: string[] };
export type PlanItem = PlanEntry | PlanInsert;

// `neutral::plan::HostPlan`: the render plan a model request renders from.
export type HostPlan = {
  items: PlanItem[];
  drop?: Record<string, string[]>;
  through?: string | null;
  last_tag?: number;
  // The replies numbered above this keep their own section signs. Absent: none does.
  signs_above?: number;
};

// `runner::request_rides::RidePlan`: the rides a session without a compaction plan still
// renders after its tool results, and `drop`, the parts its signed floor leaves out (by
// entry id, the contract part ids each entry's message leaves out), when there are any.
export type RidePlan = { items: PlanItem[]; drop?: Record<string, string[]> };

// `runner::turn_notes::TurnNote`: a note the auth plugin places after a tool call's
// result.
export type TurnNote = { after_tool_use_id: string; text: string };
// A run's prompt-cache policy (llm-runner `cache_policy`), as the module lists it for the
// auth plugin: the lifetime to ask for (`none`, `short`, `long`) and the keep-warm mode
// (`off`, `hours`, `always`, `auto`), with the `hours` window that mode names.
export type CachePolicy = { ttl?: string; keep_warm?: string; hours?: { from: string; to: string; tz: string } };

// The model and limits Pi reports for a session at attach (head/bootstrap.ts
// `reportedModel`), in the shape `pi_head::open` records.
export type ReportedModel = {
  provider: string;
  id: string;
  api: string;
  context_window?: number;
  max_output_tokens?: number;
};

// Pi's active tools, in declaration order, after installing a plan generation.
export type PiToolOrder = { generation: number; names: string[] };

// POST /pi/open (`pi_head::open`): attach a session.
export type OpenBody = {
  session_id: string;
  session_file: string;
  cwd: string;
  pi_version: string;
  model: ReportedModel | null;
  launch: string;
  // Set when the extension keeps a report queue for the session (head/outbox.ts).
  outbox?: 1;
  // Set by an extension that answers a fork's question (head/forks.ts): the module sends
  // a Pi the `/thalamus-fork` command only then, since in a Pi without the command the
  // line would reach the model as a message.
  forks?: 1;
  tool_order?: PiToolOrder;
};

// The window state the module answers an open with and on each watch: the window's
// lineage and acknowledged position, its ordinals, and the marker the module waits for.
// An open's answer also carries the plan's surface.
export type WindowState = Reply & {
  lineage?: string;
  seq?: number;
  // The compaction marker the module waits for Pi to write, or null for none.
  marker?: string | null;
  refusal?: { reason?: string } | null;
  [field: string]: unknown;
};

// The open's answer, less the session token the connector keeps (head/connect.ts).
export type OpenState = WindowState & {
  lineage: string;
  first_ordinal: number;
  // How the module controls Pi's turns; this extension attaches only under `rpc`.
  run_control?: string;
  surface_generation?: number;
  tools?: PlanTool[];
  system_text?: string | null;
  // The store the module answers from, which each queued report is kept with.
  store_epoch?: string;
  // Present and true only when the module declares block order: the live stream then
  // announces each reply block (`block_started`).
  block_order?: boolean;
};
export type OpenAnswer = OpenState & { session_token: string; watch_session_token?: boolean };

// POST /bridge/v4/shim/watch: the window state, held until it changes.
export type WatchBody = { after_seq: number; tool_order?: PiToolOrder };

// POST /pi/step (`pi_head::step`): the session's compaction runs and the module answers
// the request's render plan, a refusal, or nothing for a session that doesn't compact.
// `held` names the request the extension still holds from the session's last rendered
// one (head/stitch.ts): the plan generation, view version and render epoch it was
// rendered under, the last entry its plan listed (`through`), the newest entry on Pi's
// path now (`leaf`), the numbers the extension counts for the parts of the entries Pi
// appended since (`tail`, by entry, in order), and the first number free after them
// (`next`). `left_out` is how many of the entries that no request carries
// (`StepAnswer.excluded_message_ids`) the extension knows: when the module lists more, the
// entries appended since can hold a new one, so it answers in full. `signs` says that the kept
// request's plan let replies keep their own section signs (`HostPlan.signs_above`). The module's
// rule is OpenCode 2's (`opencode2::short_answer`).
export type StepHeld = {
  generation: number;
  view: number | null;
  epoch: number;
  through: string;
  leaf: string;
  tail: { mid: string; tags: number[] }[];
  next: number;
  left_out?: number;
  signs?: true;
};
export type StepBody = {
  // This extension can render replies that keep their own section signs (the plan's
  // `signs_above`). One that a running Pi loaded before an update can't.
  own_signs?: true;
  at_ms: number; model?: string; held?: StepHeld; restart_trigger?: string;
  // The model and thinking level that Pi read for this step, in Pi's own names.
  selected?: { provider: string; model: string; level?: string };
};
// What an answered step says about the requests after it, until the next answered one
// (the module's `runner::step_asks::Asks`): every request asks while the run has a limit
// (`every_step`); the request may grow by `room_bytes` before its size must be checked
// again; why this step asked the compaction provider for a view (`rode`); whether it
// sent the provider a Setup (`set_up`).
export type StepAsks = { every_step?: boolean; room_bytes?: number; rode?: string[]; set_up?: boolean; act?: boolean };
export type StepAnswer = {
  // The entries every request of the session leaves out, by id: the whole current list,
  // or none when absent. A restart leaves them behind (head/step.ts `withoutLeftBehind`).
  excluded_message_ids?: string[];
  // The host lowering rules recorded when this view first applied; absent means 1.
  render_epoch?: number;
  // The step's refusal code, such as `compaction_unavailable`.
  refused?: string;
  // The request is the first one of a newly picked model, or isn't to be sent because the
  // turn has another model by now (head/model-change.ts).
  model_trial?: boolean;
  superseded?: boolean;
  view_version?: number;
  ack_view?: boolean;
  // The plan generation the request goes out under, which a later request's `held`
  // names.
  generation?: number;
  // The answer to `held`: `same` with the plan items of the appended entries, which the
  // extension renders after what it holds, or why the held request no longer stands.
  // With short answers on, a `same` answer carries no `plan`.
  held?: { same: true; tail: PlanItem[] } | { same: false; why: string };
  // Whether later requests must ask too; false once the session needs no answer.
  per_request?: boolean;
  plan?: HostPlan;
  ride_plan?: RidePlan;
  turn_notes?: TurnNote[];
  // The session's plan notes, each `{after, texts}`: the entry the note follows
  // (`runner::plan_notes::ListedNote`). The auth plugin places them (head/plan-notes.ts).
  plan_notes?: unknown;
  // The run's limits, as at the run's start (`SurfaceAnswer.limits`).
  limits?: RunLimits;
  // The serving model's media limits (head/media.ts), on every full answer; absent when
  // none is known. A short answer never carries them: the last full answer's stand.
  media_limits?: import("./head/media.ts").MediaLimits;
  // The images an earlier last resort replaced with notes, which a full render sends as
  // those notes again (head/media.ts `withNotes`); absent when there are none.
  media_notes?: { mid: string; part: string; note: string }[];
  // The cache policy of the request's run, or null for the auth plugin's own settings.
  cache?: CachePolicy | null;
  // The store the module answers from, and the run the request belongs to: what a report
  // about the request is keyed with if it has to be queued.
  store_epoch?: string;
  report?: { run_id?: string };
  asks?: StepAsks;
};
// POST /pi/step/refused: a model request the extension refused, and why.
export type StepRefusedBody = { reason: string; detail?: string };
// POST /pi/step/render_failed (`Runner::render_failed`): a view edit the request couldn't
// render, under applied view `view_version`. Answered at once, never queued: `retry` says
// the module now serves that view differently (without that part's replaces, or with no
// view), so the request is worth rendering again.
export type RenderFailedBody = { view_version: number; edit: import("./head/plan.ts").FailedEdit };
export type RenderFailedAnswer = { accepted?: boolean; retry?: boolean };
// POST /pi/step/rendered: how a model request's render went, for the module's log.
export type StepRenderedBody = {
  elapsed_ms: number;
  wait_ms: number;
  entries: number;
  view_version: number | null;
  cached: boolean;
  // Where the render's time went, in microseconds by part (`Timing.parts_us` in
  // head/step.ts names the parts). Absent when the answer came over no real connection.
  parts_us?: Record<string, number>;
  // How the request went out (head/stitch.ts `Joined`): `short` when it went out joined
  // from the session's last one plus the new entries, `not` with why it couldn't be.
  // Absent for a request not rendered from a plan.
  joined?: { not: string; error?: string } | { short: true; tail: number };
  // The entries anchoring the plan notes the request couldn't carry
  // (`runner::plan_notes::Runner::plan_notes_lost`).
  plan_notes_missing?: string[];
  // Whether the request had anything to ask the module for (head/asks.ts): `must` names
  // why it had to, and is absent when it had nothing; `bytes` is what it appended. A
  // request that went out without asking says when it was rendered (`unasked_at_ms`) and
  // the plan generation it went out under (`generation`).
  asked?: { must?: string; bytes: number; unasked_at_ms?: number; generation?: number };
};

// POST /pi/surface (`Runner::run_surface`): the tools and system text a run must use.
// `install` marks a change offered for install, which the extension reads back and
// confirms through /pi/surface/confirm before the module puts it in effect. The body
// names the provider and model the run starts on: a pending plan change applies when
// they differ from the session's previous request's, whose prompt cache is gone anyway.
export type SurfaceBody = { provider?: string; model?: string };
export type SurfaceAnswer = {
  generation?: number;
  tools?: PlanTool[];
  system_text?: string | null;
  install?: boolean;
  // Whether the run's first request has anything to ask the module for: a reason, or null
  // for none (the module's `Runner::run_start_asks`).
  run_start?: { asks?: string | null };
  // The cache policy of the run, or null for the auth plugin's own settings.
  cache?: CachePolicy | null;
  // The run's limits (llm-runner `max_output_tokens`, `max_steps`): its output cap, or
  // null for none. The auth plugin reads the cap from the routing handle.
  limits?: RunLimits;
  // The serving model's media limits (head/media.ts); absent when none is known.
  media_limits?: import("./head/media.ts").MediaLimits;
};
// A run's limits as the module answers them.
export type RunLimits = { max_output_tokens?: number | null; final_step?: boolean; temperature?: number; service_tier?: string };
export type ConfirmBody = { generation: number; verified: boolean; reason?: string; tool_names?: string[] };
// The surface in effect after the confirmation. `abort` names why the run must stop
// before any model request, such as `host_relaunch_failed`.
export type ConfirmAnswer = SurfaceAnswer & { abort?: string };
// POST /pi/surface/diverged: the run's declared tools changed after it started.
export type DivergedBody = { generation: number };

// POST /pi/tools/execute, /pi/tools/wait and /pi/tools/cancel (pi_head tool routes).
export type ToolCallKey = { call_id: string; call_key?: string };
export type ToolExecuteBody = ToolCallKey & { tool: string; args: unknown };
// `native_tools::Outcome`, tagged by `outcome`.
export type ToolOutcome =
  | { outcome: "completed"; result: unknown }
  | { outcome: "provider_unavailable"; provider: string; message: string }
  | { outcome: "provider_error"; code: string; message: string; detail: unknown }
  | { outcome: "deadline_exceeded" }
  | { outcome: "cancelled" }
  | { outcome: "outcome_unknown"; code: string }
  | { outcome: "session_scope_missing" };
// `held` beside `pending`: the call's provider holds it and answers when it can.
export type ToolReply = { pending?: boolean; held?: boolean; accepted?: boolean; reason?: string; result?: ToolOutcome; run_over?: true;
  // For a call that settled: why the model request that follows must ask the module, when
  // something waits that only a step's answer delivers (the module's `Runner::step_asks`).
  step_asks?: string };

// POST /bridge/v4/shim/pre_user: the person's text through the session's pre-user hooks.
export type PreUserBody = { blocks: string[]; deadline_ms: number };
export type PreUserAnswer = { blocks?: string[]; refused?: string };

// POST /pi/marker (`Runner::compaction_marker`): the marker the module asked Pi to
// write, or `{}` when it asks for none.
export type MarkerAnswer = {
  id?: string;
  summary?: string;
  checkpoint?: { checkpoint: number; through: string; session: string };
};

// POST /pi/routing (`Runner::route_account`): an auth plugin's account question or
// report, relayed under the head's session scope. `refused` is routing's refusal, answered
// only to a question that set `refusals`.
// `fork_session` names a fork of the head (head/forks.ts) the question or report is for:
// the module then answers from the fork's own admission, the head's account frozen when
// the fork was prepared.
export type RoutingBody = ({ op: "account_for" | "continue_billing"; provider: unknown; model: unknown; hold_wait_max_s?: number; warm_credential?: string; candidates?: unknown; refusals?: true; waits_for_capacity?: true; waits_for_selection?: true; step?: "main"; deadline_ms?: number; mode?: "continue"; account_request_id?: string; after?: string; exhausted?: unknown; paid_credits?: true; account_continue_billing?: true }
  | { op: "report"; sequence: number; report: unknown }
  // A choice whose caller had stopped waiting when it came, handed back by its `ask`.
  | { op: "unused"; ask: string }) & { fork_session?: string; run_id?: string };

// POST /pi/fork/take: what the module asks of one attempt of a fork's question
// (head/forks.ts). `based_at_ms` is when the fork was prepared, by the module's clock;
// `at`, the head's newest stored entry then. `branch` is the fork's earlier questions and
// answers, oldest first. `session` is the fork's own session, which the model call names.
export type ForkTakeBody = { fork_id: string; attempt: number; run_id?: string };
export type ForkBaseBody = ForkTakeBody & { interrupted_base_run_id?: string };
export type ForkTake = {
  fork_id: string;
  attempt: number;
  run_id?: string;
  fork_tools?: boolean;
  tool_calls?: boolean;
  tool_wait_ms?: number;
  framing?: string;
  session: string;
  head: string;
  based_at_ms: number;
  at: string;
  model: { provider: string; id: string };
  question: string;
  // A prior question reached an answer even if it did not add to the branch.
  asked_before?: boolean;
  branch: { question: string; answer: string }[];
  max_tokens?: number;
  effort?: "low" | "medium" | "high";
  requires_adaptive?: boolean;
};
export type ForkTakeAnswer = ForkTake | { refused: { code: string; message?: string } };
// POST /pi/fork/take with fork_base: the head's last effective render and tool surface.
export type ForkBaseAnswer = StepAnswer & SurfaceAnswer & { managed?: boolean };
// POST /pi/fork/answer: the attempt's model answer, Pi's own `AssistantMessage`, or why
// none could be asked for.
export type ForkAnswerBody = ForkTakeBody & (
  | { message: unknown; effort_applied?: "low" | "medium" | "high" }
  | { refused: { code: string; message?: string } });

export type ForkRun = { fork_id: string; run_id: string };
export type ForkStepBody = ForkRun & { generation?: number };
export type ForkStepAnswer = { step?: number; append?: string; refused?: string };
export type ForkReportBody = ForkRun & {
  step: number;
  message: unknown;
  stopped_request?: { previous: unknown; appended: unknown[] };
};
export type ForkToolBody = ForkRun & { step: number; name: string; tool_call_id: string; arguments: unknown };
export type RoutingChoice = {
  admission_id?: string;
  continued_from?: string;
  account_continue_billing?: true;
  account_id: string;
  credential_id?: string;
  paid_credits?: true;
  hold?: { retry_after_ms: number };
};
// `ask` names routing's reservation of the account for `choice` (its admission), so a
// choice nobody used can be handed back.
export type RoutingAnswer = { choice?: RoutingChoice | null; refused?: unknown; ask?: string; service_tier_chosen?: unknown };

// POST /bridge/v4/shim/events: live lifecycle and text, as batched frames.
export type EventsBody = { batch: unknown[]; gap: boolean };
