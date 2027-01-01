// The JSON the module and this plugin exchange over the module's plugin endpoint
// (crates/thalamus-harness-module/src/opencode2/endpoint.rs, `Endpoint::request`). Each
// route's body and answer is declared here, beside the Rust it mirrors, so a change on one
// side shows which declaration to follow. Most answers are built with `json!` rather than
// a serde type; for those the comment names the function that builds them.
//
// Every answer arrives over the network, so the plugin still checks each field it relies
// on before using it: these types say what the module sends, not what has been verified.

// A session the module doesn't host gets `{managed: false}` from every route
// (`Endpoint::exchange`). A route the module failed to answer for a session it hosts
// answers `{accepted: false, reason}` instead, with the module's failure code, which a
// plugin never reads as "not hosted". `session_busy` and `store_busy` mean other work
// held the session or the store longer than the module waits; asking again may succeed.
export type NotHosted = { managed: false };
export type Refused = { accepted: false; reason: string };

// One plan tool as the provider catalog defines it: the catalog's tool definition,
// serialized as it is (runner/plan.rs, `tool_definitions`).
export type PlanTool = {
  name: string;
  description?: string;
  input_schema?: Record<string, unknown>;
  schema_digest?: string;
  // How long the module may hold a call before it answers (the provider's declared
  // reply limit), and the argument a call names its own wait in.
  reply?: {
    max_ms?: number;
    hold_argument?: { name: string; default_ms: number; grace_ms: number };
  };
};

// `cortexkit_compaction_view::render::PlanItem` parts: one part of a kept entry in the
// render plan (a text, reasoning, tool call or file part, as the runner contract numbers
// them), with how the compaction view renders it.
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

// One send riding a tool result (`cortexkit_compaction_view` plan ride).
export type Ride = {
  index: number;
  sender: string;
  text: string;
  text_bytes: number;
  send_id?: string;
  forms?: string[];
};

// `PlanItem::Entry`: a kept entry and its parts, in render order.
export type PlanEntry = { item: "entry"; mid: string; ordinal?: number; parts: PlanPart[] };
// `PlanItem::Insert`: a message the view inserts, such as a summary of what came before.
export type PlanInsert = { item: "insert"; id: string; role: "user" | "assistant"; texts: string[] };
export type PlanItem = PlanEntry | PlanInsert;

// `neutral::plan::HostPlan`: the render plan a model request renders from.
export type HostPlan = {
  items: PlanItem[];
  drop: Record<string, string[]>;
  through?: string;
  last_tag: number;
  // The replies numbered above this keep their own section signs. Absent: none does.
  signs_above?: number;
};

// `runner::request_rides::RidePlan`: the rides a session without a compaction plan still
// renders after its tool results, and `drop`, the parts its signed floor leaves out (by
// message id, the contract part ids each message leaves out), when there are any.
export type RidePlan = { items: PlanItem[]; drop?: Record<string, string[]> };

// `runner::turn_notes::TurnNote`: a note the auth plugin places after a tool call's
// result.
export type TurnNote = { after_tool_use_id: string; text: string };

// llm-runner's `cache::Cache`: a session's cache policy for its current run, as the module
// lists it (`runner::cache_policy`).
export type CachePolicy = {
  ttl?: "none" | "short" | "long";
  keep_warm?: "off" | "hours" | "always" | "auto" | "tool_waits";
  hours?: { from: string; to: string; tz: string };
};

// `runner::plan_notes::ListedNote`: a plan note, placed as system messages (one per text)
// right after the user message `after`, which started the run it was delivered in.
export type PlanNote = { after: string; texts: string[] };

// POST /oc2/surface. A plain call answers the session's surface (`session_change::surface`
// with `managed: true`); a model request's (`step: true`) adds its render plan, limits
// and turn notes, or refuses the request. `provider` and `model` name where the request
// goes, which decides the plan-note form the module chooses. `newest` is the id of the
// newest stored message the request carries; the module brings the session's new
// messages in from OpenCode first only when it doesn't store that one yet.
// `held` is what the plugin still holds of the session's last request, and the numbers it
// counts for the messages this one appends (stitch.ts).
// `after_tool` says the request follows a tool result, so it is not its run's first.
// `fresh_results`, sent with `held`, says whether the messages this request appends hold
// a tool result. When they hold none, every result the request carries went out in the
// kept request, so the module delivers no send with a tool result at this request: its
// text would follow a result the model was already sent without it.
export type SurfaceBody = {
  // `own_signs`: this plugin can render replies that keep their own section signs (the plan's
  // `signs_above`). One that a running program loaded before an update can't.
  session_id: string; step?: true; own_signs?: true; at_ms?: number; model?: string; provider?: string; variant?: string; newest?: string;
  // IDs of hidden restart prompts carried by the unfiltered native request.
  restart_triggers?: string[];
  held?: import("./stitch.ts").Held; after_tool?: true; fresh_results?: boolean;
  // Asked for a fork's child session before the fork's first request, by a plugin that
  // keeps no request of the fork's head: the answer is the head's surface and the plan
  // its last request was rendered from (`Runner::fork_base`).
  fork_base?: true;
  run_id?: string;
  // Freeze the catalog of the head request selected by renderFork, not the current plan.
  fork_catalog?: true;
  generation?: number;
};
export type Surface = {
  managed: true;
  // The step's refusal code, such as `compaction_unavailable` or `tool_result_unrecorded`.
  refused?: string;
  // What the request's model means when the turn's model changes (model-change.ts).
  model_trial?: true;
  superseded?: true;
  // Names the model, effort and speed this request goes out on, for the routing accessor's
  // `account_choice()` (routing.ts). Absent when a turn can't change its model.
  account_choice?: string;
  generation?: number;
  system_text?: string | null;
  tools?: PlanTool[];
  // A digest of `tools`, on an answer that carries them: the plugin keeps it with the
  // request it sends and names it back as `Held.tools`, so the module can tell when a
  // run's tools are no longer the kept request's.
  tools_digest?: string;
  // The stored messages every request of the session leaves out, by id: the whole current
  // list, or none when absent. A restart leaves them behind (`render.ts` `withoutMessages`).
  excluded_message_ids?: string[];
  // A plan change offered for install on this request, which the plugin confirms.
  install?: boolean;
  // The tools a plan change applied during the running run removed (runner contract
  // §10.2, mid-run apply). Absent when none, and once that run has ended.
  mid_run_removed_tools?: string[];
  plan?: HostPlan;
  // What the plugin can check by itself until the next answered step (asks.ts).
  asks?: import("./asks.ts").AsksAnswer;
  // On a prompt's admission: why the first request of the run it starts must ask the
  // module (`asks`, the module's `Runner::run_start_asks`), or null when it need not.
  run_start?: { asks?: string | null };
  // On a prompt's admission: the tools a pending plan change adds, which the plugin
  // registers with the server then. The run's first request may install the change, and a
  // request can only carry tools registered before it was built.
  register_tools?: PlanTool[];
  // The answer to the request's `held` (the module's `opencode2::short_answer`). `same`
  // says the plugin's kept request is still what this one starts with and its counted
  // numbers are the plan's: `tail` is then the plan's items for the appended messages,
  // and the answer has no `system_text`, `tools` or `plan`: the plugin sends the request
  // joined from what it holds. In a session with no compaction plan, `rides` are the sends
  // riding the appended messages' tool results, by call id, which the plugin appends to
  // those results as it does a tool call's own answer's. Otherwise `why` says what differs,
  // and the answer is the full one.
  held?: { same: true; tail: PlanItem[]; rides?: Record<string, Ride[]> } | { same: false; why: string };
  view_version?: number;
  ack_view?: boolean;
  // The lowering rules the plan's view renders by (`StepPlan::render_epoch`): the ones
  // it was first served under. Absent with no plan.
  render_epoch?: number;
  ride_plan?: RidePlan;
  // `limits.max_output_tokens` is the run's output cap (`Endpoint::step_limits`), and
  // `output_exact` says routing resolved it, so the request asks for exactly that.
  limits?: { max_output_tokens?: number | null; output_exact?: boolean; final_step?: boolean; temperature?: number; reasoning_mode?: string };
  turn_notes?: TurnNote[];
  plan_notes?: PlanNote[];
  // A fork's model request (`runner::fork`): which request of the head it is based on.
  fork?: ForkStep;
  run_id?: string;
  step?: number;
  append?: string;
  fork_tools?: boolean;
  framing?: string;
  effort?: { effort: "low" | "medium" | "high"; previous: "low" | "medium" | "high" | "xhigh" | "max" };
  // The cache policy the request's run renders under, `null` for a provider whose auth
  // plugin the module doesn't hand one to.
  cache?: CachePolicy | null;
  // The serving model's media limits (media.ts), on every full answer; absent when none
  // is known. A short answer never carries them: the last full answer's stand.
  media_limits?: import("./media.ts").MediaLimits;
  // The images an earlier last resort replaced with notes, which a full render sends as
  // those notes again (media.ts `withNotes`); absent when there are none.
  media_notes?: { mid: string; part: string; note: string }[];
  // The store the module answers from, and the run the request belongs to: what a report
  // about the request is keyed with if it has to be queued.
  store_epoch?: string;
  report?: { run_id?: string };
};

// What a fork's model request is built from. A fork answers from a base: the newest
// model request its head had sent when the fork was prepared, as it went out, with the
// head's answer to it when that answer was finished by then and asks for no tool. The
// plugin holds that request (stitch.ts keeps each session's last few), and the module
// can't see it, so the module says which one it is: `head` is the head's session and
// `based_at_ms` the moment the fork was prepared, in Unix milliseconds on this
// machine's clock. `at` is the newest message the head stored then; a head that no
// longer stores it has no base. The plugin takes the base at the fork's first request
// and keeps it under `id` for the fork's later questions. `branch` lists the child
// session's stored messages that are the fork's earlier questions and answers, and
// `question` is the one this request asks. `limits` is the head's output cap.
export type ForkStep = {
  id: string;
  head: string;
  at: string;
  based_at_ms?: number;
  branch: string[];
  question: string;
  limits?: Surface["limits"];
};

// POST /oc2/surface/confirm (`Runner::confirm_surface`): the surface after the
// confirmation. `abort` names why the run must stop before any model request, such as
// `host_relaunch_failed`, when a required change wasn't installed.
export type ConfirmBody = { session_id: string; generation: number | undefined; verified: boolean; reason?: string };
export type ConfirmAnswer = { abort?: string };

// POST /oc2/tools/execute, /oc2/tools/wait and /oc2/tools/cancel (head_tools.rs). The
// call is keyed by `call_key` when OpenCode gives the assistant message id.
export type ToolCallKey = { session_id: string | undefined; call_id: string | undefined; call_key: string | undefined };
export type ToolExecuteBody = Omit<ToolCallKey, "call_key"> & {
  call_key?: string; tool: string; args: unknown; message_id?: string; run_id?: string; step?: number;
};
// `native_tools::Outcome`, tagged by `outcome`.
export type ToolOutcome =
  | { outcome: "completed"; result: unknown }
  | { outcome: "provider_unavailable"; provider: string; message: string }
  | { outcome: "provider_error"; code: string; message: string; detail: unknown }
  | { outcome: "deadline_exceeded" }
  | { outcome: "cancelled" }
  | { outcome: "outcome_unknown"; code: string }
  | { outcome: "session_scope_missing" };
// `step_asks`, on a settled call's answer, names what waits that only a step's answer
// delivers, so the model request after the call must ask the module (asks.ts).
// `rides`, on a settled call's answer, lists the sends the module delivered with this
// call's result, as a plan lists them on the call's tool part: the request that carries
// the result appends each one's text to it, whether or not that request asks.
// `held` beside `pending`: the call's provider holds it and answers when it can.
export type ToolReply = { pending?: boolean; held?: boolean; accepted?: boolean; reason?: string; result?: ToolOutcome; step_asks?: string; rides?: Ride[]; run_over?: true };

// One live session of a project folder, as `/oc2/registrations` answers it: its plan tools
// as `/oc2/surface` gives them, and the names its gate lets through.
export type Registered = { session_id: string; tools: PlanTool[]; allowed: string[] };

// POST /oc2/pre_user (bridge::shim_v4, the pre-user route): the person's text through
// the session's pre-user hooks. `blocks` is null when the module's deadline passed before
// the hooks answered, and `refused` names why a hook refused the text.
export type PreUserBody = { session_id: string; blocks: string[]; deadline_ms: number };
export type PreUserAnswer = { managed?: boolean; blocks?: string[] | null; refused?: string };

// POST /oc2/marker (`Runner::compaction_marker`): the marker the module asked OpenCode to
// write, or `{}` when it asked for none.
export type MarkerAnswer = {
  id?: string;
  summary?: string;
  checkpoint?: { checkpoint: number; through: string; session: string };
};

// POST /oc2/rows (`Runner::compaction_rows_below`, then `Endpoint::row_texts`): the
// stored rows the view keeps below compaction marker `marker`, oldest first, each as the
// JSON text OpenCode's HTTP API served it, so a row parsed here keeps OpenCode's own key
// order. With `page`, one page of them (`rows_page`): the texts from row `from` on, `next`
// while rows remain, and `set` naming the rows, which each later page sends back; a page
// whose `set` no longer names the rows answers `refused: "rows_changed"`.
export type RowsBody = { session_id: string; marker: string; page?: { from: number; set?: string } };
export type RowsAnswer = { row_texts?: string[]; set?: string; next?: number; refused?: string; reason?: string };

// POST /oc2/step/refused: a model request the plugin refused, and why. Answers `{}`.
export type StepRefusedBody = { session_id: string; reason: string; detail?: string; run_id?: string };
// POST /oc2/step/render_failed (`Runner::render_failed`): a view edit the request couldn't
// render, under applied view `view_version`. Answered at once, never queued: `retry` says
// the module now serves that view differently (without that part's replaces, or with no
// view), so the request is worth rendering again.
export type RenderFailedBody = { session_id: string; view_version: number; edit: import("./render.ts").FailedEdit };
export type RenderFailedAnswer = { accepted?: boolean; retry?: boolean };
// POST /oc2/step/failed: the first request of a newly picked model (`Surface.model_trial`)
// failed before an answer. `retry` says that the turn went back to its earlier model, so
// OpenCode is to prepare the request again.
export type StepFailedBody = { session_id: string; error: { type: string; message: string } };
export type StepFailedAnswer = { retry?: boolean };
// POST /oc2/outbox (`runner::outbox`): a session's report queue, sent before anything else
// after the plugin loads and after each outage. Answers one acknowledgement per entry.
export type OutboxBody = { session_id: string; entries: unknown[] };
export type OutboxAnswer = { acks?: { acked?: true; discarded?: true; refused?: string }[]; managed?: false };
// POST /oc2/step/rendered (logging::step_render): how a model request's render went.
export type StepRenderedBody = {
  session_id: string;
  elapsed_ms: number;
  wait_ms: number;
  entries: number;
  view_version: number | null;
  // Whether the render took the rows kept below the session's compaction marker from the
  // plugin's own cache rather than asking the module for them; false for a request with
  // no marker, which has no such rows.
  cached: boolean;
  // Where the render's time went, in microseconds by part (`logging::step_render_parts`
  // names them): the request to the module (`headers`, `body`, `parse`, and the answer's
  // length in `answer_chars`), then each part of the plugin's own work.
  parts_us?: Record<string, number>;
  // The request's numbers as counting on gives them (number.ts), compared with the
  // numbers of the plan it was rendered from: how many parts were compared and, when the
  // two differ, where. A joined request carries the counted numbers, so a full render
  // checks the count against the plan. A difference is reported once per message, not at
  // each request that still carries it.
  numbers?: import("./number.ts").NumbersCompared;
  // Whether the request had anything to ask the module for (asks.ts): `must` says why it
  // had to ask, and is left out for a request that had nothing to ask for.
  // `unasked_at_ms`: the request went out without asking, rendered at this time by the
  // server's clock, under plan generation `generation`.
  asked?: { must?: string; bytes: number; unasked_at_ms?: number; generation?: number };
  // Whether the request went out joined from the session's last one (`tail` messages
  // appended, `short`), or why it was rendered in full (`not`: nothing kept to join to,
  // or what the module's answer said changed).
  joined?: { not: string } | { tail: number; short: true };
  // The `after` of each plan note whose anchor message the request no longer carried.
  plan_notes_missing?: string[];
};

// POST /oc2/routing (`Runner::route_account`): an auth plugin's account question or
// report, relayed for its session. `choice` is the routing relay's answer, or null.
// `refused` is routing's refusal, answered only to a question that set `refusals`.
export type RoutingBody =
  | { session_id: string; op: "account_for" | "continue_billing"; provider: unknown; model: unknown; hold_wait_max_s?: unknown; warm_credential?: string; candidates?: unknown; refusals?: true; waits_for_capacity?: true; waits_for_selection?: true; step?: "main"; deadline_ms?: number; mode?: "continue"; account_request_id?: string; after?: string; exhausted?: unknown; paid_credits?: true; account_continue_billing?: true }
  | { session_id: string; op: "report"; sequence: number; report: unknown }
  // A choice whose caller had stopped waiting when it came, handed back by its `ask`.
  | { session_id: string; op: "unused"; ask: string };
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

// Each route's body and answer, so `ModuleCall` types both from the path.
export type Routes = {
  "/oc2/surface": { body: SurfaceBody; answer: Surface | NotHosted | Refused };
  "/oc2/surface/confirm": { body: ConfirmBody; answer: ConfirmAnswer | Refused };
  "/oc2/tools/execute": { body: ToolExecuteBody; answer: ToolReply };
  "/oc2/tools/wait": { body: ToolCallKey; answer: ToolReply };
  "/oc2/tools/cancel": { body: ToolCallKey; answer: ToolReply };
  "/oc2/pre_user": { body: PreUserBody; answer: PreUserAnswer | Refused };
  "/oc2/marker": { body: { session_id: string }; answer: MarkerAnswer };
  "/oc2/rows": { body: RowsBody; answer: RowsAnswer };
  "/oc2/step/refused": { body: StepRefusedBody; answer: unknown };
  "/oc2/step/render_failed": { body: RenderFailedBody; answer: RenderFailedAnswer };
  "/oc2/step/failed": { body: StepFailedBody; answer: StepFailedAnswer };
  "/oc2/step/rendered": { body: StepRenderedBody | { session_id: string; ack_view: true; view_version: number }; answer: { view_recorded?: boolean } };
  "/oc2/outbox": { body: OutboxBody; answer: OutboxAnswer };
  "/oc2/routing": { body: RoutingBody; answer: RoutingAnswer };
};
export type Route = keyof Routes;

// Posts `body` to route `path` of the module's endpoint and answers its JSON reply,
// giving up after `ms` while the module answers. `outageMs`, when given, answers how long
// the client has spent waiting out the module's absence (index.ts `createClient`).
export type ModuleCall = {
  <Path extends Route>(path: Path, body: Routes[Path]["body"], ms?: number): Promise<Routes[Path]["answer"]>;
  outageMs?: () => number;
};
