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
  keep_warm?: "off" | "hours" | "always" | "auto";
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
  session_id: string; step?: true; at_ms?: number; model?: string; provider?: string; newest?: string;
  held?: import("./stitch.ts").Held; after_tool?: true; fresh_results?: boolean;
};
export type Surface = {
  managed: true;
  // The step's refusal code, such as `compaction_unavailable` or `tool_result_unrecorded`.
  refused?: string;
  generation?: number;
  system_text?: string | null;
  tools?: PlanTool[];
  // A plan change offered for install on this request, which the plugin confirms.
  install?: boolean;
  plan?: HostPlan;
  // What the plugin can check by itself until the next answered step (asks.ts).
  asks?: import("./asks.ts").AsksAnswer;
  // On a prompt's admission: why the first request of the run it starts must ask the
  // module (`asks`, the module's `Runner::run_start_asks`), or null when it need not.
  run_start?: { asks?: string | null };
  // The answer to the request's `held` (the module's `opencode2::short_answer`). `same`
  // says the plugin's kept request is still what this one starts with and its counted
  // numbers are the plan's: `tail` is then the plan's items for the appended messages.
  // With short answers on, such an answer has no `system_text`, `tools` or `plan`: the
  // plugin sends the request joined from what it holds. Otherwise `why` says what
  // differs, and the answer is the full one.
  held?: { same: true; tail: PlanItem[] } | { same: false; why: string };
  view_version?: number;
  // The lowering rules the plan's view renders by (`StepPlan::render_epoch`): the ones
  // it was first served under. Absent with no plan.
  render_epoch?: number;
  ride_plan?: RidePlan;
  // `limits.max_output_tokens` is the run's output cap (`Endpoint::step_limits`).
  limits?: { max_output_tokens?: number | null; final_step?: boolean };
  turn_notes?: TurnNote[];
  plan_notes?: PlanNote[];
  // A head's model request is numbered (`opencode2::endpoint`), and the plugin names the
  // number when it reports what it served (`StepRenderedBody.served`), so the module pairs
  // the report with this answer.
  serve_id?: number;
  // A fork's model request (`runner::fork`): what to rebuild the head's request from.
  fork?: ForkStep;
  // The cache policy the request's run renders under, `null` for a provider whose auth
  // plugin the module doesn't hand one to.
  cache?: CachePolicy | null;
  // The store the module answers from, and the run the request belongs to: what a report
  // about the request is keyed with if it has to be queued.
  store_epoch?: string;
  report?: { run_id?: string };
};

// What a fork's model request is built from: the head's last served request, named by
// the head's session, the newest stored message the request carried and the compaction
// marker it was built from, the module's answer to that request's step, and the digest
// the plugin recorded when it served it. `branch` lists the child session's stored
// messages that are the fork's earlier questions and answers, and `question` is the one
// this request asks.
export type ForkStep = {
  head: string;
  digest: string;
  parts?: Record<string, string>;
  newest: string | null;
  marker: string | null;
  surface: Surface;
  branch: string[];
  question: string;
};

// POST /oc2/surface/confirm (`Runner::confirm_surface`): the surface after the
// confirmation. `abort` names why the run must stop before any model request, such as
// `host_relaunch_failed`, when a required change wasn't installed.
export type ConfirmBody = { session_id: string; generation: number | undefined; verified: boolean; reason?: string };
export type ConfirmAnswer = { abort?: string };

// POST /oc2/tools/execute, /oc2/tools/wait and /oc2/tools/cancel (head_tools.rs). The
// call is keyed by `call_key` when OpenCode gives the assistant message id.
export type ToolCallKey = { session_id: string | undefined; call_id: string | undefined; call_key: string | undefined };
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
// `step_asks`, on a settled call's answer, names what waits that only a step's answer
// delivers, so the model request after the call must ask the module (asks.ts).
// `rides`, on a settled call's answer, lists the sends the module delivered with this
// call's result, as a plan lists them on the call's tool part: the request that carries
// the result appends each one's text to it, whether or not that request asks.
export type ToolReply = { pending?: boolean; accepted?: boolean; reason?: string; result?: ToolOutcome; step_asks?: string; rides?: Ride[] };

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
// order.
export type RowsBody = { session_id: string; marker: string };
export type RowsAnswer = { row_texts?: string[] };

// POST /oc2/step/refused: a model request the plugin refused, and why. Answers `{}`.
export type StepRefusedBody = { session_id: string; reason: string; detail?: string };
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
  // two differ, where. Counting is not used to render yet; this says whether it could be.
  // A difference is reported once per message, not at each request that still carries it.
  numbers?: import("./number.ts").NumbersCompared;
  // Whether the request could have been joined from the session's last one (stitch.ts):
  // the messages sent then, with this request's appended messages rendered after them.
  // `not` says why it couldn't (`failed` with `error` when the attempt itself threw).
  // Otherwise `tail` is how many messages it appended, and `differ` says where the joined
  // request's bytes differ from the fully rendered one's, when they do: the position of
  // the first differing message, and whether it lies in the part already sent or in the
  // appended part. `earlier_changed` is set when a message of the last request changed
  // although its first and last message stayed. Requests are not built this way yet.
  // Whether the request had anything to ask the module for (asks.ts): `must` says why it
  // had to ask, and is left out for a request that had nothing to ask for. For such a
  // request `missed` says what the module's answer held that it would not have had.
  // `unasked_at_ms`: the request went out without asking, rendered at this time by the
  // server's clock, under plan generation `generation`.
  asked?: { must?: string; missed?: string; bytes: number; unasked_at_ms?: number; generation?: number };
  joined?: {
    not?: import("./stitch.ts").NotJoined | "failed";
    error?: string;
    tail?: number;
    // Set when the request that went out was the joined one, from a short answer: there
    // was then no full render to compare it with.
    short?: true;
    // Set when the system text or the tools kept from the session's last request are not
    // the ones this request was rendered with, although the plan generation is the same.
    head_changed?: true;
    differ?: { at: number; in: "sent" | "appended" };
    earlier_changed?: true;
  };
  // The `after` of each plan note whose anchor message the request no longer carried.
  plan_notes_missing?: string[];
  // What a head's request handed OpenCode, for forks to rebuild it: the step answer's
  // `serve_id`, the request's digest (fork.ts `servedDigest`) and each part's
  // (`servedParts`), the newest stored message it carried, the compaction marker it was
  // built from, and the model it went to, which a fork's child session is created on.
  served?: {
    serve_id: number; digest: string; parts: Record<string, string>; newest: string | null; marker: string | null; model: unknown;
  };
};

// POST /oc2/routing (`Runner::route_account`): an auth plugin's account question or
// report, relayed for its session. `choice` is the routing relay's answer, or null.
// `refused` is routing's refusal, answered only to a question that set `refusals`.
export type RoutingBody =
  | { session_id: string; op: "account_for"; provider: unknown; model: unknown; hold_wait_max_s?: unknown; warm_credential?: string; refusals?: true }
  | { session_id: string; op: "report"; sequence: number; report: unknown };
export type RoutingChoice = {
  account_id: string;
  credential_id?: string;
  hold?: { retry_after_ms: number };
};
export type RoutingAnswer = { choice?: RoutingChoice | null; refused?: unknown };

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
  "/oc2/step/rendered": { body: StepRenderedBody; answer: unknown };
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
