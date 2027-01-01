// What the extension in a person's own Pi and the module say to each other. The managed
// extension's exchanges are in ../wire.ts; the shapes that both share come from there. The
// OpenCode plugin's counterpart is opencode2-plugin/thalamus/own/wire.ts.
import type { FailedEdit } from "../head/plan.ts";
import type { HostPlan, MarkerAnswer, PlanInsert, PlanItem, PlanTool, StepAsks, StepHeld, ToolReply } from "../wire.ts";

// POST /own/step: before a model request that has something to ask. `leaf` is the newest
// entry on Pi's path. Pi writes a new chat's file only with its first reply, so the module
// can answer for fewer entries than the request has; the extension numbers the others by
// counting on. `context` and `output` are the model's limits as Pi knows them, and
// `compacts_at` is the size at which Pi compacts a chat by itself, unless that is off.
//
// `request` names the question and `wait_ms` is how long the app waits for the answer. An
// answer that comes later is dropped, so the module answers in time with the view in use and
// counts a view as used only when the report names the question whose answer brought it.
export type OwnStepBody = {
  request: string; wait_ms: number; session_id: string; at_ms: number; provider?: string; model?: string; variant?: string;
  leaf?: string; context?: number; output?: number; compacts_at?: number; held?: StepHeld;
};

// How a request is to go out. `history` says who looks after the chat's old messages: with
// `app` Pi keeps them as it does by itself, behind the messages of `head` (what the project
// and the person are about, for somebody who wants Pi's own compaction and Magic Context's
// memories), with `view` they are rendered from `plan`, or
// joined to the last request when `held.same` says so (../head/stitch.ts). `guidance` is the
// text that follows Pi's own system text from the next prompt on.
export type OwnStep =
  | { refused: string; message?: string }
  | { history: "app"; guidance?: string | null; head?: PlanInsert[] }
  | {
    history: "view"; guidance?: string | null; generation: number; asks?: StepAsks;
    held?: { same: true; tail: PlanItem[] } | { same: false; why: string };
    plan?: HostPlan; view_version?: number; render_epoch?: number;
  };

// POST /own/step/rendered: after a request went out. Nothing waits for it.
export type OwnRenderedBody = {
  session_id: string; elapsed_ms: number; wait_ms: number; view_version: number | null; leaf?: string;
  // How the messages went out: as Pi built them, joined to the last request, or rendered in
  // full. `kept` says that the module's answer wasn't there and the last view was used
  // without it.
  went: "app" | "joined" | "full"; kept?: true;
  // The question whose answer this request went out with.
  request?: string;
  asked: { must?: string; bytes: number };
};

// `marker` is the id of a compaction entry that the module wants in Pi's file at the view's
// cut, so that Pi without this extension starts there, too. It is added when a turn ends.
export type OwnRenderedAnswer = { marker?: string } | null | undefined;

// POST /own/marker: Pi is about to compact the chat, or a turn ended while the module waits
// for its marker (`id`). An answer without a summary leaves a compaction to Pi.
export type OwnMarkerAnswer = MarkerAnswer & { refused?: string };

// The answer to `personal.open`. `guidance` is the text that tells the model about CortexKit's
// tools, null when there is none, and absent when the person switched it off here.
export type OwnOpened = { guidance?: string | null };

// One of CortexKit's tools for this folder. `stands_in` names the kind of Pi's own tool whose
// place it takes; without it the tool is offered beside Pi's.
// `only` keeps a tool to the chats that a person has, or to those that a chat starts for a
// part of its work. Pi has none of the second kind.
// `output_schema` describes `structured` of the tool's answers, for Pi's Code Mode.
export type OwnTool = PlanTool & { stands_in?: string; only?: "chat" | "subagent"; output_schema?: object };

// The tools of this folder. `missing` names the parts of CortexKit that are installed and
// didn't answer in time, so their tools aren't in the list. `too_old` names those that run here
// in a version from before people's own apps.
export type OwnToolsAnswer = { tools: OwnTool[]; missing?: string[]; too_old?: string[] };

// What OpenCode's rules say about reading files, in their order, the last match counting. A
// tool that looks through many files leaves out those that they close. `unknown` when the
// rules can't be read. Pi has no such rules and sends nothing.
export type ReadRules =
  | { readonly version: 1; readonly rules: readonly { readonly resource: string; readonly effect: "allow" | "deny" | "ask" }[] }
  | { readonly version: 1; readonly unknown: true };

// A permission question of a running call, as its provider sent it. Pi has no rules, so the
// members that OpenCode checks its rules with don't count here. `message` is the question in
// one sentence. `exception` tells a question that a rule rarely answers (a file outside the
// project, say) from an ordinary one, which Pi doesn't put to the person (tools.ts).
export type OwnQuestion = {
  id: string; message?: string; permission: string; patterns: string[]; always: string[];
  metadata?: Record<string, unknown>; exception?: boolean;
  rules_only?: boolean; about?: "unreadable_command" | "terminal_text";
};
export type OwnAnswer = {
  question: string; message?: string;
  outcome: "allowed" | "denied_by_rule" | "rejected" | "cancelled" | "unavailable";
};
// While a call is pending, `question` is the one it waits on now. A reply without it says that
// no question is open any more. `pure` comes with a lost outcome when the tool that ran has no
// effects.
export type OwnToolReply = Pick<ToolReply, "pending" | "held" | "accepted" | "reason" | "result" | "step_asks"> & {
  question?: OwnQuestion;
  pure?: true;
  // The live tool row, separate from the model's result.
  details?: Record<string, unknown>;
  // The result as data, for a script of the model. Only the first answer has it.
  structured?: unknown;
};

type ToolCallKey = { session_id: string; call_id: string; call_key: string };

export type OwnRoutes = {
  "/own/step": { body: OwnStepBody; answer: OwnStep };
  "/own/step/rendered": { body: OwnRenderedBody; answer: OwnRenderedAnswer };
  "/own/step/render_failed": { body: { session_id: string; view_version: number; edit: FailedEdit }; answer: { retry?: boolean } };
  "/own/tools": { body: Record<string, never>; answer: OwnToolsAnswer };
  "/own/tools/execute": { body: ToolCallKey & { tool: string; args: unknown; read_rules?: ReadRules }; answer: OwnToolReply };
  "/own/tools/wait": { body: ToolCallKey & { answer?: OwnAnswer; knows?: string }; answer: OwnToolReply };
  "/own/tools/cancel": { body: ToolCallKey & { reason?: "person_stopped" }; answer: unknown };
  "/own/marker": { body: { session_id: string; asked?: true }; answer: OwnMarkerAnswer };
};

// Sends `body` to the module and answers its reply. It throws when the service or the module
// can't be reached, or when `ms` pass without an answer. An error of a request that surely
// never left the app is marked with `unsent`.
export type OwnCall = <Path extends keyof OwnRoutes>(path: Path, body: OwnRoutes[Path]["body"], ms: number) => Promise<OwnRoutes[Path]["answer"]>;
export const unsent = (message: string) => Object.assign(new Error(message), { code: "cortexkit_away", unsent: true });
export const neverSent = (error: unknown) => (error as { unsent?: unknown } | null | undefined)?.unsent === true;
// The connection ended under the request, so it may have arrived and has no answer. Only a
// request that changes nothing may be sent again.
export const cutShort = (error: unknown) => (error as { cut?: unknown } | null | undefined)?.cut === true;
