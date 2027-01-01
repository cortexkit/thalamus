// CortexKit's tools in a person's own Pi: Agent Foundational Toolkit' and Magic Context's, beside Pi's own
// and in the place of some.
//
// A change of the tools makes every chat pay for a new prompt cache, so the set is fixed
// when a chat opens. It comes from the last answer of the module, kept on disk, which
// also makes it independent of whether CortexKit runs at that moment. A newer answer replaces
// the file and counts from the next start.
//
// A person must be able to work without CortexKit. So a chat that finds it stopped gets Pi's own
// tools until it answers again, which is worth a new prompt cache.
import { argumentCheck, loadPiSchema } from "../head/arguments.ts";
import type { PiSchema } from "../head/arguments.ts";
import type { PiToolResult } from "../head/tools.ts";
import { callKey, deadline, outcomeResult, parameters, piResult, TOOL_OUTCOME_UNKNOWN } from "../head/tools.ts";
import type { ExtensionAPI, ExtensionContext, ToolDefinition } from "../host.ts";
import { failure } from "../shim/deadline.ts";
import { toolRow } from "./rows/index.ts";
import { asRecord, DISPLAY } from "./rows/shared.ts";
import { harmless, NOTHING_CHANGED, runCall } from "./running.ts";
import type { Answered } from "./running.ts";
import type { OwnCall, OwnQuestion, OwnTool } from "./wire.ts";

// Pi's own name for each kind of tool that one of ours can stand in for.
const STANDS_IN: Readonly<Record<string, string>> = Object.freeze({ read: "read", write: "write", edit: "edit", shell: "bash", grep: "grep" });
// How long asking for the tools may take. Only a start without a kept set waits for it.
const TOOLS_MS = 10_000;

const AWAY = "CortexKit isn't running, so nothing was done. From the next step on you have Pi's own tools: call the one you need, with the input that it asks for.";

// Where the tools are kept between two starts.
export type KeptTools = { read(): Promise<OwnTool[] | undefined>; write(tools: readonly OwnTool[]): Promise<void> };

export type OwnToolsOptions = {
  call: OwnCall;
  kept: KeptTools;
  // A call settled, and its answer said what waits for the next request, if anything.
  settled?: (session: string, waits: string | undefined) => void;
  // A call waited in vain for a CortexKit that isn't running.
  away?: (session: string) => void;
  // The tools that Pi has by itself, by their names.
  pis?: () => Readonly<Record<string, ToolDefinition>>;
  loadSchema?: () => Promise<PiSchema>;
  // This process has fewer tools than it should have, until it is started again.
  incomplete?: () => void;
  // These parts of CortexKit are too old for a person's own app.
  outdated?: (parts: readonly string[]) => void;
  now?: () => number;
  onError?: (error: unknown) => void;
};

// The result as data, for a script of the model in Pi's Code Mode. A picture comes without its
// bytes, because the result's image already has them.
function structured(value: unknown, content: PiToolResult["content"]) {
  const record = asRecord(value);
  if (record?.type !== "image" || record.data !== undefined) return value as PiToolResult["structuredContent"];
  const image = content.find((part) => part.type === "image");
  return image === undefined ? undefined : { ...record, data: image.data } as PiToolResult["structuredContent"];
}

export function createOwnTools({ call, kept, settled = () => {}, away = () => {}, pis = () => ({}), incomplete = () => {}, outdated = () => {}, loadSchema = loadPiSchema, now = () => performance.now(), onError = () => {} }: OwnToolsOptions) {
  const ours: ToolDefinition[] = [];
  let running = true;
  // Our active tools that Pi has no counterpart for, while Pi's own ones stand in.
  let hidden: string[] = [];

  // Gives the chat the tools that work now: ours, or Pi's own ones while CortexKit isn't running.
  // A change counts from the chat's next request.
  function offer(pi: Pick<ExtensionAPI, "registerTool" | "getActiveTools" | "setActiveTools">, runs: boolean): void {
    if (runs === running || ours.length === 0) return;
    running = runs;
    if (runs) {
      for (const tool of ours) pi.registerTool(tool);
      pi.setActiveTools([...new Set([...pi.getActiveTools(), ...hidden])]);
      return;
    }
    const own = pis();
    const active = pi.getActiveTools();
    hidden = ours.map(({ name }) => name).filter((name) => own[name] === undefined && active.includes(name));
    for (const { name } of ours) if (own[name] !== undefined) pi.registerTool(own[name]);
    pi.setActiveTools(active.filter((name) => !hidden.includes(name)));
  }

  type Pi = Pick<ExtensionAPI, "registerTool" | "getActiveTools" | "setActiveTools">;

  // Offers the tools and returns their names. Pi waits for this before it takes a prompt, so it
  // starts with the tools that the folder had last time. When the module then names others, those
  // take their place, so that they fit what the model reads about them: a part of CortexKit can
  // have been updated or switched off since.
  async function start(pi: Pi): Promise<string[]> {
    const known = await kept.read().catch((error) => { onError(error); return undefined; });
    const lacking = () => { if (known === undefined) incomplete(); };
    let whole = false;
    const asked = call("/own/tools", {}, TOOLS_MS).then(({ tools, missing = [], too_old = [] }) => {
      if (!Array.isArray(tools)) throw failure("cortexkit_tools_unknown");
      if (too_old.length > 0) outdated(too_old);
      // An incomplete set would cost the person those tools at the next start, too.
      if (missing.length > 0) lacking();
      else {
        whole = true;
        if (JSON.stringify(tools) !== JSON.stringify(known)) void kept.write(tools).catch(onError);
      }
      return tools;
    });
    if (known !== undefined) asked.catch(onError);
    const tools = known ?? await asked.catch((error: { code?: unknown }) => {
      onError(error);
      // The person hears of a refusal in its own words (link.ts).
      if (!String(error?.code).startsWith("personal_")) lacking();
      return [];
    });
    const names = await register(pi, tools);
    if (known !== undefined) void asked.then(async (now) => {
      if (whole && JSON.stringify(now) !== JSON.stringify(known)) await replace(pi, now);
    }, () => {}).catch(onError);
    return names;
  }

  async function replace(pi: Pi, tools: readonly OwnTool[]): Promise<void> {
    const before = ours.splice(0).map(({ name }) => name);
    running = true;
    const names = await register(pi, tools);
    const own = pis();
    const gone = before.filter((name) => !names.includes(name));
    for (const name of gone) if (own[name] !== undefined) pi.registerTool(own[name]);
    const active = pi.getActiveTools().filter((name) => !gone.includes(name) || own[name] !== undefined);
    // A tool that the person switched off stays off.
    pi.setActiveTools([...new Set([...active, ...names.filter((name) => !before.includes(name))])]);
  }

  async function register(pi: Pi, tools: readonly OwnTool[]): Promise<string[]> {
    if (tools.length === 0) return [];
    // Pi corrects a call's arguments to fit the schema before it runs a tool, which can change
    // what the model asked for. The check refuses such a call instead (../head/arguments.ts).
    // Without Pi's validator, Pi's own behaviour is what the person has for every other tool.
    const schema = await loadSchema().catch((error) => { onError(error); return undefined; });
    const offered: string[] = [];
    for (const tool of tools) {
      if (tool.only === "subagent") continue;
      const name = tool.stands_in === undefined ? tool.name : STANDS_IN[tool.stands_in];
      // Pi has no counterpart for every kind, and a newer module may name a kind that this
      // version doesn't know.
      if (name === undefined) continue;
      const input = parameters(tool);
      const definition: ToolDefinition = {
        name, label: name, description: tool.description ?? "",
        parameters: input as ToolDefinition["parameters"],
        ...(schema === undefined ? {} : { prepareArguments: argumentCheck(name, input, () => schema) as ToolDefinition["prepareArguments"] }),
        ...(tool.output_schema === undefined ? {} : { outputSchema: tool.output_schema as ToolDefinition["outputSchema"] }),
        ...toolRow(name),
        execute: (id, params, signal, _onUpdate, ctx) => execute(tool, id, params, signal, ctx),
      };
      pi.registerTool(definition);
      ours.push(definition);
      offered.push(name);
    }
    return offered;
  }

  async function execute(tool: OwnTool, id: string, params: unknown, signal: AbortSignal | undefined, ctx: ExtensionContext) {
    const session = ctx.sessionManager.getSessionId();
    let dialog: AbortController | undefined;
    // A call without an answer may have left something waiting that nobody told about.
    let waits: string | undefined = "tool_answer_unknown";
    try {
      const { reply } = await runCall({
        call, key: { session_id: session, call_id: id, call_key: callKey(ctx.sessionManager, session, id) ?? `${session}/${id}` },
        tool: tool.name, args: params ?? {}, limitMs: deadline(tool, params), signal, now, onError,
        ask: (question) => ask(ctx, question, (dialog = new AbortController()).signal),
        withdraw: () => dialog?.abort(),
      });
      if (typeof reply === "object") waits = typeof reply.step_asks === "string" ? reply.step_asks : undefined;
      if (reply === "away") {
        away(session);
        throw Object.assign(new Error(AWAY), { code: "cortexkit_away" });
      }
      if (harmless(reply)) throw Object.assign(new Error(NOTHING_CHANGED), { code: "cortexkit_no_answer" });
      if (reply === "unknown") return piResult(TOOL_OUTCOME_UNKNOWN);
      if (reply.accepted === false) throw failure(reply.reason ?? "tool_refused");
      const result = outcomeResult(reply.result, false, undefined);
      const details = asRecord(reply.details);
      const data = structured(reply.structured, result.content);
      return {
        ...result,
        ...(details === undefined ? {} : { details: { [DISPLAY]: details } }),
        ...(data === undefined ? {} : { structuredContent: data }),
      };
    } finally {
      settled(session, waits);
    }
  }

  // Puts a question to the person. Pi has no permission rules, and its own tools ask nobody.
  // So only the exceptions reach the person, as with the extension that Agent Foundational Toolkit had for Pi.
  async function ask(ctx: ExtensionContext, question: OwnQuestion, taken: AbortSignal): Promise<Answered> {
    if (question.exception !== true) return { answer: { outcome: "allowed" } };
    // In RPC mode a dialog goes to a program that may never answer it, so only Pi's own
    // screen counts.
    const { mode } = ctx as { mode?: string };
    if (!ctx.hasUI || (mode !== undefined && mode !== "tui")) return { answer: { outcome: "unavailable" } };
    try {
      const yes = await ctx.ui.confirm(question.message ?? question.patterns.join(", "), "", { signal: taken });
      return { answer: { outcome: yes ? "allowed" : "rejected" } };
    } catch (error) {
      onError(error);
      return { answer: { outcome: "unavailable" } };
    }
  }

  return { start, offer };
}
