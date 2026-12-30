// A Pi head's tools and system text come from its plan, which the
// module froze when the head attached. Each plan tool is registered in Pi under its
// own name and runs in the module, through the provider that serves it. Pi's own
// built-in tools are switched off: the plan decides the whole tool set.
import { argumentCheck, loadPiSchema } from "./arguments.ts";
import type { PiSchema } from "./arguments.ts";
import type { Asks } from "./asks.ts";
import type { HeadSession } from "./bootstrap.ts";
import { toolReplyLost } from "./connect.ts";
import type { EntryReader } from "./step.ts";
import type { AgentMessage, ExtensionAPI, ExtensionContext, ToolDefinition } from "../host.ts";
import type { ConfirmAnswer, PlanTool, SurfaceAnswer, ToolOutcome } from "../wire.ts";

// A surface as the extension keeps it: the plan generation its tools and system text
// belong to, and whether it is a change offered for install that isn't confirmed yet.
type Surface = { generation: number; tools: PlanTool[]; system_text: unknown; install: boolean };
// A tool result as Pi takes it from a tool's `execute`.
export type PiToolResult = Awaited<ReturnType<ToolDefinition["execute"]>>;
// A tool a request declares, as Pi carries it on a system message.
type DeclaredTool = { name: string; parameters?: unknown };

// Only the module sees provider progress. Let it enforce silence and the
// two-minute fallback; the extension guards the longest possible wait (tool-provider §4.4).
const UNDECLARED_CALL_MS = 24 * 60 * 60_000;
const REPLY_MARGIN_MS = 30_000;
// Use the module's warning for a lost call outcome (LOST in
// crates/thalamus-harness-module/src/head_tools/durable.rs).
export const TOOL_OUTCOME_UNKNOWN = "this call may have run; check its effects before repeating it";
// One tool request's wait. The module answers each `execute` or `wait` within its own
// slice (under a minute), `pending` while the call still runs, so no request outlives
// the runtime's own fetch limit (Node gives up after 300 s without a reply) however long
// a call is held.
const TOOL_REQUEST_MS = 120_000;
// A run's start reports an offered install this many times before it stops the run, this
// long apart. Asking again is safe: the module answers a change it already put in effect
// with that surface, and one it never heard about as a first report.
const CONFIRM_ATTEMPTS = 3;
const CONFIRM_RETRY_MS = 500;
// How many entries back from the leaf a call's reply is looked for. A reply's results
// and the controls between them are all that can follow it while its calls run.
const CALL_KEY_WALK = 512;

// How long a call may take before the extension gives up on it.
export function deadline(tool: PlanTool, args: unknown) {
  const reply = tool.reply;
  if (!reply || !Number.isSafeInteger(reply.max_ms)) return UNDECLARED_CALL_MS + REPLY_MARGIN_MS;
  const max = reply.max_ms!;
  const hold = reply.hold_argument;
  if (!hold) return max + REPLY_MARGIN_MS;
  const value = (args as Record<string, unknown> | undefined)?.[hold.name];
  const ms = Number.isSafeInteger(value) && (value as number) >= 1 ? value as number : hold.default_ms;
  return Math.min(ms + hold.grace_ms, max) + REPLY_MARGIN_MS;
}

// A provider's result in Pi's tool-result shape: text and images stay in order.
// `result` is whatever the provider answered (`native_tools::Outcome::Completed`), so
// each shape is checked before it is used.
// Keep the selection in sync with the runner's `tool_result::Content::of` byte count.
export function piResult(result: unknown): PiToolResult {
  const given = result as {
    output?: unknown; content?: unknown; structuredContent?: unknown; isError?: unknown; error?: unknown;
  } | null | undefined;
  const failed = given?.isError === true || (given?.error != null && typeof given.error === "object" && !Array.isArray(given.error));
  const status = failed ? { isError: true } : {};
  if (typeof result === "string") return { content: [{ type: "text", text: result }], details: undefined };
  if (typeof given?.output === "string") return { content: [{ type: "text", text: given.output }], details: undefined, ...status };
  if (Array.isArray(given?.content)) {
    const content = (given.content as unknown[]).flatMap((item): PiToolResult["content"] => {
      const part = item as { type?: unknown; text?: unknown; data?: unknown; mimeType?: unknown } | null | undefined;
      if (part?.type === "text" && typeof part.text === "string") return [{ type: "text", text: part.text }];
      if (part?.type === "image" && typeof part.data === "string" && typeof part.mimeType === "string") {
        return [{ type: "image", data: part.data, mimeType: part.mimeType }];
      }
      return [];
    });
    return { content, details: undefined, ...(given.structuredContent !== undefined ? { structuredContent: given.structuredContent as PiToolResult["structuredContent"] } : {}), ...status };
  }
  return { content: [{ type: "text", text: JSON.stringify(result) }], details: undefined, ...status };
}

// What a settled call answers the model with, or the error that Pi records for it and the
// model reads as the call's result. `stopped` says that the person stopped it, who then
// knows why it was cancelled.
export function outcomeResult(outcome: ToolOutcome | undefined, stopped: boolean, provider: string | undefined): PiToolResult {
  if (outcome?.outcome === "completed") return piResult(outcome.result);
  if (outcome?.outcome === "cancelled" && !stopped) {
    return piResult({
      output: "The call was cancelled before it finished, so it may have run partly or fully. Check its effects before repeating it.",
      isError: true,
    });
  }
  if (outcome?.outcome === "provider_unavailable") throw new Error(`provider_unavailable: ${provider ?? "unknown"}`);
  throw new Error(JSON.stringify(outcome ?? { outcome: "invalid_reply" }));
}

// The schema Pi is given for a plan tool.
export function parameters(tool: PlanTool) {
  const schema = tool.input_schema ?? { type: "object", properties: {} };
  // Only catalog tools have a schema digest; leave caller-authored submit_result alone.
  return typeof tool.schema_digest === "string" && schema.type === "object" && !Object.hasOwn(schema, "properties")
    ? { ...schema, properties: {} }
    : schema;
}

// Whether Pi now offers exactly `surface`'s tools, as registered, and will send its
// system text. Read back from Pi itself, so another extension's change is caught.
function installed(pi: ExtensionAPI, ctx: ExtensionContext, surface: Surface, active: readonly string[]) {
  const names = surface.tools.map((tool) => tool.name);
  if (active.length !== names.length || !names.every((name) => active.includes(name))) return false;
  const all = new Map(pi.getAllTools().map((info) => [info.name, info]));
  for (const tool of surface.tools) {
    const info = all.get(tool.name);
    if (!info || info.description !== (typeof tool.description === "string" ? tool.description : "")
      || JSON.stringify(info.parameters) !== JSON.stringify(parameters(tool))) return false;
  }
  return typeof surface.system_text !== "string" || ctx.getSystemPrompt?.() === surface.system_text;
}

// The tools a request declares. Pi carries them as deltas on its system messages
// (`toolsAdded`, then `toolsRemoved`), replayed in order as pi-ai's `getCurrentTools` does.
export function declaredTools(messages: readonly AgentMessage[]): DeclaredTool[] {
  const tools = new Map<string, DeclaredTool>();
  for (const message of messages) {
    if (message?.role !== "system") continue;
    for (const tool of message.toolsRemoved ?? []) tools.delete(tool?.name);
    for (const tool of message.toolsAdded ?? []) if (typeof tool?.name === "string") tools.set(tool.name, tool);
  }
  return [...tools.values()];
}

// Whether a request's declared tools are exactly `surface`'s, by name and schema.
function declares(declared: DeclaredTool[], surface: Surface) {
  if (declared.length !== surface.tools.length) return false;
  const byName = new Map(declared.map((tool) => [tool.name, tool]));
  return surface.tools.every((tool) => byName.has(tool.name)
    && JSON.stringify(byName.get(tool.name)!.parameters) === JSON.stringify(parameters(tool)));
}

// A surface the module answered: the plan generation its tools and system text belong
// to. `install` marks a change offered for install, which the extension must read back
// and confirm before the module puts it in effect.
function readSurface(value: SurfaceAnswer | null | undefined): Surface | undefined {
  if (!Number.isSafeInteger(value?.generation) || !Array.isArray(value?.tools)) return undefined;
  return { generation: value!.generation!, tools: value!.tools!.filter((tool) => typeof tool?.name === "string"),
    system_text: value!.system_text, install: value!.install === true };
}

// A tool call's durable key, `<Pi session id>/<assistant entry id>/<call id>`, as the
// module keys it (`CallKeys::pi` in runner/call_identity.rs): the call id is the model's,
// which a model may reuse in a later step, and the entry holding the call tells the two
// apart; an entry id is unique only within its session, so the session id makes the key
// unique across every session the module hosts. Pi stores a reply before it runs the
// reply's calls and stores each result after it, so the reply is the first assistant
// entry on the path back from the session's leaf. Undefined when that entry doesn't hold
// the call, or isn't found. Calls Pi made before its session moved into this module keep
// the key their old runner gave them (`<assistant entry id>/<call id>`); the module serves
// those, and this keys only calls the extension runs now.
export function callKey(manager: Partial<EntryReader> | undefined, sessionId: string | undefined,
  toolCallId: string) {
  if (!sessionId) return undefined;
  let id = manager?.getLeafId?.();
  const seen = new Set<string>();
  while (id !== null && id !== undefined && !seen.has(id) && seen.size < CALL_KEY_WALK) {
    seen.add(id);
    const entry = manager!.getEntry?.(id);
    if (!entry) return undefined;
    const message = entry.type === "message" ? entry.message : undefined;
    if (message?.role === "assistant") {
      const holds = Array.isArray(message.content)
        && message.content.some((block) => block?.type === "toolCall" && block.id === toolCallId);
      return holds ? `${sessionId}/${entry.id}/${toolCallId}` : undefined;
    }
    id = entry.parentId;
  }
  return undefined;
}

// Registers the plan's tools for each attached session and answers Pi's system prompt
// with the plan's text. `session(id)` returns the attached session's
// `{connection, initial}`, where `initial` is the module's open reply.
//
// The plan can change mid-session (llm-runner `session_change`). Pi can't be restarted
// on a new plan, so at each run's start the extension asks the module for the surface
// that run must use and installs it in place; a change offered for install is read back
// from Pi once the run's options are set, at `agent_start`, before any model request,
// and confirmed. The module puts it in effect only once it is verified, and its
// per-call gate refuses any tool the plan in effect doesn't offer, whatever Pi has
// active.
//
// Each plan tool checks a call's raw arguments against its schema before Pi validates
// them (head/arguments.ts), with pi-schema from the running Pi, which `loadSchema`
// loads.
export function registerPlanTools(pi: ExtensionAPI, { session, onError = () => {}, confirmRetryMs = CONFIRM_RETRY_MS,
  loadSchema = loadPiSchema, now = () => performance.now(), asks, onRunCache = () => {}, onRunLimits = () => {}, onRunMedia = () => {} }: {
  session: (id: string | undefined) => HeadSession | undefined;
  onError?: (error: unknown) => void;
  confirmRetryMs?: number;
  loadSchema?: () => Promise<PiSchema>;
  // The clock a call's reply limit is measured by; a test passes its own.
  now?: () => number;
  // Told what each settled call's answer and each run's surface say about the model
  // request after them (head/asks.ts).
  asks?: Asks;
  // Told the cache policy each run's surface lists for the session, which the run's
  // first request uses even when it goes out without asking the module.
  onRunCache?: (id: string, policy: unknown) => void;
  // The run's limits from the module's answer at its start, for the routing handle's
  // `max_output_tokens()`.
  onRunLimits?: (id: string, limits: unknown) => void;
  // The serving model's media limits from the module's answer at a run's start
  // (head/media.ts), which the run's first request uses even when it doesn't ask.
  onRunMedia?: (id: string, limits: unknown) => void;
}) {
  // Each registered tool's definition, so a changed one is registered again (Pi keeps
  // one definition per name for this extension).
  const registered = new Map<string, string>();
  // Per session, the surface the next run uses.
  const surfaces = new Map<string | undefined, Surface>();
  // Per session, the plan tool calls running in the module, by when each was handed over,
  // for the routing handle's `tool_wait()` (head/routing.ts).
  const waits = new Map<string, Set<{ since: number }>>();
  // Capture the local turn before awaiting execute. A reply that comes back after
  // agent_end must not stop a later turn, even if the surface fetch failed.
  const turns = new Map<string, { over: boolean }>();
  // pi-schema, loaded once when the first plan tool is installed: `{lib}`, or `{error}`
  // when it couldn't be loaded. Every run's start waits for it, so a call never finds it
  // still loading.
  let schema: { lib?: PiSchema; error?: unknown } | undefined;
  let schemaLoading: Promise<void> | undefined;
  function loadValidator() {
    schemaLoading ??= Promise.resolve().then(() => loadSchema())
      .then((lib) => { schema = { lib }; }, (error) => { schema = { error }; });
    return schemaLoading;
  }
  // pi-schema for a call's check. Without it a call fails: Pi would run the tool on its
  // coerced copy of the arguments.
  function validator(): PiSchema {
    if (schema?.lib) return schema.lib;
    const unchecked = "Thalamus did not run this tool call: its arguments can't be checked against the tool's schema";
    if (!schema) throw new Error(`${unchecked} yet, because Pi's schema validator (@earendil-works/pi-schema) is still loading.`);
    const message = (schema.error as { message?: unknown } | null | undefined)?.message;
    const reason = typeof message === "string" ? ` (${message.slice(0, 300)})` : "";
    throw new Error(`${unchecked}, because Pi's schema validator (@earendil-works/pi-schema) could not be loaded from the running Pi${reason}.`);
  }

  function install(tools: PlanTool[]) {
    void loadValidator();
    for (const tool of tools) {
      const definition = JSON.stringify([tool.description ?? "", parameters(tool), tool.reply ?? null, tool.module_id ?? null]);
      if (registered.get(tool.name) === definition) continue;
      registered.set(tool.name, definition);
      const schemaOf = parameters(tool);
      pi.registerTool({
        name: tool.name,
        label: tool.name,
        description: typeof tool.description === "string" ? tool.description : "",
        // The provider's own JSON schema for the tool's input, passed through.
        parameters: schemaOf as ToolDefinition["parameters"],
        prepareArguments: argumentCheck(tool.name, schemaOf, validator) as ToolDefinition["prepareArguments"],
        async execute(toolCallId, params, signal, _onUpdate, ctx) {
          const sessionId = ctx.sessionManager.getSessionId();
          const current = session(sessionId);
          if (!current) throw new Error("thalamus_session_detached");
          const turn = turns.get(sessionId);
          // The module records the call's dispatch under its key, which every reader of
          // the session is served; a call whose reply can't be found goes by its id alone.
          const key = callKey(ctx.sessionManager, sessionId, toolCallId);
          const ids = key === undefined ? { call_id: toolCallId } : { call_id: toolCallId, call_key: key };
          const cancel = () => { void current.connection.cancelTool(ids).catch(onError); };
          if (signal?.aborted) throw new Error("cancelled");
          signal?.addEventListener("abort", cancel, { once: true });
          const wait = { since: Date.now() };
          let calls = waits.get(sessionId);
          if (!calls) {
            calls = new Set();
            waits.set(sessionId, calls);
          }
          calls.add(wait);
          // Whether the module's final answer came: a call that ended without one says
          // nothing about the request after it, which is taken as something waiting.
          let settled = false;
          try {
            // The tool's own reply limit counts only time the module could answer: an
            // outage the call waits through doesn't use it up.
            const until = now() + deadline(tool, params);
            const away = current.connection.outageMs();
            const remainingMs = () => until + (current.connection.outageMs() - away) - now();
            let reply = await current.connection.tool({ ...ids, tool: tool.name, args: params ?? {} },
              TOOL_REQUEST_MS);
            // The call still runs in the module: ask again until it settles or its own limit
            // passes. One that its provider holds (until a person consents, say) has no limit.
            let held = false;
            while (reply?.pending === true) {
              if (signal?.aborted) throw new Error("cancelled");
              held ||= reply.held === true;
              const remaining = held ? Infinity : remainingMs();
              if (remaining <= 0) {
                cancel();
                if (key !== undefined) return piResult(TOOL_OUTCOME_UNKNOWN);
                throw new Error("deadline");
              }
              reply = await current.connection.waitTool(ids, Math.min(TOOL_REQUEST_MS, remaining));
            }
            if (reply && typeof reply === "object") {
              settled = true;
              asks?.toolSettled(sessionId, typeof reply.step_asks === "string" ? reply.step_asks : undefined);
            }
            if (reply?.accepted === false) throw new Error(reply.reason ?? "tool_refused");
            const outcome = reply?.result;
            if (outcome?.outcome === "completed" && reply?.run_over === true && turn) turn.over = true;
            return outcomeResult(outcome, signal?.aborted === true, tool.module_id);
          } catch (error) {
            if (key !== undefined && !settled && !signal?.aborted && toolReplyLost(error)) {
              return piResult(TOOL_OUTCOME_UNKNOWN);
            }
            throw error;
          } finally {
            signal?.removeEventListener("abort", cancel);
            calls.delete(wait);
            if (calls.size === 0 && waits.get(sessionId) === calls) waits.delete(sessionId);
            if (!settled) asks?.toolSettled(sessionId, "tool_answer_unknown");
          }
        },
      });
    }
    pi.setActiveTools(tools.map((tool) => tool.name));
  }

  // Installs the surface from the module's open answer for a session that has just
  // attached, which compose.ts calls once per attach. Pi offers tools registered after
  // session_start from its next run on: `registerTool` refreshes Pi's registry once Pi has
  // bound the extension (Pi 1.5.0 core/extensions/loader.js:235-245,
  // core/agent-session.js:2821,2888-2971), `setActiveTools` takes effect at the next run
  // (agent-session.js:1126-1146), and a run takes the tools active at its start
  // (agent-session.js:1505-1513).
  function attached(id: string) {
    const current = session(id);
    if (!current) return;
    const surface = readSurface({ generation: current.initial?.surface_generation ?? 0,
      tools: Array.isArray(current.initial?.tools) ? current.initial.tools : [],
      system_text: current.initial?.system_text });
    install(surface!.tools);
    current.connection.setToolOrder({ generation: surface!.generation, names: pi.getActiveTools() });
    surfaces.set(id, surface!);
  }

  // An attached session uses only the plan's system text, even when the plan has none.
  // An unreachable module leaves the surface as it was; a pending change then waits.
  pi.on("before_agent_start", async (_event, ctx) => {
    const id = ctx.sessionManager.getSessionId();
    const attached = session(id);
    let surface = surfaces.get(id);
    if (!attached || !surface) return undefined;
    // Never rejects: a pi-schema that couldn't be loaded fails each call instead.
    await loadValidator();
    try {
      const model = ctx.model;
      const body = model && typeof model.provider === "string" && typeof model.id === "string"
        ? { provider: model.provider, model: model.id } : {};
      const raw = await attached.connection.surface(body);
      // Whether this run's first request has anything to ask the module for.
      asks?.runStarted(id!, raw?.run_start);
      onRunCache(id!, raw?.cache);
      onRunLimits(id!, raw?.limits);
      onRunMedia(id!, raw?.media_limits);
      const answered = readSurface(raw);
      if (answered) {
        if (answered.install || answered.generation !== surface.generation
          || JSON.stringify(answered.tools) !== JSON.stringify(surface.tools)) {
          install(answered.tools);
          if (!answered.install) attached.connection.setToolOrder({ generation: answered.generation, names: pi.getActiveTools() });
        }
        surface = answered;
        surfaces.set(id, surface);
      }
    } catch (error) {
      // No answer says nothing about the run's first request: it asks.
      asks?.runStarted(id!, undefined);
      onError(error);
    }
    return { systemPrompt: typeof surface.system_text === "string" ? surface.system_text : "" };
  });

  // Every tool call a model step makes passes this gate: Pi runs each one through its
  // `tool_call` handlers before executing it, and a block stops it whatever later
  // handlers return. A tool outside the session's plan, such as a Pi built-in or another
  // extension's tool someone switched on, is refused. Plan tools are checked again by
  // the module, which runs them under the plan in effect.
  pi.on("tool_call", (event, ctx) => {
    const id = ctx?.sessionManager?.getSessionId?.();
    if (!session(id)) return undefined;
    const offered = surfaces.get(id)?.tools.some((tool) => tool.name === event?.toolName);
    return offered ? undefined : { block: true, reason: "tool_not_selected" };
  });

  // Before each model request, Pi's `context_with_system` handlers see the request's own
  // tool declarations, after every `context` handler. A run uses the surface it started
  // with: if other code changed the offered tools since (another extension's
  // `setActiveTools`, a person's tool switch), the run is stopped before this request and
  // ends `error` with `host_relaunch_failed`. The system text needs no check here: Pi
  // puts the run's own text, from `before_agent_start`, in front of every request after
  // these handlers. An extension loaded after this one can still rewrite the request;
  // the per-call gate above decides which calls run either way.
  pi.on("context_with_system", async (event, ctx) => {
    const id = ctx?.sessionManager?.getSessionId?.();
    const attached = session(id);
    const surface = surfaces.get(id);
    if (!attached || !surface || !Array.isArray(event?.messages)) return undefined;
    // A run whose install the module never answered was stopped at its start (below): its
    // surface may not be the one in effect, so a request it still makes doesn't go out.
    if (surface.install) {
      ctx.ui?.notify?.("Thalamus stopped this run (surface_unconfirmed); nothing was sent to the model.", "error");
      ctx.abort();
      return undefined;
    }
    if (declares(declaredTools(event.messages), surface)) return undefined;
    try {
      await attached.connection.surfaceDiverged({ generation: surface.generation });
    } catch (error) {
      onError(error);
    }
    ctx.ui?.notify?.("Thalamus stopped this run (host_relaunch_failed): its tools changed after it started.", "error");
    ctx.abort();
    return undefined;
  });

  // The run's options are set now and no model request has gone out: read an offered
  // install back and confirm it. A failed one is put back to the surface in effect; a
  // failed required one stops the run before its first request.
  //
  // With no answer from the module, the extension can't tell whether the change is in
  // effect: the report may have been lost before the module saw it, or the answer after
  // it committed. So the run stops before its first request, and the install stays
  // pending: the next run's start asks the module again.
  pi.on("agent_start", async (_event, ctx) => {
    const id = ctx.sessionManager.getSessionId();
    const attached = session(id);
    const surface = surfaces.get(id);
    if (attached) turns.set(id, { over: false });
    if (!attached || !surface?.install) return;
    // Pi keeps surviving tools in their slots and appends newly active ones. The
    // plan's input order can't stand in for Pi's active loadout.
    const names = pi.getActiveTools();
    const verified = installed(pi, ctx, surface, names);
    const report = { generation: surface.generation, verified,
      ...(verified ? { tool_names: names } : { reason: "install_not_verified" }) };
    let answer: ConfirmAnswer | undefined;
    for (let attempt = 1; ; attempt += 1) {
      try {
        answer = await attached.connection.confirmSurface(report);
        break;
      } catch (error) {
        onError(error);
        if (attempt >= CONFIRM_ATTEMPTS) {
          const message = (error as { message?: unknown } | null | undefined)?.message;
          const detail = typeof message === "string" ? message.slice(0, 300) : undefined;
          await attached.connection.stepRefused({ reason: "surface_unconfirmed", detail }).catch(() => {});
          ctx.ui?.notify?.("Thalamus stopped this run (surface_unconfirmed); nothing was sent to the model.", "error");
          ctx.abort();
          return;
        }
        await new Promise((resolve) => setTimeout(resolve, confirmRetryMs));
      }
    }
    surface.install = false;
    if (typeof answer?.abort === "string") {
      ctx.ui?.notify?.(`Thalamus stopped this run (${answer.abort}); nothing was sent to the model.`, "error");
      ctx.abort();
    }
    const effective = readSurface(answer);
    if (effective && (!verified || effective.generation !== surface.generation)) {
      install(effective.tools);
      attached.connection.setToolOrder({ generation: effective.generation, names: pi.getActiveTools() });
      surfaces.set(id, effective);
    } else if (verified) {
      attached.connection.setToolOrder({ generation: surface.generation, names });
    }
  });
  const endTurn = (_event: unknown, ctx: ExtensionContext) => { turns.delete(ctx.sessionManager.getSessionId()); };
  pi.on("agent_end", endTurn);
  pi.on("session_shutdown", endTurn);
  // The system text the session's current run went out with (`before_agent_start`
  // above), for a fork's copy of one of its requests (head/forks.ts): the plan's text, or
  // "" for a plan without one, exactly as the run was forced. Undefined only for a
  // session with no surface, whose runs were not forced at all.
  const systemText = (id: string) => {
    const surface = surfaces.get(id);
    if (!surface) return undefined;
    return typeof surface.system_text === "string" ? surface.system_text : "";
  };
  // `toolWait(id)`: the start in epoch milliseconds of the session's oldest plan tool call
  // that is running in the module, or `null` while none runs.
  const toolWait = (id: string) => {
    const calls = waits.get(id);
    return calls?.size ? { since: Math.min(...[...calls].map((call) => call.since)) } : null;
  };
  return { attached, systemText, runOver: (id: string) => turns.get(id)?.over === true, toolWait };
}
