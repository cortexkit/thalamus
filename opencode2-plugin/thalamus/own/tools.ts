// CortexKit's tools in a person's own OpenCode: Agent Foundational Toolkit' and Magic Context's, beside
// OpenCode's own and in the place of some.
//
// OpenCode has one set of tools for a folder, and a change of it makes every chat there pay
// for a new prompt cache. So the set is fixed when the plugin starts. It comes from the last
// answer of the module, kept on disk, which also makes it independent of whether CortexKit
// runs at that moment. A newer answer replaces the file and counts from the next start.
//
// A person must be able to work without CortexKit. So a chat that finds it stopped gets
// OpenCode's own tools until it answers again, which is worth a new prompt cache.
import type { Registration } from "@opencode/plugin/promise/registration";
import type { Context, ToolContext, ToolEditor } from "../host.ts";
import { deadline, inputSchema, outcomeResult, TOOL_OUTCOME_UNKNOWN, toolResult } from "../tools.ts";
import { describedHere, namedHere } from "./names.ts";
import type { QuestionedCall, Questions } from "./questions.ts";
import { harmless, NOTHING_CHANGED, runCall } from "./running.ts";
import type { OwnCall, OwnTool } from "./wire.ts";

// OpenCode's own name for each kind of tool that one of ours can stand in for.
const STANDS_IN: Readonly<Record<string, string>> = Object.freeze({
  read: "read", write: "write", edit: "edit", patch: "patch", shell: "shell", grep: "grep", glob: "glob",
});
// The tools that look through files the model didn't name one by one.
const SEARCHES: ReadonlySet<string> = new Set(["grep", "glob", "search", "outline", "zoom", "callgraph", "inspect", "conflicts", "ast_search", "ast_replace"]);
// How long asking for the tools may take. Only a start without a kept set waits for it.
const TOOLS_MS = 10_000;

// OpenCode's own tool that one of ours takes the place of stays registered under its name with
// this in front. No request offers it so (`offer`).
const APPS = "opencode_";

const AWAY = "CortexKit isn't running, so nothing was done. From the next step on you have OpenCode's own tools: call the one you need, with the input that it asks for.";

const failure = (code: string, message = code) => Object.assign(new Error(message), { code });

// Where the tools of this folder are kept between two starts.
export type KeptTools = { read(): Promise<OwnTool[] | undefined>; write(tools: readonly OwnTool[]): Promise<void> };

export type OwnToolsOptions = {
  call: OwnCall;
  kept: KeptTools;
  questions: Questions;
  // A call settled, and its answer said what waits for the next request, if anything.
  settled?: (session: string, waits: string | undefined, call: string) => void;
  // A call waited in vain for a CortexKit that isn't running.
  away?: (session: string) => void;
  // This process has fewer tools than it should have, until it is started again.
  incomplete?: () => void;
  // These parts of CortexKit are too old for a person's own app.
  outdated?: (parts: readonly string[]) => void;
  now?: () => number;
  onError?: (error: unknown) => void;
};

type Added = Parameters<ToolEditor["add"]>[0];

export function createOwnTools({ call, kept, questions, settled = () => {}, away = () => {}, incomplete = () => {}, outdated = () => {}, now = () => performance.now(), onError = () => {} }: OwnToolsOptions) {
  // The tools that only one kind of chat has, by the names that OpenCode knows them by.
  let lacks = { chat: [] as string[], subagent: [] as string[] };
  // Every name under which one of our tools is offered.
  const ours = new Set<string>();

  // Offers the tools in this folder. Calling what it returns removes them again. It starts with
  // the tools that the folder had last time, because OpenCode waits for its plugins. When the
  // module then names others, those take their place, so that they fit what the model reads about
  // them: a part of CortexKit can have been updated or switched off since.
  async function start(ctx: { readonly tool: Pick<Context["tool"], "transform"> }): Promise<Registration | undefined> {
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
    let current = await register(ctx, tools);
    let taken = false;
    if (known !== undefined) void asked.then(async (now) => {
      if (taken || !whole || JSON.stringify(now) === JSON.stringify(known)) return;
      await current?.dispose();
      current = await register(ctx, now);
      if (taken) await current?.dispose();
    }, () => {}).catch(onError);
    return { dispose: async () => {
      taken = true;
      await current?.dispose();
    } };
  }

  async function register(ctx: Parameters<typeof start>[0], tools: readonly OwnTool[]): Promise<Registration | undefined> {
    lacks = { chat: [], subagent: [] };
    ours.clear();
    if (tools.length === 0) return undefined;
    for (const { name, stands_in, only } of tools) {
      const known = stands_in === undefined ? name : STANDS_IN[stands_in];
      if (known === undefined || only === undefined) continue;
      lacks[only === "chat" ? "subagent" : "chat"].push(known);
    }
    return ctx.tool.transform((editor) => {
      for (const tool of tools) {
        const name = tool.stands_in === undefined ? tool.name : STANDS_IN[tool.stands_in];
        // A newer module may name a kind that this version doesn't know. OpenCode's own tool
        // then stays, and ours isn't offered twice under another name.
        if (name === undefined) continue;
        // The permission that OpenCode's own tool is filed under decides whether an agent is
        // offered the tool at all: an agent that may not edit sees neither `edit` nor `write`.
        const apps = editor.get(name);
        const permission = apps?.options?.permission;
        ours.add(name);
        if (apps !== undefined) {
          const { id: _, ...own } = apps;
          editor.add({ ...own, name: APPS + name, options: { ...own.options, codemode: false, permission: permission ?? name } } as Added);
        }
        editor.remove(name);
        editor.add({
          name,
          description: namedHere(tool.description ?? ""),
          input: describedHere(inputSchema(tool)) as Added["input"],
          options: { codemode: false, ...(permission === undefined ? {} : { permission }) },
          execute: (input: unknown, context: ToolContext) => execute(tool, input, context),
        });
      }
    });
  }

  async function execute(tool: OwnTool, input: unknown, context: ToolContext) {
    const { sessionID, messageID, id } = context;
    const place: QuestionedCall = { sessionID, messageID, id, ...(context.agent ? { agent: context.agent } : {}) };
    // A call without an answer may have left something waiting that nobody told about.
    let waits: string | undefined = "tool_answer_unknown";
    try {
      const reading = SEARCHES.has(tool.name) ? await questions.reading(place) : undefined;
      const { reply, refused } = await runCall({
        // A model can use a call id again in a later step, so the key names the message too.
        call, key: { session_id: sessionID, call_id: id, call_key: `${messageID}/${id}` }, tool: tool.name, args: input ?? {}, ...(reading === undefined ? {} : { reading }),
        limitMs: deadline(tool, input), signal: context.signal, now, onError,
        ask: (question) => questions.ask(question, place),
        withdraw: (question) => void questions.withdraw(question, place).catch(onError),
      });
      if (typeof reply === "object") waits = typeof reply.step_asks === "string" ? reply.step_asks : undefined;
      if (refused !== undefined) throw refused.error;
      if (reply === "away") {
        away(sessionID);
        throw failure("cortexkit_away", AWAY);
      }
      if (harmless(reply)) throw failure("cortexkit_no_answer", NOTHING_CHANGED);
      if (reply === "unknown") return toolResult(TOOL_OUTCOME_UNKNOWN);
      if (reply.accepted === false) throw failure(reply.reason ?? "tool_refused");
      return outcomeResult(reply.result, false);
    } finally {
      settled(sessionID, waits, id);
    }
  }

  // Leaves in a request the tools that its chat can use now: ours, or OpenCode's own ones while
  // CortexKit isn't `running`. OpenCode offers one set to every chat of the folder. A definition
  // that a hook moves to another name still runs its own tool.
  function offer(offered: Record<string, unknown>, kind: "chat" | "subagent", running: boolean): void {
    for (const name of ours) {
      const apps = offered[APPS + name];
      delete offered[APPS + name];
      // OpenCode leaves a tool out that the agent may not use or the model doesn't take.
      if (running || !(name in offered)) continue;
      if (apps === undefined) delete offered[name];
      else offered[name] = apps;
    }
    if (running) for (const name of lacks[kind]) delete offered[name];
  }
  // Whether the two kinds differ at all.
  const differ = () => lacks.chat.length + lacks.subagent.length > 0;

  return { start, offer, differ };
}
