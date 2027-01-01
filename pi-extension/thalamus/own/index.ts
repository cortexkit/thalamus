// CortexKit in a person's own Pi. Pi processes started for agents load ../loader/index.ts.
//
// Pi runs this function once for each chat that it opens, and again after `/reload`. What may
// fail here never stops Pi: without CortexKit the person's Pi works as if this extension
// weren't there.
import { homedir } from "node:os";
import { join } from "node:path";
import { pathToFileURL } from "node:url";
import { readPiPackage, versionRefusal } from "../head/bootstrap.ts";
import type { PiHelpers } from "../head/step.ts";
import type { AnyHook, ExtensionAPI, ExtensionContext, ToolDefinition } from "../host.ts";
import { createAsking } from "./asking.ts";
import { createOwnChats, stopped } from "./chat.ts";
import type { OwnOptions } from "./chat.ts";
import { createLink } from "./link.ts";
import type { Dial } from "./link.ts";
import { liveDial, reportOldPlugin } from "./live-service.ts";
import { createLog } from "./log.ts";
import type { Log } from "./log.ts";
import { listModels } from "./models.ts";
import { notices, type Notice } from "./notices.ts";
import { dataFolder, keptTools, managedProcess, viewsFolder } from "./place.ts";
import { createSavedViews } from "./saved.ts";
import { storeOf } from "./store.ts";
import { createTasks } from "./tasks.ts";
import type { Task } from "./tasks.ts";
import { outdatedParts } from "./status.ts";
import { createOwnTools } from "./tools.ts";
import type { OwnToolsOptions } from "./tools.ts";
import { VERSION } from "./version.ts";
import { createPiWindow } from "./window.ts";

// A command of each extension that this one takes the place of. Beside one of them there would
// be two programs that rewrite a chat's history, so then this one leaves everything alone. An
// old one that leaves its work to this one says so with its package's name in this set, for as
// long as it is loaded.
const ASIDE = Symbol.for("cortexkit.steps-aside/v1");
const REPLACED: Readonly<Record<string, string>> = Object.freeze({ "aft-status": "@cortexkit/aft-pi", "ctx-status": "@cortexkit/pi-magic-context" });
// How long a Pi that closes waits to say so. The module sees the connection end in any case.
const CLOSE_MS = 1_000;
// What Pi's compaction keeps free when the settings don't say (its DEFAULT_COMPACTION_SETTINGS).
const RESERVE = 16_384;

// What is needed of the Pi that runs, from its own package.
export type RunningPi = {
  version: string; agentDir: string;
  // Pi's own tools for `folder`, made as Pi makes them from its settings.
  tools?: (folder: string, settings: PiSettings) => Record<string, ToolDefinition>;
} & Pick<PiHelpers, "toMessages">;
type PiSettings = ReturnType<ExtensionAPI["getSettings"]>;

export type OwnParts = {
  dial: (folder: string) => Dial;
  env?: NodeJS.ProcessEnv;
  pi?: () => Promise<RunningPi>;
  loadSchema?: OwnToolsOptions["loadSchema"];
  waits?: OwnOptions["waits"];
  log?: Log;
};

async function runningPi(): Promise<RunningPi> {
  const host = await readPiPackage();
  const refusal = versionRefusal(host.version);
  if (refusal !== undefined) throw Object.assign(new Error(refusal), { code: "pi_version_unsupported" });
  const pi = await import(pathToFileURL(host.entry).href);
  return { version: host.version, agentDir: pi.getAgentDir(), toMessages: pi.sessionEntryToContextMessages, tools: (folder, settings) => pisTools(pi, folder, settings) };
}

type ToolMakers = Partial<Record<`create${"Read" | "Bash" | "Edit" | "Write" | "Grep"}ToolDefinition`, (folder: string, options?: object) => ToolDefinition>>;

// The names are those that one of our tools can stand in for (./tools.ts). A Pi that doesn't
// export one of them keeps ours, which then says that CortexKit isn't running.
export function pisTools(pi: ToolMakers, folder: string, settings: PiSettings): Record<string, ToolDefinition> {
  const { shellPath, shellCommandPrefix, images } = settings as { shellPath?: string; shellCommandPrefix?: string; images?: { autoResize?: boolean } };
  const shell = /^~[/\\]/.test(shellPath ?? "") ? join(homedir(), shellPath!.slice(2)) : shellPath;
  const made = {
    read: pi.createReadToolDefinition?.(folder, { autoResizeImages: images?.autoResize ?? true }),
    bash: pi.createBashToolDefinition?.(folder, { commandPrefix: shellCommandPrefix, shellPath: shell }),
    edit: pi.createEditToolDefinition?.(folder), write: pi.createWriteToolDefinition?.(folder), grep: pi.createGrepToolDefinition?.(folder),
  };
  return Object.fromEntries(Object.entries(made).filter((entry): entry is [string, ToolDefinition] => entry[1] !== undefined));
}

export function setupOwn(pi: ExtensionAPI, { dial, env = process.env, pi: running = runningPi, loadSchema, waits, log = () => {} }: OwnParts): void {
  if (managedProcess(env)) return;
  const onError = (error: unknown) => log("a request went on without CortexKit", error);
  const window = createPiWindow(pi, () => managedProcess(env));
  let own: Awaited<ReturnType<typeof begin>>;

  async function begin(ctx: ExtensionContext) {
    const check = env.CORTEXKIT_OWN_CHECK;
    const say = (message: string) => { if (ctx.hasUI && ctx.mode === "tui") ctx.ui.notify(message, "info"); };
    const aside = (globalThis as Record<symbol, unknown>)[ASIDE];
    const old = pi.getCommands().filter(({ name }) => !window.registered || name !== "ctx-status")
      .map(({ name }) => REPLACED[name]).find((name) => name !== undefined && !(aside instanceof Set && aside.has(name)));
    if (old !== undefined) {
      reportOldPlugin(check, old);
      say(`An old CortexKit extension (${old}) is still in your Pi settings, so the new one does nothing here. Remove or update the old one, then restart Pi.`);
      return undefined;
    }
    if (!check) window.register();
    let host: RunningPi;
    try {
      host = await running();
    } catch (error) {
      onError(error);
      if ((error as { code?: unknown }).code === "pi_version_unsupported") say((error as Error).message);
      return undefined;
    }
    const manager = ctx.sessionManager;
    const notice = notices(pi, manager);
    const session = manager.getSessionId();
    const store = storeOf(host.agentDir, manager.getSessionDir());
    const data = dataFolder(env);
    const reserve = () => {
      const compaction = pi.getSettings().compaction as { enabled?: boolean; reserveTokens?: unknown } | undefined;
      if (compaction?.enabled === false) return undefined;
      return typeof compaction?.reserveTokens === "number" ? compaction.reserveTokens : RESERVE;
    };
    const link = createLink({
      dial: dial(ctx.cwd),
      attach: () => {
        // The managed extension can have been loaded after this one.
        if (managedProcess(env)) throw Object.assign(new Error("This Pi belongs to a Fonso."), { code: "personal_app_unsupported" });
        const app = { harness: "pi", version: host.version, pid: process.pid, uptime_ms: Math.floor(process.uptime() * 1000) };
        return { format: 1, app, plugin: VERSION, folder: ctx.cwd, store, ...(check ? { check } : {}) };
      },
      // A chat without a file lives only in this process, so nobody can look after its history.
      chat: () => {
        const file = manager.getSessionFile();
        const parent = manager.getHeader()?.parentSession;
        return { ...(file === undefined ? {} : { file }), ...(parent === undefined ? {} : { parent_file: parent }), compacts: reserve() !== undefined };
      },
      say,
      asked: async (method, params) => {
        if (method === "chat_changed") chats.changed((params as { session_id: string }).session_id);
        else if (method === "notice") return notice.accept(params as Notice);
        else if (method === "models") return listModels(ctx.modelRegistry, pi.getSettings());
        else if (method === "task") return tasks.run(params as Task);
        else if (method === "task_ended") await tasks.end((params as Pick<Task, "conversation">).conversation);
        else throw new Error(`this version of the extension doesn't know ${method}`);
        return {};
      },
    });
    if (check) {
      try { await link.call("/own/tools", {}, 10_000); }
      finally { await link.stop(); }
      return undefined;
    }
    const tasks = createTasks(createAsking(ctx.modelRegistry), { onError });
    const chats = createOwnChats({
      call: link.call, open: link.open, saved: createSavedViews(await viewsFolder(data, "pi", store.sessions)),
      helpers: async () => ({ toMessages: host.toMessages }), effort: () => pi.getThinkingLevel(),
      reserve,
      ...(waits ? { waits } : {}), onError,
    });
    const begun = manager.getBranch().some((entry) => entry.type === "message" && entry.message.role === "user");
    const tools = createOwnTools({
      call: link.call, kept: await keptTools(data, "pi", ctx.cwd), settled: chats.toolSettled, onError,
      pis: () => host.tools?.(ctx.cwd, pi.getSettings()) ?? {},
      away: (chat) => {
        chats.left(chat);
        offer();
      },
      incomplete: () => say("Some of CortexKit's tools are missing until you restart Pi, because CortexKit wasn't ready in time."),
      outdated: (parts) => say(outdatedParts(parts, "Pi")),
      ...(loadSchema ? { loadSchema } : {}),
    });
    // Pi keeps a tool of its own switched off when another one takes its place, for example
    // `grep`. A chat that has begun keeps the tools that it has.
    const offered = await tools.start(pi).catch((error): string[] => { onError(error); return []; });
    const active = pi.getActiveTools();
    const off = begun ? [] : offered.filter((name) => !active.includes(name));
    if (off.length > 0) pi.setActiveTools([...active, ...off]);
    const offer = () => {
      try { tools.offer(pi, chats.runs(session)); } catch (error) { onError(error); }
    };
    return { session, chats, link, tasks, notice, offer, filed: () => manager.getSessionFile() !== undefined };
  }

  pi.on("session_start", async (_event, ctx) => {
    own = await begin(ctx).catch((error) => { onError(error); return undefined; });
    window.start(ctx, own?.link);
  });
  pi.on("session_shutdown", async () => {
    window.stop();
    const ending = own;
    own = undefined;
    ending?.notice.close();
    await ending?.tasks.stop();
    await ending?.link.closed(ending.session, CLOSE_MS);
    await ending?.link.stop();
  });
  pi.on("before_agent_start", async (event) => {
    if (!own) return undefined;
    const systemPrompt = await own.chats.guided(own.session, event.systemPrompt);
    own.offer();
    return systemPrompt === event.systemPrompt ? undefined : { systemPrompt };
  });
  pi.on("context", async (event, ctx) => {
    if (!own?.filed()) return undefined;
    try {
      const messages = await own.chats.context(event, ctx);
      own.offer();
      return messages && { messages };
    } catch (error) {
      onError(error);
      return stopped(ctx, error);
    }
  });
  pi.on("message_end", async (event) => {
    const message = await own?.chats.cleaned(own.session, event.message).catch((error) => { onError(error); return undefined; });
    return message && { message };
  });
  // A message for the running turn goes in after the tools that run now, so one that only waits
  // is asked to end. A follow-up comes after the turn anyway.
  pi.on("input", ({ source, streamingBehavior }) => {
    if (streamingBehavior !== "steer" || source === "extension" || !own?.filed()) return;
    void own.link.request("personal.changed", { session_id: own.session, person_wrote: true }, CLOSE_MS).catch(onError);
  });
  // The person went to another place in the chat's tree.
  pi.on("session_tree", () => { if (own) own.chats.changed(own.session); });
  pi.on("agent_end", () => {
    if (!own?.filed()) return;
    own.notice.settled();
    void own.link.request("personal.changed", { session_id: own.session, turn_ended: true }, CLOSE_MS).catch(onError);
  });
  for (const name of ["turn_end", "agent_before_settle"]) {
    (pi.on as AnyHook)(name, (event, ctx) => own?.chats.boundary(event as { entries?: [] }, ctx.sessionManager));
  }
  pi.on("session_before_compact", async (event, ctx) => {
    if (!own?.filed()) return undefined;
    const compaction = await own.chats.compaction(ctx.sessionManager, event.preparation.tokensBefore).catch((error) => { onError(error); return undefined; });
    return compaction && { compaction };
  });
}

export default (pi: ExtensionAPI) => setupOwn(pi, { dial: (folder) => liveDial("pi", folder), log: createLog(dataFolder(), "pi") });
