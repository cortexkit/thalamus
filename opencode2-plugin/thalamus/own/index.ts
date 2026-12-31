// CortexKit in a person's own OpenCode. Servers started for agents load ../loader/index.ts.
//
// OpenCode sets this up once for each project folder that it opens, and waits for it. What
// may fail here therefore never fails the setup: without CortexKit the person's OpenCode
// works as if this plugin weren't there.
import type { Context, PluginDefinition } from "../host.ts";
import { besideOld, standsAside, WORDS } from "./beside.ts";
import type { Beside, Words } from "./beside.ts";
import { createAsking } from "./asking.ts";
import { createOwnChats } from "./chat.ts";
import { createLink } from "./link.ts";
import type { Dial } from "./link.ts";
import { liveDial, reportOldPlugin } from "./live-service.ts";
import { createLog } from "./log.ts";
import type { Log } from "./log.ts";
import { listModels } from "./models.ts";
import { notice, type Notice } from "./notices.ts";
import { dataFolder, keptTools, managedProcess, viewsFolder } from "./place.ts";
import { createQuestions } from "./questions.ts";
import { createSavedViews } from "./saved.ts";
import { compactsByItself, storeOf } from "./store.ts";
import type { Store } from "./store.ts";
import { createTasks } from "./tasks.ts";
import type { Task } from "./tasks.ts";
import { outdatedParts } from "./status.ts";
import { createOwnTools } from "./tools.ts";
import { VERSION } from "./version.ts";

type Host = Pick<Context, "app" | "location" | "plugin" | "event" | "agent" | "permission" | "tool" | "model" | "provider" | "integration" | "rpc"> & {
  readonly session: Pick<Context["session"], "hook" | "context" | "compact" | "get" | "create" | "remove" | "generate" | "list" | "synthetic">;
};

export type OwnParts = {
  dial: (folder: string) => Dial;
  env?: NodeJS.ProcessEnv;
  log?: Log;
};

export async function setupOwn(ctx: Host, { dial, env = process.env, log = () => {} }: OwnParts): Promise<(() => Promise<void>) | undefined> {
  if (managedProcess(env)) return undefined;
  const store = storeOf(ctx.app.channel, env);
  if (store === undefined) return undefined;
  const folder = ctx.location.directory;
  const check = env.CORTEXKIT_OWN_CHECK;
  const data = dataFolder(env);
  const onError = (error: unknown) => log("a request went on without CortexKit", error);
  const hints = new Set<string>();
  const say = (message: string) => { hints.add(message); };

  // The chat whose call runs this one, if it is a subagent's. That never changes.
  const parents = new Map<string, Promise<string | undefined>>();
  const parentOf = (session: string) => {
    let parent = parents.get(session);
    if (parent === undefined) {
      parent = ctx.session.get({ sessionID: session } as Parameters<Host["session"]["get"]>[0]).then((known) => known?.parentID || undefined);
      parents.set(session, parent);
      parent.catch(() => parents.delete(session));
    }
    return parent.catch((error) => { onError(error); return undefined; });
  };

  const compacts = remembered(60_000, () => compactsByItself(folder, store, env));
  const link = createLink({
    dial: dial(folder),
    attach: () => {
      // The managed plugin can have been loaded after this one.
      if (managedProcess(env)) throw Object.assign(new Error("This OpenCode belongs to a Fonso."), { code: "personal_app_unsupported" });
      return { ...introduction(ctx, store, folder), ...(check ? { check } : {}) };
    },
    chat: async (session) => {
      const parent = await parentOf(session);
      const alone = await compacts().catch((error) => { onError(error); return undefined; });
      return { ...(parent === undefined ? {} : { parent }), ...(alone === undefined ? {} : { compacts: alone }) };
    },
    say,
    asked: async (method, params) => {
      if (method === "chat_changed") chats.changed((params as { session_id: string }).session_id);
      else if (method === "notice") return notice(ctx.session, params as Notice);
      else if (method === "models") return listModels(ctx);
      else if (method === "task") return tasks.run(params as Task);
      else if (method === "task_ended") await tasks.end((params as Pick<Task, "conversation">).conversation);
      else throw new Error(`this version of the plugin doesn't know ${method}`);
      return {};
    },
  });
  if (check) {
    // The plugin registry describes other plugins only once setup has returned.
    setImmediate(() => void (async () => {
      const old = await besideOld(ctx, folder, store, env);
      if (old) reportOldPlugin(check, old.plugin);
      else await link.call("/own/tools", {}, 10_000);
    })().catch(onError).finally(link.stop));
    return link.stop;
  }
  const chats = createOwnChats({
    call: link.call, saved: createSavedViews(await viewsFolder(data, "opencode2", store.database)), onError,
    limits: modelLimits(ctx), compacts,
  });
  const questions = createQuestions(ctx);
  const tools = createOwnTools({ call: link.call, kept: await keptTools(data, "opencode2", folder), questions, settled: chats.toolSettled, away: chats.left, onError,
    incomplete: () => say("Some of CortexKit's tools are missing until you restart OpenCode, because CortexKit wasn't ready in time."),
    outdated: (parts) => say(outdatedParts(parts, "OpenCode")) });
  const asking = await createAsking(ctx, folder, onError);
  const tasks = createTasks(asking, { onError });
  // Without the hook a general "allow" would answer a question that has to reach the person
  // (questions.ts), so then no tool is offered.
  const offer = async () => {
    await ctx.permission.hook("evaluate", (event) => questions.evaluate(event));
    return tools.start(ctx);
  };
  let offered = await offer().catch((error) => { onError(error); return undefined; });

  // Whether one of the replaced plugins runs here, too. It is looked up at the first request,
  // when OpenCode has set all plugins up.
  let beside: Promise<Beside | undefined> | undefined;
  const alone = async () => (await (beside ??= besideOld(ctx, folder, store, env).then(async (old) => {
    if (old === undefined) return undefined;
    log(standsAside(old));
    const taken = offered;
    offered = undefined;
    await taken?.dispose();
    return old;
  }).catch((error) => { onError(error); return undefined; }))) === undefined;
  try {
    await ctx.rpc.register(WORDS, { words: async (): Promise<Words> => {
      const old = await (beside ?? besideOld(ctx, folder, store, env));
      return { ...(old === undefined ? {} : { off: standsAside(old) }), hints: [...hints] };
    } });
  } catch (error) { onError(error); }

  await ctx.session.hook("context", async (event) => {
    if (!await alone()) return;
    const kind = tools.differ() && await parentOf(event.sessionID) !== undefined ? "subagent" : "chat";
    try { await chats.context(ctx, event); }
    finally { tools.offer(event.tools, kind, chats.runs(event.sessionID)); }
  });
  // A summary that a model writes goes out with the chat's tools, for the prompt cache's sake.
  await ctx.session.hook("compaction", async (event) => {
    if (!await alone()) return;
    const kind = tools.differ() && await parentOf(event.sessionID) !== undefined ? "subagent" : "chat";
    tools.offer(event.tools, kind, chats.runs(event.sessionID));
    await chats.compaction(ctx, event);
  });
  // A message for the running turn goes in after the tools that run now, so one that only waits
  // is asked to end. A queued one comes after the turn anyway.
  await ctx.session.hook("prompt", ({ sessionID, delivery }) => {
    if (delivery !== "steer" || !chats.knows(sessionID)) return;
    void link.request("personal.changed", { session_id: sessionID, person_wrote: true }, 10_000).catch(onError);
  });

  const reading = new AbortController();
  void follow(ctx, reading.signal, async (session, change) => {
    if (asking.knows(session)) return;
    if ("deleted" in change) {
      parents.delete(session);
      await chats.forget(session);
    }
    // The module cuts what it knows of the chat, so the next request has to ask.
    else if ("undone_to" in change) chats.changed(session);
    // Only requests open a chat with the module, and one without any has nothing to tell.
    else if (!chats.knows(session)) return;
    else void chats.turnEnded(ctx, session).catch(onError);
    await link.request("personal.changed", { session_id: session, ...change }, 10_000);
  }, onError);

  return async () => {
    reading.abort();
    await tasks.stop();
    await link.stop();
  };
}

export default {
  id: "cortexkit.thalamus-own",
  setup: (ctx) => setupOwn(ctx, { dial: (folder) => liveDial("opencode2", folder), log: createLog(dataFolder(), "opencode2") }),
} satisfies PluginDefinition;

function introduction(ctx: Host, store: Store, folder: string) {
  return { format: 1, app: { harness: "opencode2", version: ctx.app.version, channel: ctx.app.channel }, plugin: VERSION, folder, store };
}

// Answers `ask`'s last answer again for `ms`. A failure isn't kept.
function remembered<T>(ms: number, ask: () => Promise<T>): () => Promise<T> {
  let last: { answer: Promise<T>; until: number } | undefined;
  return () => {
    if (last === undefined || Date.now() >= last.until) {
      const asked = { answer: ask(), until: Date.now() + ms };
      asked.answer.catch(() => { asked.until = 0; });
      last = asked;
    }
    return last.answer;
  };
}

// Reads a model's limits from OpenCode's list. It is read again after a minute, because the
// person can add a model at any time.
function modelLimits(ctx: Pick<Host, "model">) {
  const list = remembered(60_000, async () => (await ctx.model.list()).data);
  return async (model: { providerID: string; id: string } | undefined) => {
    if (model === undefined) return undefined;
    const { context, output } = (await list()).find(({ providerID, id }) => providerID === model.providerID && id === model.id)?.limit ?? {};
    return typeof context === "number" && context > 0 && typeof output === "number" ? { context, output } : undefined;
  };
}

type Change = { deleted: true } | { undone_to: string } | { turn_ended: true };

// Hears of the chats that OpenCode deletes or cuts back, and of finished turns. The module
// would find all of it by itself later, by comparing its own list with OpenCode's store.
async function follow(ctx: Pick<Host, "event">, signal: AbortSignal, changed: (session: string, change: Change) => Promise<void>, onError: (error: unknown) => void) {
  const types = ["session.deleted", "session.revert.committed", "session.execution.succeeded", "session.execution.failed", "session.execution.interrupted"] as const;
  while (!signal.aborted) {
    try {
      for await (const event of ctx.event.subscribe({ types, signal })) {
        const change: Change = event.type === "session.deleted" ? { deleted: true }
          : event.type === "session.revert.committed" ? { undone_to: event.data.to } : { turn_ended: true };
        await changed(event.data.sessionID, change).catch(onError);
      }
    } catch (error) {
      if (!signal.aborted) onError(error);
    }
    if (!signal.aborted) await new Promise((resolve) => setTimeout(resolve, 1_000));
  }
}
