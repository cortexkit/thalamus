// Asks a model of the person's own OpenCode for a background task (own/tasks.ts).
//
// OpenCode has two ways to ask a model without writing a chat. Its stateless call goes round
// the hooks that sign-in plugins work in, and answers neither the tokens nor an aborted
// request. A question on a session (`session.generate`) uses all of them and stores no text.
// So each conversation gets an empty session of its own, which carries only the model, and
// this plugin puts the whole request into it. The session is removed at the end.
import type { Context, SessionContext } from "../host.ts";
import { activeSignIn } from "./models.ts";
import type { ModelsHost } from "./models.ts";
import { failed } from "./tasks.ts";
import type { Asking, Question, TaskResult } from "./tasks.ts";

export type AskingHost = ModelsHost & Pick<Context, "app"> & { readonly session: Pick<Context["session"], "hook" | "create" | "remove" | "generate" | "list"> };

const TITLE = "CortexKit background work";
// Marks such a session, so that the ones of an app that died are found again.
const MARK = "cortexkit_task";
// Older than any task can run.
const LEFT_MS = 2 * 60 * 60_000;

export async function createAsking(ctx: AskingHost, folder: string, onError: (error: unknown) => void): Promise<Asking & { knows(session: string): boolean }> {
  type Conversation = { session: string; model: string };
  const conversations = new Map<string, Conversation>();
  // The tasks whose request OpenCode builds now, by session.
  const building = new Map<string, { task: Question; limit?: number; built: boolean }>();
  // Every session that this process made for a task. The rest of the plugin leaves them alone.
  const own = new Set<string>();

  const without = ctx.app.version.startsWith("2.6.");
  await ctx.session.hook("generate", (event) => {
    const asked = building.get(event.sessionID);
    if (asked === undefined) return;
    const { task } = asked;
    event.system = [{ type: "text", text: task.system }];
    event.messages = task.messages.map(({ role, text }) => ({ role, content: [{ type: "text", text }] })) as SessionContext["messages"];
    for (const name of Object.keys(event.tools)) delete event.tools[name];
    // Some sign-ins take no limit, and OpenCode has taken it out for them. OpenCode 2.6 gives
    // none for such a request at all, and then a provider's default could cut a long answer.
    const given = event.options.maxTokens ?? (without && task.entry.provider !== "openai" ? Infinity : undefined);
    if (typeof given === "number") {
      asked.limit = Math.min(given, task.max_output_tokens);
      event.options.maxTokens = asked.limit;
    }
    asked.built = true;
  });
  void removeLeft(ctx, folder).catch(onError);

  async function sessionFor({ conversation, chat, entry }: Question): Promise<string> {
    const model = { providerID: entry.provider, id: entry.model, ...(entry.effort === undefined ? {} : { variant: entry.effort }) };
    const key = JSON.stringify(model);
    const known = conversations.get(conversation);
    if (known?.model === key) return known.session;
    if (known !== undefined) await end(conversation);
    // A chat's subagents aren't in the person's list of chats, and neither is this one then. So
    // work that belongs to no chat goes under the folder's newest one.
    const parent = chat ?? await newestChat(ctx, folder).catch(() => undefined);
    const { id } = await ctx.session.create({ title: TITLE, model, metadata: { [MARK]: Date.now() },
      ...(parent === undefined ? { location: { directory: folder } } : { parentID: parent }) } as Parameters<AskingHost["session"]["create"]>[0]);
    own.add(id);
    conversations.set(conversation, { session: id, model: key });
    return id;
  }

  async function end(conversation: string): Promise<void> {
    const known = conversations.get(conversation);
    if (known === undefined) return;
    conversations.delete(conversation);
    await ctx.session.remove({ sessionID: known.session } as Parameters<AskingHost["session"]["remove"]>[0]);
  }

  return {
    async ask(task, signal) {
      const now = await activeSignIn(ctx, task.entry.provider, task.entry.model);
      if (now === undefined || now.names !== task.entry.sign_in.names || now.name !== task.entry.sign_in.name) {
        return failed("model_unavailable_now", "no", "OpenCode has another sign-in or model now.");
      }
      let session: string;
      try {
        session = await sessionFor(task);
      } catch (error) {
        return failed("failed", "no", error);
      }
      // `end` may have come before there was a session to remove.
      if (signal.aborted) {
        await end(task.conversation);
        return failed("ended", "no");
      }
      if (building.has(session)) return failed("failed", "no", "The conversation's last question isn't answered yet.");
      const asked = { task, built: false } as { task: Question; limit?: number; built: boolean };
      building.set(session, asked);
      try {
        const last = task.messages.at(-1)!.text;
        const { text, tokens } = await ctx.session.generate({ sessionID: session, prompt: last } as Parameters<AskingHost["session"]["generate"]>[0], { signal });
        const output = tokens.output + tokens.reasoning;
        return { state: "done", text, cut: asked.limit !== undefined && output >= asked.limit,
          usage: { input: tokens.input, output, cache_read: tokens.cache.read, cache_write: tokens.cache.write } };
      } catch (error) {
        return failure(error, asked.built);
      } finally {
        building.delete(session);
      }
    },
    end,
    knows: (session) => own.has(session),
  };
}

// OpenCode's error of a model request (`AIError` in @opencode/ai) says what went wrong as
// plain data. By then it has sent the request again a few times where that made sense.
type ModelError = { reason?: { _tag?: unknown; retryAfterMs?: unknown; delivery?: unknown; http?: { status?: unknown } } };

function failure(error: unknown, built: boolean): TaskResult {
  // The model was refused before there was a request, for example because it is gone.
  if (!built) return failed("model_unavailable_now", "no", error);
  const { _tag: kind, retryAfterMs, delivery, http } = (error as ModelError | null)?.reason ?? {};
  switch (kind) {
    case "RateLimit":
    case "QuotaExceeded":
      return failed("limit", "no", error, typeof retryAfterMs === "number" ? retryAfterMs : undefined);
    case "Authentication":
      return failed("sign_in", "no", error);
    case "ContextOverflow":
    case "PayloadTooLarge":
      return failed("too_long", "no", error);
    case "ContentFilter":
      return failed("content_refused", "maybe", error);
    case "InvalidRequest":
    case "InvalidReasoning":
    case "MediaLimit":
    case "Unsupported":
    case "ProviderConfiguration":
      return failed("refused", "no", error);
    case "Network":
      return failed("offline", delivery === "not-sent" ? "no" : "maybe", error);
    case "Provider":
      return http?.status === 503 || http?.status === 529 ? failed("overloaded", "no", error) : failed("failed", "maybe", error);
    default:
      return failed("failed", "maybe", error);
  }
}

async function newestChat(ctx: AskingHost, folder: string): Promise<string | undefined> {
  const { data } = await ctx.session.list({ directory: folder, parentID: null, archived: false, order: "desc", limit: 5 } as Parameters<AskingHost["session"]["list"]>[0]);
  return data.find(({ metadata }) => metadata?.[MARK] === undefined)?.id;
}

// Removes the empty sessions of an OpenCode that died in the middle of a task.
async function removeLeft(ctx: AskingHost, folder: string): Promise<void> {
  const { data } = await ctx.session.list({ directory: folder, search: TITLE } as Parameters<AskingHost["session"]["list"]>[0]);
  for (const { id, metadata } of data) {
    const since = metadata?.[MARK];
    if (typeof since === "number" && Date.now() - since > LEFT_MS) await ctx.session.remove({ sessionID: id } as Parameters<AskingHost["session"]["remove"]>[0]);
  }
}
