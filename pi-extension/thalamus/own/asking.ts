// Asks a model of the person's own Pi for a background task (own/tasks.ts), straight through
// Pi's model registry. No chat is written, and the person's running turn goes on beside it.
import type { AssistantMessage } from "../host.ts";
import { signInOf, usable } from "./models.ts";
import type { Registry } from "./models.ts";
import { failed } from "./tasks.ts";
import type { Asking, Question, Said, TaskResult } from "./tasks.ts";

type Request = Parameters<Registry["streamSimple"]>[1];
type Options = NonNullable<Parameters<Registry["streamSimple"]>[2]>;

const NOTHING = { input: 0, output: 0, cacheRead: 0, cacheWrite: 0, totalTokens: 0, cost: { input: 0, output: 0, cacheRead: 0, cacheWrite: 0, total: 0 } };

export function createAsking(registry: Registry): Asking {
  // The models' replies of a conversation as Pi got them. The next round sends them back
  // unchanged, with their thinking, so that the provider finds its cached prefix again.
  const replies = new Map<string, Map<string, AssistantMessage>>();

  return {
    async ask(task: Question, signal: AbortSignal): Promise<TaskResult> {
      const { entry } = task;
      const model = (await usable(registry)).find(({ provider, id }) => provider === entry.provider && id === entry.model);
      const now = model && signInOf(registry, model);
      if (model === undefined || now === undefined || now.names !== entry.sign_in.names || now.name !== entry.sign_in.name) {
        return failed("model_unavailable_now", "no", "Pi has another sign-in or model now.");
      }
      if (signal.aborted) return failed("ended", "no");
      const known = replies.get(task.conversation) ?? new Map<string, AssistantMessage>();
      replies.set(task.conversation, known);
      const said = ({ role, text }: Said) => role === "user" ? { role, content: [{ type: "text" as const, text }], timestamp: Date.now() }
        : known.get(text) ?? { role, content: [{ type: "text" as const, text }], api: model.api, provider: model.provider, model: model.id,
          usage: NOTHING, stopReason: "stop" as const, timestamp: Date.now() };
      let answered: { status: number; headers: Record<string, string> } | undefined;
      const limit = Math.min(model.maxTokens, task.max_output_tokens);
      const message = await registry.streamSimple(model, { systemPrompt: task.system, messages: task.messages.map(said) } as Request, {
        maxTokens: limit, signal, sessionId: `cortexkit-${task.conversation}`,
        ...(entry.effort === undefined || entry.effort === "off" ? {} : { reasoning: entry.effort as Options["reasoning"] }),
        onResponse: (response) => { answered = response; },
      }).result();
      if (message.stopReason === "error" || message.stopReason === "aborted") return failure(message.errorMessage ?? "Pi got no answer.", answered);
      const text = message.content.flatMap((part) => part.type === "text" ? [part.text] : []).join("");
      known.set(text, message);
      const { input, output, cacheRead, cacheWrite } = message.usage;
      return { state: "done", text, cut: message.stopReason === "length", usage: { input, output, cache_read: cacheRead, cache_write: cacheWrite } };
    },
    async end(conversation: string): Promise<void> { replies.delete(conversation); },
  };
}

// Pi says only in words what went wrong. The provider's HTTP status, where there was one,
// tells the cases apart that matter: a refused request ran no model.
function failure(message: string, answered: { status: number; headers: Record<string, string> } | undefined): TaskResult {
  if (answered === undefined) return failed("failed", "maybe", message);
  const { status, headers } = answered;
  if (status === 401 || status === 403) return failed("sign_in", "no", message);
  if (status === 429) return failed("limit", "no", message, retryAfter(headers));
  if (status === 413) return failed("too_long", "no", message);
  if (status === 503 || status === 529) return failed("overloaded", "no", message, retryAfter(headers));
  if (status >= 400 && status < 500) return failed(TOO_LONG.test(message) ? "too_long" : "refused", "no", message);
  return failed("failed", "maybe", message);
}

const TOO_LONG = /too long|context (length|window)|maximum context|exceeds? the (limit|maximum)|too many tokens/i;

function retryAfter(headers: Record<string, string>): number | undefined {
  const value = Object.entries(headers).find(([name]) => name.toLowerCase() === "retry-after")?.[1];
  const seconds = Number(value);
  return value !== undefined && Number.isFinite(seconds) && seconds >= 0 ? Math.ceil(seconds * 1_000) : undefined;
}
