// Magic Context's background work in a person's own app: a summary, or tidying up memories.
// It is a question to a model, or a short conversation, on the sign-in that the app uses
// itself. The module picks the model and sends the task; the app only asks. Nothing of it
// becomes one of the person's chats. opencode2-plugin/thalamus/own and
// pi-extension/thalamus/own hold the same copy of this file, because each app loads its
// plugin's folder as it is.
import type { AppModel, SignIn } from "./models.ts";

export type TaskEntry = Pick<AppModel, "provider" | "model"> & {
  effort?: string;
  // The sign-in that the module chose this model with, as own/models.ts names it.
  sign_in: Pick<SignIn, "names" | "name">;
};
export type Said = { role: "user" | "assistant"; text: string };
export type Question = {
  // The module asks again with the same id when its route broke, and then gets the answer of
  // the first request instead of paying for a second one.
  task_id: string;
  // The rounds of one conversation share it, so that a provider reads the long part from its
  // cache the second time.
  conversation: string;
  // The chat that the task belongs to, if it belongs to one.
  chat?: string;
  entry: TaskEntry;
  system: string;
  messages: Said[];
  max_output_tokens: number;
  // How long the task may take.
  ms: number;
  only_result?: false;
};
// After reconnecting, the harness module can look up the answer without the question text.
export type Task = Question | { task_id: string; conversation: string; only_result: true };

export type Usage = { input: number; output: number; cache_read: number; cache_write: number };
export type TaskFailure =
  // The app no longer has this model, or uses another sign-in for it. The module chooses anew.
  | "model_unavailable_now"
  // The person has to sign in again.
  | "sign_in"
  // The plan or the key has no room now.
  | "limit"
  | "too_long"
  | "content_refused"
  // The provider doesn't take the request for another reason.
  | "refused"
  | "offline"
  | "overloaded"
  | "timed_out"
  // The module took the task back, or the app closes.
  | "ended"
  | "interrupted"
  | "failed";
// `started` is "no" only when no model can have worked on the task: it costs nothing then to
// send it again.
export type TaskResult =
  | { state: "done"; text: string; cut: boolean; usage: Usage }
  | { state: "failed"; started: "no" | "maybe"; code: TaskFailure; message: string; retry_after_ms?: number };

// How the app asks a model. `ask` answers failures and doesn't throw. `end` clears up after a
// conversation. Either can take as long as the app does, also after `signal` was aborted.
export type Asking = {
  ask(task: Question, signal: AbortSignal): Promise<TaskResult>;
  end(conversation: string): Promise<void>;
};

// How long an answer waits for a module that is away, for example during an update.
const KEPT_MS = 30 * 60_000;
// How long a stopped request may still say whether a model had it, and how long clearing up may
// hold up an app that closes.
const STOPPING_MS = 1_000;
const MESSAGE_CHARS = 500;

export const failed = (code: TaskFailure, started: "no" | "maybe", error?: unknown, retry_after_ms?: number): TaskResult => {
  const said = (error as { message?: unknown } | null | undefined)?.message;
  const message = (typeof said === "string" && said !== "" ? said : typeof error === "string" ? error : code).slice(0, MESSAGE_CHARS);
  return { state: "failed", started, code, message, ...(retry_after_ms === undefined ? {} : { retry_after_ms }) };
};

// `work`, or `otherwise` when `work` takes longer than `ms`.
async function within<T>(work: Promise<T>, ms: number, otherwise: T): Promise<T> {
  let timer: ReturnType<typeof setTimeout> | undefined;
  try {
    return await Promise.race([work, new Promise<T>((resolve) => { timer = setTimeout(resolve, ms, otherwise); })]);
  } finally {
    clearTimeout(timer);
  }
}

export function createTasks(asking: Asking, { onError = () => {} }: { onError?: (error: unknown) => void } = {}) {
  type Held = { conversation: string; result: Promise<TaskResult>; stop: AbortController; over?: ReturnType<typeof setTimeout> };
  const tasks = new Map<string, Held>();

  const forget = (id: string, held: Held) => {
    clearTimeout(held.over);
    if (tasks.get(id) === held) tasks.delete(id);
  };

  return {
    // Answers the task's result. The request that asks for it can end earlier than the task:
    // only `end` takes a task back.
    run(task: Task): Promise<TaskResult> {
      const { task_id: id } = task;
      const known = tasks.get(id);
      if (known !== undefined && known.conversation === task.conversation) return known.result;
      if (known !== undefined || task.only_result) {
        return Promise.resolve(failed("interrupted", "maybe", "The app no longer has the task result."));
      }
      const stop = new AbortController();
      let late = false;
      const timer = setTimeout(() => { late = true; stop.abort(); }, task.ms);
      const asked = asking.ask(task, stop.signal)
        .catch((error) => { onError(error); return failed("failed", "maybe", error); });
      // The app may never answer a request that was stopped.
      const stopped = new Promise<TaskResult>((resolve) => stop.signal.addEventListener("abort", () => {
        void within(asked, STOPPING_MS, failed("failed", "maybe")).then(resolve);
      }, { once: true }));
      const result = Promise.race([asked, stopped])
        .then((given) => {
          if (!stop.signal.aborted || given.state === "done") return given;
          // What the app says about a request that was stopped is only that it was stopped.
          return failed(late ? "timed_out" : "ended", given.started, late ? "The model took too long." : "The task was taken back.");
        });
      const held: Held = { conversation: task.conversation, result, stop };
      tasks.set(id, held);
      void result.then(() => {
        clearTimeout(timer);
        held.over = setTimeout(() => forget(id, held), KEPT_MS);
        held.over.unref?.();
      });
      return result;
    },
    async end(conversation: string): Promise<void> {
      const over = [...tasks].filter(([, held]) => held.conversation === conversation);
      for (const [, { stop }] of over) stop.abort();
      await Promise.all(over.map(([, { result }]) => result));
      for (const [id, held] of over) forget(id, held);
      await within(asking.end(conversation).catch(onError), STOPPING_MS, undefined);
    },
    async stop(): Promise<void> {
      await Promise.all([...new Set([...tasks.values()].map(({ conversation }) => conversation))].map((conversation) => this.end(conversation)));
    },
  };
}

export type Tasks = ReturnType<typeof createTasks>;
