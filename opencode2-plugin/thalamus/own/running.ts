// One call of a CortexKit tool in a person's own app, from the app's request to its end, with
// the permission questions in between. opencode2-plugin/thalamus/own and
// pi-extension/thalamus/own hold the same copy of this file, because each app loads its
// plugin's folder as it is.
import { neverSent } from "./wire.ts";
import type { OwnAnswer, OwnCall, OwnQuestion, OwnRoutes, OwnToolReply, ReadRules } from "./wire.ts";

// One request's wait. The module answers each one within its own slice (under a minute),
// `pending` while the call still runs, so no request outlives the app's own limits.
const REQUEST_MS = 120_000;
// How long a cancel may take, which nobody waits for.
const CANCEL_MS = 10_000;
// How long a call goes on asking while the module is away. An update restarts it, and the
// call's key lets it find the running call again. A call that never left ends sooner, but
// not before a restart is over (about 15 seconds): the app's own tools would take the place of
// CortexKit's in the next request, and the model would believe that CortexKit's are gone.
const OUTAGE_MS = 60_000;
const NOT_RUNNING_MS = 20_000;
const PAUSE_MS = 250;
// How long to wait before a call that met a restart is sent again. A module that is about to
// stop answers at once, so there is no hurry.
const RESTART_PAUSE_MS = 1_000;

// The app's answer to a question and, when it is a no, the error the app gave with it. The
// app may end the model's step on that error, so the tool has to end with the very same.
export type Answered = { readonly answer: Omit<OwnAnswer, "question">; readonly error?: unknown };

export type Running = {
  call: OwnCall;
  key: { session_id: string; call_id: string; call_key: string };
  tool: string;
  args: unknown;
  // What OpenCode's rules say about reading files, for a tool that looks through many.
  reading?: ReadRules;
  // How long the call may take, without the time a person takes to decide.
  limitMs: number;
  signal: AbortSignal | undefined;
  ask: (question: OwnQuestion) => Promise<Answered>;
  // Takes this one question off the app's screen, because the call no longer waits for it. The
  // call's next question can be there before that is done.
  withdraw: (question: string) => void;
  now: () => number;
  onError: (error: unknown) => void;
};

// The settled call's last reply, or why there is none: `away` when the call never left, so
// nothing was done, and `unknown` when it may have run. `refused` is the app's no.
export type Ended = { readonly reply: OwnToolReply | "away" | "unknown"; readonly refused?: { readonly error: unknown } };

export const STOPPED = "cancelled";
const stoppedError = () => Object.assign(new Error(STOPPED), { code: STOPPED });

// Runs the call to its end. It throws `STOPPED` when the person stops it.
//
// A restart can cut a call off. One without effects then runs once more, with all of its time,
// so that the model gets its answer and not the riddle whether anything happened. The module
// says whether it had none, because this app's own list of tools can be older than the tool that
// ran. A call that came while the module was stopping surely didn't run, so it's sent again
// whatever its tool does, until the restart is over. A call that asked the person something
// isn't: the person would be asked the same again.
export async function runCall(running: Running): Promise<Ended> {
  let asked = false;
  const ask: Running["ask"] = (question) => { asked = true; return running.ask(question); };
  let repeats = true;
  let since: number | undefined;
  let key = running.key;
  for (let again = 1; ; again += 1) {
    const ended = await runOnce({ ...running, key, ask });
    if (asked) return ended;
    if (metRestart(ended.reply)) {
      since ??= running.now();
      if (running.now() - since >= OUTAGE_MS) return ended;
      await new Promise((resolve) => setTimeout(resolve, RESTART_PAUSE_MS));
    } else if (repeats && harmless(ended.reply) && cutOff(ended.reply)) repeats = false;
    else return ended;
    key = { ...running.key, call_key: `${running.key.call_key}/again${again === 1 ? "" : again}` };
  }
}

// Whether the call came too late for a module that was stopping, which didn't send it on.
const metRestart = (reply: Ended["reply"]) => {
  const { code, detail } = ((typeof reply === "object" && reply.result) || {}) as { code?: string; detail?: { reason?: unknown } | null };
  return code === "call_not_run" && detail?.reason === "restart";
};

// Whether the module says that the call it lost the answer of had no effects.
export const harmless = (reply: Ended["reply"]) => typeof reply === "object" && reply.pure === true;

// Whether the call lost its answer for another reason than that it took too long.
const cutOff = (reply: Ended["reply"]) => typeof reply === "object" && reply.result?.outcome === "outcome_unknown" && reply.result.code !== "deadline_exceeded";

// What the model hears of a call without effects whose answer is lost for good.
export const NOTHING_CHANGED = "This call ended without an answer. It changed nothing, so you can call it again.";

async function runOnce({ call, key, tool, args, limitMs, reading, signal, ask, withdraw, now, onError }: Running): Promise<Ended> {
  if (signal?.aborted) throw stoppedError();
  const stopped = new Promise<never>((_, reject) => signal?.addEventListener("abort", () => reject(stoppedError()), { once: true }));
  stopped.catch(() => {});

  // Whether the module may have the call. Until then it surely didn't run.
  let left = false;
  // Sends a request about this call, again while the module is away.
  async function send<Path extends "/own/tools/execute" | "/own/tools/wait">(path: Path, body: OwnRoutes[Path]["body"], ms = REQUEST_MS): Promise<OwnRoutes[Path]["answer"]> {
    let since: number | undefined;
    for (;;) {
      try {
        const reply = await call(path, body, ms);
        left = true;
        return reply;
      } catch (error) {
        left ||= !neverSent(error);
        since ??= now();
        if (signal?.aborted || now() - since >= (left ? OUTAGE_MS : NOT_RUNNING_MS)) throw error;
        await new Promise((resolve) => setTimeout(resolve, PAUSE_MS));
      }
    }
  }

  // The question that the app has from this call now, and its answer to come. The person's
  // time to decide isn't the tool's, so it's added to the call's limit.
  let until = now() + limitMs;
  let open: { id: string; since: number; answer: Promise<Answered> } | undefined;
  const close = () => {
    if (open !== undefined) until += now() - open.since;
    open = undefined;
  };
  const takeBack = () => {
    if (open === undefined) return;
    const { id } = open;
    close();
    withdraw(id);
  };
  const cancel = (reason?: "person_stopped") => {
    takeBack();
    void call("/own/tools/cancel", { ...key, ...(reason && { reason }) }, CANCEL_MS).catch(onError);
  };
  // Only a person stops a turn in their own app.
  const stop = () => cancel("person_stopped");
  signal?.addEventListener("abort", stop, { once: true });
  // The app's no counts only once the provider has heard it and ended the call on its side.
  let refused: { error: unknown } | undefined;
  let answered: string | undefined;
  try {
    let reply = await Promise.race([send("/own/tools/execute", { ...key, tool, args, ...(reading === undefined ? {} : { read_rules: reading }) }), stopped]);
    while (reply.pending === true) {
      const question = reply.question?.id === answered ? undefined : reply.question;
      if (question?.id !== open?.id) {
        takeBack();
        if (question !== undefined) open = { id: question.id, since: now(), answer: ask(question) };
      }
      // A call that its provider holds has no limit either.
      const rest = open !== undefined || reply.held === true ? Infinity : until - now();
      if (rest <= 0) {
        cancel();
        return { reply: "unknown" };
      }
      // Goes on asking the module while the person decides, to hear when the provider takes
      // the question back.
      // `knows` names the question the app already has, so that the module answers only when
      // something else happens and not once more with the same one.
      const next = send("/own/tools/wait", { ...key, ...(open === undefined ? {} : { knows: open.id }) }, Math.min(REQUEST_MS, rest));
      const answer = open && await Promise.race([open.answer, next.then(() => undefined), stopped]);
      if (answer === undefined) {
        reply = await Promise.race([next, stopped]);
        continue;
      }
      next.catch(() => {});
      answered = open!.id;
      close();
      if (answer.error !== undefined) refused = { error: answer.error };
      reply = await Promise.race([send("/own/tools/wait", { ...key, knows: answered, answer: { question: answered, ...answer.answer } }), stopped]);
    }
    // The provider can end a call under its open question.
    takeBack();
    return { reply, ...(refused === undefined ? {} : { refused }) };
  } catch (error) {
    if (signal?.aborted) throw error;
    // The module went away for too long.
    takeBack();
    onError(error);
    return { reply: left ? "unknown" : "away", ...(refused === undefined ? {} : { refused }) };
  } finally {
    signal?.removeEventListener("abort", stop);
  }
}
