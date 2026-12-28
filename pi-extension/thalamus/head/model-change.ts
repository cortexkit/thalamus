// A turn that takes another model between two of its requests (the module's
// `runner::model_change`).
//
// The module sets the session's model over Pi's RPC, and Pi reads it as each model step
// starts. The answer to a step says what the module makes of the model of the request:
// - `model_trial`: the request is the first one of a newly picked model. When the provider
//   refuses it before any answer, the module can take the turn back to the model that it had.
// - `superseded`: the pick was taken back after Pi had read the model. The request isn't
//   sent: the auth plugin gets no account for it.
// In both cases Pi has the right model again, and its own retry of a failed step sends the
// request anew.
import type { ExtensionAPI, ExtensionContext } from "@earendil-works/pi-coding-agent";
import type { HeadConnection } from "./connect.ts";
import { reportsTaken, type RoutingRefusal } from "./routing.ts";

export type RequestModel = { provider: string; model: string; level?: string };

// Pi retries a failed step by its error's text alone; "503 service unavailable" is one of
// those that it retries.
const SEND_AGAIN = "503 service unavailable for this model: the turn goes on with the model that it has now";
const FAILED_MS = 5_000;
// Pi stores and shows an error in full; the module needs its status and code.
const ERROR_CHARS = 4_000;

export type ModelChanges = ReturnType<typeof registerModelChanges>;

// Registered ahead of every other hook of a model step: they ask `requestModel` for the
// step's model.
export function registerModelChanges(pi: ExtensionAPI, { connection }: {
  connection: (session: string | undefined) => HeadConnection | undefined;
}) {
  // By session: the model of the step under way.
  const models = new Map<string, { selected: RequestModel; model: NonNullable<ExtensionContext["model"]> }>();
  const trials = new Set<string>();
  const superseded = new Set<string>();
  // Runs whose first step has the model that Pi read before the run's start.
  const starting = new Set<string>();
  const idOf = (ctx: ExtensionContext | undefined) => ctx?.sessionManager?.getSessionId?.();
  function read(id: string, ctx: ExtensionContext) {
    const model = ctx.model;
    if (!model) return void models.delete(id);
    const level: unknown = pi.getThinkingLevel?.();
    models.set(id, { model, selected: { provider: model.provider, model: model.id, ...(typeof level === "string" ? { level } : {}) } });
  }
  // Pi announces a run and each later step right after it read the model for it, with
  // nothing in between that lets a command in.
  pi.on("agent_start", (_event, ctx) => {
    const id = idOf(ctx);
    if (!id) return;
    read(id, ctx);
    starting.add(id);
  });
  pi.on("turn_start", (_event, ctx) => {
    const id = idOf(ctx);
    if (!id) return;
    trials.delete(id);
    superseded.delete(id);
    if (!starting.delete(id)) read(id, ctx);
  });
  // The last guard: a plugin that sends a request without asking for an account.
  pi.on("before_provider_request", (_event, ctx) => {
    if (superseded.has(idOf(ctx) ?? "")) ctx.abort();
    return undefined;
  });
  pi.on("message_end", async (event, ctx) => {
    const message = event?.message;
    const id = idOf(ctx);
    if (!id || message?.role !== "assistant") return undefined;
    const trial = trials.delete(id);
    const stale = superseded.delete(id);
    if (message.stopReason !== "error") return undefined;
    const again = { message: { ...message, errorMessage: SEND_AGAIN } };
    if (stale) return again;
    // Words of an answer mean that the provider took the request.
    if (!trial || message.content.length > 0) return undefined;
    // The plugin's report of the failure goes first: it ends what the request holds.
    await reportsTaken(id);
    try {
      const answer = await connection(id)?.stepFailed?.({ error: (message.errorMessage ?? "").slice(0, ERROR_CHARS) }, FAILED_MS);
      return answer?.retry === true ? again : undefined;
    } catch {
      return undefined;
    }
  });
  pi.on("session_shutdown", (_event, ctx) => {
    const id = idOf(ctx);
    if (!id) return;
    models.delete(id);
    starting.delete(id);
    trials.delete(id);
    superseded.delete(id);
  });
  return {
    // The model of the step under way. Between steps the session can already have another.
    requestModel: (id: string | undefined) => (id ? models.get(id)?.model : undefined),
    selected: (id: string) => models.get(id)?.selected,
    // What a step's answer says of its request. Answers whether the request isn't to be sent.
    answered(id: string, answer: { model_trial?: unknown; superseded?: unknown } | undefined): boolean {
      if (answer?.model_trial === true) trials.add(id);
      if (answer?.superseded !== true) return false;
      superseded.add(id);
      return true;
    },
    // The refusal that the auth plugin gets instead of an account for a superseded request.
    refusal: (id: string): RoutingRefusal | undefined => superseded.has(id)
      ? { refused: { code: "account_selection_refused", routing_code: "model_superseded" } } : undefined,
  };
}
