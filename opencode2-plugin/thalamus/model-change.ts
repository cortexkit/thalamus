// A turn that takes another model between two of its requests (the module's
// `runner::model_change`).
//
// The module switches the session's model, and OpenCode reads it before each request, its
// own retries included. The answer to a step says what the module makes of the model that
// the request names:
// - `model_trial`: the request is the first one of a newly picked model. When the provider
//   refuses it before any answer, the module can take the turn back to the model that it had.
// - `superseded`: the pick was taken back while OpenCode prepared the request. The request
//   isn't sent, and OpenCode prepares it again with the model that counts now.
import type { SessionRetry } from "@opencode/plugin/promise/session";
import type { ModuleCall, Surface } from "./wire.ts";

const MESSAGE = "This request was prepared for a model that is no longer chosen, so it wasn't sent.";
// A provider's refusal waits for this answer, and OpenCode's own rule decides without one.
const FAILED_MS = 5_000;

export type ModelChanges = ReturnType<typeof createModelChanges>;

export function createModelChanges(module: () => ModuleCall | undefined) {
  const trials = new Set<string>();
  const superseded = new Set<string>();
  const forget = (session: string) => {
    trials.delete(session);
    superseded.delete(session);
  };
  return {
    // Called as each request begins: what was said of the last one is over.
    forget,
    // What a step's answer says of its request. Answers whether the request isn't to be sent.
    answered(session: string, surface: Pick<Surface, "model_trial" | "superseded">): boolean {
      if (surface.model_trial === true) trials.add(session);
      if (surface.superseded !== true) return false;
      superseded.add(session);
      return true;
    },
    // Called as a request leaves.
    refuseSuperseded(session: string) {
      if (superseded.has(session)) throw new Error(MESSAGE);
    },
    // OpenCode asks this for each failed attempt. Answers whether to prepare the request
    // again at once, with the model that the session has now. OpenCode carries only an
    // error's text on to here, so `superseded` can't be told by the error alone.
    async again(event: Pick<SessionRetry, "sessionID" | "error">): Promise<boolean> {
      const session = event.sessionID;
      if (superseded.delete(session)) return true;
      if (!trials.has(session)) return false;
      const { type, message } = event.error;
      try {
        const answer = await module()?.("/oc2/step/failed", {
          session_id: session, error: { type, message: message.slice(0, 1_000) },
        }, FAILED_MS);
        if (answer?.retry !== true) return false;
        trials.delete(session);
        return true;
      } catch {
        return false;
      }
    },
  };
}
