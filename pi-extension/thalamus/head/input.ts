// A message the person types into Pi passes the session's `pre_user` hooks before Pi
// builds and stores it: Pi awaits its `input` handlers ahead of both, so Pi's own
// journal holds the result and the hooks run once.
//
// Only input that didn't come from an extension counts (`interactive`, or `rpc` from a
// client driving Pi). Input from an extension (`source: "extension"`) is skipped: the
// runner's own deliveries reach Pi that way and passed the hooks when the runner wrote
// them, and another extension's message isn't something the person typed.
//
// A failure leaves the message as typed, except a hook planned `refuse`, which refuses
// it: Pi then drops the message, and the person sees why.

import type { ExtensionAPI } from "../host.ts";
import type { PreUserAnswer } from "../wire.ts";
import type { HeadSession } from "./bootstrap.ts";

// How long a typed message may wait for its hooks before it goes on as typed. The
// module lets one hook take up to 5 s (its per-hook cap) and bounds the whole exchange
// by the deadline it is given, which may be 10 s at most: this gives it all of that, so a
// hook still within its cap is never cut off. A module test keeps it above the per-hook
// cap with room for the module's own work.
export const PRE_USER_DEADLINE_MS = 10_000;

export function registerPreUser(pi: ExtensionAPI, { session, onError = () => {} }: {
  session: (id: string | undefined) => Pick<HeadSession, "connection"> | undefined;
  onError?: (error: unknown) => void;
}) {
  pi.on("input", async (event, ctx) => {
    if (event?.source === "extension" || typeof event?.text !== "string") return undefined;
    const attached = session(ctx?.sessionManager?.getSessionId?.());
    if (!attached) return undefined;
    let reply: PreUserAnswer;
    try {
      reply = await attached.connection.preUser(
        { blocks: [event.text], deadline_ms: PRE_USER_DEADLINE_MS },
        PRE_USER_DEADLINE_MS + 1_000,
      );
    } catch (error) {
      onError(error);
      return undefined;
    }
    if (reply?.refused === "pre_user_unavailable") {
      ctx?.ui?.notify?.("Thalamus refused this message (pre_user_unavailable); it was not sent.", "error");
      return { action: "handled" as const };
    }
    const blocks = reply?.blocks;
    if (!Array.isArray(blocks) || blocks.length !== 1 || typeof blocks[0] !== "string") return undefined;
    if (blocks[0] === event.text) return undefined;
    // Images the person attached are kept: a transform without `images` leaves them.
    return { action: "transform" as const, text: blocks[0] };
  });
}
