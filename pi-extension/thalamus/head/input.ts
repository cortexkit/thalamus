// A message the person types into Pi passes the session's `pre_user` hooks before Pi
// builds and stores it: Pi awaits its `input` handlers ahead of both, so Pi's own
// journal holds the result and the hooks run once.
//
// Only input typed into Pi counts (`interactive`). Input over Pi's RPC (`rpc`) is the
// module's own deliveries, the only client of a head's RPC pipe, which passed the hooks
// when the runner wrote them; input from an extension (`extension`) isn't something the
// person typed either.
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
    if (event?.source !== "interactive" || typeof event?.text !== "string") return undefined;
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

// A send may be photos alone, with no words. Pi builds every prompt and steer as a text
// block followed by its images, so such a message would be stored, and sent to the model,
// with an empty text block nobody wrote. Pi awaits its `message_end` handlers before it
// stores a message and before the model request that carries it, so the empty block is
// dropped here and the journal holds the images alone. A text block Pi filled with its own
// note about a resized image stays: the model needs it to place what it sees, and the
// module's reads leave it out.
export function registerWordlessMedia(pi: ExtensionAPI, { session }: {
  session: (id: string | undefined) => unknown;
}) {
  pi.on("message_end", (event, ctx) => {
    const message = event?.message;
    if (message?.role !== "user" || !Array.isArray(message.content)) return undefined;
    if (!message.content.some((block) => block.type === "image")) return undefined;
    const content = message.content.filter((block) => block.type !== "text" || block.text !== "");
    if (content.length === message.content.length) return undefined;
    if (!session(ctx?.sessionManager?.getSessionId?.())) return undefined;
    return { message: { ...message, content } };
  });
}
