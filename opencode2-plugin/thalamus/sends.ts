// What this plugin does to every model request as it leaves, on both transports: refuse it
// when the program's model list is no longer trusted or the model isn't the chosen one any
// more, then set the chosen service tier.
import type {
  SessionHttpRequest, SessionRetry, SessionWebSocketHandshake, SessionWebSocketSend,
} from "@opencode/plugin/promise/session";
import { isTrustRefusal } from "./catalog-trust.ts";
import type { TrustCheck } from "./catalog-trust.ts";
import type { ModelChanges } from "./model-change.ts";
import { reportsTaken } from "./routing.ts";
import { tierFrame, tierHandshake, tierHttp } from "./service-tier.ts";

export function createSends(untrusted: TrustCheck | undefined, changes?: ModelChanges) {
  async function allowed(session: string) {
    const refusal = await untrusted?.();
    if (refusal) throw refusal;
    changes?.refuseSuperseded(session);
  }
  return {
    // OpenCode runs this for every attempt, its own retries included.
    async http(event: SessionHttpRequest) {
      await allowed(event.sessionID);
      await tierHttp(event);
    },
    async handshake(event: SessionWebSocketHandshake) {
      await allowed(event.sessionID);
      tierHandshake(event);
    },
    // A frame on a reused socket has no handshake before it.
    async frame(event: SessionWebSocketSend) {
      await allowed(event.sessionID);
      tierFrame(event);
    },
    // OpenCode runs this for each failed attempt, before it tells anybody of the failure.
    // Trust comes back only when Model Catalog publishes a verified list, which no retry's
    // wait is long enough for.
    async retry(event: SessionRetry) {
      await reportsTaken(event.sessionID);
      if (isTrustRefusal(event.error.message)) event.decision = { retry: false };
      else if (await changes?.again(event)) event.decision = { retry: true, delay: 0 };
    },
  };
}
