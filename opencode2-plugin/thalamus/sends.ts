// What this plugin does to every model request as it leaves, on both transports: refuse it
// when the program's model list is no longer trusted, then set the chosen service tier.
import type {
  SessionHttpRequest, SessionRetry, SessionWebSocketHandshake, SessionWebSocketSend,
} from "@opencode/plugin/promise/session";
import { isTrustRefusal } from "./catalog-trust.ts";
import type { TrustCheck } from "./catalog-trust.ts";
import { reportsTaken } from "./routing.ts";
import { tierFrame, tierHandshake, tierHttp } from "./service-tier.ts";

export function createSends(untrusted: TrustCheck | undefined) {
  async function trusted() {
    const refusal = await untrusted?.();
    if (refusal) throw refusal;
  }
  return {
    // OpenCode runs this for every attempt, its own retries included.
    async http(event: SessionHttpRequest) {
      await trusted();
      await tierHttp(event);
    },
    async handshake(event: SessionWebSocketHandshake) {
      await trusted();
      tierHandshake(event);
    },
    // A frame on a reused socket has no handshake before it.
    async frame(event: SessionWebSocketSend) {
      await trusted();
      tierFrame(event);
    },
    // OpenCode runs this for each failed attempt, before it tells anybody of the failure.
    // Trust comes back only when Model Catalog publishes a verified list, which no retry's
    // wait is long enough for.
    async retry(event: SessionRetry) {
      await reportsTaken(event.sessionID);
      if (isTrustRefusal(event.error.message)) event.decision = { retry: false };
    },
  };
}
