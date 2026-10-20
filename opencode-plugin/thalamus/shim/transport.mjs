import { randomUUID } from "node:crypto";
import { failure, within } from "../transport.mjs";

export const SHIM_PROTOCOL_VERSION = 3;
// A view with tens of thousands of edits is several megabytes; the bridge's
// request cap does not bound what the module sends back.
export const MAX_REPLY_BYTES = 64 * 1024 * 1024;

export function shimEnvelope(sessionID) {
  return { protocol_version: SHIM_PROTOCOL_VERSION, request_id: randomUUID(), session_id: sessionID };
}

// One authenticated POST to a shim route. Resolves the parsed reply, or throws a
// failure coded `deadline`, `http_status`, `invalid_reply` or `unreachable`.
// `body` is the already-encoded request text; `request` supplies its request_id.
export async function shimExchange(settings, path, request, body, deadline, now = () => performance.now()) {
  const controller = new AbortController();
  const remaining = deadline - now();
  if (remaining <= 0) throw failure("deadline");
  const timer = setTimeout(() => controller.abort(), remaining);
  try {
    return await within((async () => {
      const response = await fetch(settings.origin + path, {
        method: "POST",
        redirect: "error",
        signal: controller.signal,
        // Bun, which runs OpenCode, ends any fetch after 300 s by default, but a model
        // step may hold longer (a compaction ride plus a ceiling wait of up to 300 s).
        // The step's own deadline above bounds it instead. Node ignores the member.
        timeout: false,
        headers: {
          Authorization: `Bearer ${settings.token}`,
          "Content-Type": "application/json",
          Accept: "application/json",
        },
        body,
      });
      if (response.status !== 200) {
        await response.body?.cancel();
        throw failure("http_status");
      }
      const reader = response.body?.getReader();
      if (!reader) throw failure("invalid_reply");
      const chunks = [];
      let size = 0;
      try {
        while (true) {
          const { done, value } = await reader.read();
          if (done) break;
          size += value.byteLength;
          if (size > MAX_REPLY_BYTES) throw failure("invalid_reply");
          chunks.push(value);
        }
      } finally {
        await reader.cancel();
      }
      let reply;
      try {
        reply = JSON.parse(Buffer.concat(chunks).toString("utf8"));
      } catch {
        throw failure("invalid_reply");
      }
      if (!reply || typeof reply !== "object" || reply.protocol_version !== SHIM_PROTOCOL_VERSION ||
          reply.request_id !== request.request_id) {
        throw failure("invalid_reply");
      }
      return reply;
    })(), deadline, now);
  } catch (error) {
    if (now() >= deadline || controller.signal.aborted) throw failure("deadline");
    throw failure(error?.code === "http_status" || error?.code === "invalid_reply" ? error.code : "unreachable");
  } finally {
    clearTimeout(timer);
    controller.abort();
  }
}
