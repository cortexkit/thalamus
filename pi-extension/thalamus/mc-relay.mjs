import { randomUUID } from "node:crypto";

const MAX_BYTES = 4 * 1024 * 1024 - 32;
const CODES = new Set(["relay_unavailable", "session_scope_missing", "deadline", "aborted"]);
const refusal = (code) => ({ source: "relay", code });

// Magic Context supplies absolute Unix-ms deadlines and already encoded frame bytes.
// Its adapter owns durable history and requesting/assembling multi-frame replies.
export function bridgeTransport(settings, binding) {
  if (!settings) throw refusal("relay_unavailable");
  const headers = {
    Authorization: `Bearer ${settings.token}`,
    "Content-Type": "application/octet-stream",
    "x-thalamus-session": binding.session,
    "x-thalamus-project-root": binding.project_root,
  };
  return {
    async request(_method, body, { deadlineMs, signal } = {}) {
      if (!Number.isSafeInteger(deadlineMs) || !(body instanceof Uint8Array) || body.byteLength > MAX_BYTES) {
        throw refusal("relay_unavailable");
      }
      const id = randomUUID();
      const controller = new AbortController();
      let timer;
      let settled = false;
      let cancelSent = false;
      const cancel = () => {
        if (cancelSent) return;
        cancelSent = true;
        // Use an independent signal: the cancelled request's signal cannot carry its cancel.
        void fetch(settings.origin + "/bridge/v2/mc/cancel", {
          method: "POST", redirect: "error", signal: AbortSignal.timeout(1_000),
          headers: { ...headers, "x-thalamus-request-id": id },
        }).then((reply) => reply.body?.cancel()).catch(() => {});
      };
      let onAbort;
      const interrupted = new Promise((_, reject) => {
        onAbort = () => {
          if (settled) return;
          cancel();
          controller.abort();
          reject(refusal("aborted"));
        };
        signal?.addEventListener("abort", onAbort, { once: true });
        timer = setTimeout(() => {
          cancel();
          controller.abort();
          reject(refusal("deadline"));
        }, Math.max(0, deadlineMs - Date.now()));
      });
      try {
        if (signal?.aborted) {
          onAbort();
          return await interrupted;
        }
        if (Date.now() >= deadlineMs) throw refusal("deadline");
        return await Promise.race([interrupted, (async () => {
          const reply = await fetch(settings.origin + "/bridge/v2/mc/request", {
            method: "POST", redirect: "error", signal: controller.signal,
            headers: { ...headers, "x-thalamus-request-id": id, "x-thalamus-deadline-ms": String(deadlineMs) },
            body,
          });
          if (reply.status !== 200) {
            await reply.body?.cancel();
            throw refusal("relay_unavailable");
          }
          const chunks = [];
          let size = 0;
          const reader = reply.body?.getReader();
          if (!reader) throw refusal("relay_unavailable");
          try {
            while (true) {
              const { value, done } = await reader.read();
              if (done) break;
              size += value.byteLength;
              if (size > MAX_BYTES) throw refusal("relay_unavailable");
              chunks.push(value);
            }
          } finally {
            await reader.cancel();
          }
          if (signal?.aborted) throw refusal("aborted");
          if (Date.now() >= deadlineMs) throw refusal("deadline");
          const bytes = Buffer.concat(chunks);
          const type = reply.headers.get("content-type")?.split(";")[0];
          if (type === "application/json") {
            const error = JSON.parse(bytes.toString("utf8"));
            if (error?.source !== "relay" || !CODES.has(error.code)) throw refusal("relay_unavailable");
            throw refusal(error.code);
          }
          const source = reply.headers.get("x-thalamus-mc-source");
          if (type !== "application/octet-stream" || !["answer", "module"].includes(source)) throw refusal("relay_unavailable");
          if (source === "module") {
            // Module-source Error frames reject with code/message, as on MC's native client.
            const error = JSON.parse(bytes.toString("utf8"));
            if (typeof error?.code !== "string" || (error.message !== undefined && typeof error.message !== "string")) throw refusal("relay_unavailable");
            throw { ...error, source: "module" };
          }
          return bytes;
        })()]);
      } catch (error) {
        if (signal?.aborted) throw refusal("aborted");
        if (Date.now() >= deadlineMs) throw refusal("deadline");
        if (error?.source === "module" || (error?.source === "relay" && CODES.has(error.code))) throw error;
        throw refusal("relay_unavailable");
      } finally {
        settled = true;
        clearTimeout(timer);
        signal?.removeEventListener("abort", onAbort);
        controller.abort();
      }
    },
  };
}
