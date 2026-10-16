import { randomUUID } from "node:crypto";

export const MAX_BYTES = 1024 * 1024;
export function uiError(code, message, extra = {}) {
  return Object.assign(new Error(message), { source: "relay", code, retryable: false, ...extra });
}
export const sameTarget = (a, b) => a?.session === b?.session && a?.scope_epoch === b?.scope_epoch &&
  a?.project_generation === b?.project_generation && a?.lineage_generation === b?.lineage_generation;
export function validTarget(target) {
  return typeof target?.session === "string" && target.session.length > 0 &&
    [target.scope_epoch, target.project_generation, target.lineage_generation].every((n) => Number.isSafeInteger(n) && n > 0);
}
export async function boundedJSON(response) {
  let size = 0;
  const parts = [];
  for await (const part of response.body) {
    size += part.length;
    if (size > MAX_BYTES) throw uiError("malformed_reply", "UI response exceeds 1 MiB");
    parts.push(part);
  }
  try { return JSON.parse(Buffer.concat(parts).toString("utf8")); }
  catch { throw uiError("malformed_reply", "Invalid UI JSON"); }
}

export function moduleUiTransport(settings, { fetchImpl = fetch, now = Date.now } = {}) {
  function headers(session) {
    return { Authorization: `Bearer ${settings.token}`, "X-Thalamus-Session": session };
  }
  async function json(path, session, body, budget = 5000) {
    const encoded = body === undefined ? undefined : JSON.stringify(body);
    if (encoded && Buffer.byteLength(encoded) > MAX_BYTES) throw uiError("invalid_arguments", "UI request exceeds 1 MiB");
    try {
      const response = await fetchImpl(`${settings.origin}/bridge/v2/ui/${path}`, {
        method: encoded ? "POST" : "GET", redirect: "error", signal: AbortSignal.timeout(budget),
        headers: { ...headers(session), ...(encoded ? { "Content-Type": "application/json" } : {}) }, body: encoded,
      });
      const value = await boundedJSON(response);
      if (value?.error && ["module", "relay"].includes(value.error.source)) throw Object.assign(new Error(value.error.message), value.error);
      if (!response.ok) throw uiError("provider_unavailable", `UI endpoint refused (${response.status})`);
      return value;
    } catch (error) {
      if (error?.source) throw error;
      throw uiError(encoded ? "outcome_unknown" : "provider_unavailable", "UI transport unavailable", { retryable: true });
    }
  }
  return {
    async binding(session) {
      const binding = await json("binding", session);
      if (binding?.harness !== "opencode" || !validTarget(binding.target) || binding.target.session !== session ||
          typeof binding.project_root !== "string" || !binding.project_root.startsWith("/")) {
        throw uiError("malformed_reply", "Invalid admitted UI binding");
      }
      return binding;
    },
    async request(binding, operation, params = {}, commandId = null) {
      const request = { schema_version: "1", request_id: randomUUID(), command_id: commandId,
        target: binding.target, deadline_ms: now() + 5000, operation, params };
      const reply = await json("request", binding.target.session, {
        harness: binding.harness, project_root: binding.project_root, request,
      });
      if (reply?.schema_version !== "1" || reply.request_id !== request.request_id || reply.command_id !== commandId) {
        throw uiError("correlation_mismatch", "UI response correlation mismatch");
      }
      if (!reply.response || typeof reply.response.kind !== "string") throw uiError("malformed_reply", "Missing typed UI response");
      return reply.response;
    },
    async ack(session, ack) {
      const reply = await json("ack", session, ack, 2000);
      if (reply.acknowledged !== ack.event_id) throw uiError("correlation_mismatch", "UI acknowledgement mismatch");
    },
    async *events(session, after, signal) {
      const setup = new AbortController();
      const timer = setTimeout(() => setup.abort(), 2000);
      let response;
      try {
        response = await fetchImpl(`${settings.origin}/bridge/v2/ui/events`, {
          redirect: "error", headers: { ...headers(session), "X-UI-After-Sequence": String(after) },
          signal: AbortSignal.any([signal, setup.signal]),
        });
      } finally { clearTimeout(timer); }
      if (!response.ok || !response.headers.get("content-type")?.startsWith("application/x-ndjson")) {
        await response.body?.cancel();
        throw uiError("provider_unavailable", "UI stream refused");
      }
      yield* readLines(response.body, signal);
    },
  };
}

export async function* readLines(body, signal) {
  const reader = body.getReader();
  let buffered = Buffer.alloc(0);
  try {
    for (;;) {
      let timer;
      const abort = () => reader.cancel().catch(() => {});
      signal?.addEventListener("abort", abort, { once: true });
      let result;
      try {
        result = await Promise.race([reader.read(), new Promise((_, reject) => {
          timer = setTimeout(() => { abort(); reject(uiError("provider_unavailable", "UI stream stale")); }, 45000);
          timer.unref?.();
        })]);
      } finally {
        clearTimeout(timer);
        signal?.removeEventListener("abort", abort);
      }
      if (signal?.aborted) return;
      if (result.done) {
        if (buffered.length) throw uiError("malformed_reply", "Unterminated UI event line");
        return;
      }
      buffered = Buffer.concat([buffered, Buffer.from(result.value)]);
      let newline;
      while ((newline = buffered.indexOf(10)) >= 0) {
        if (newline + 1 > MAX_BYTES) throw uiError("malformed_reply", "UI event exceeds 1 MiB");
        let push;
        try { push = JSON.parse(buffered.subarray(0, newline).toString("utf8")); }
        catch { throw uiError("malformed_reply", "Invalid UI event JSON"); }
        buffered = buffered.subarray(newline + 1);
        yield push;
      }
      if (buffered.length >= MAX_BYTES) throw uiError("malformed_reply", "UI event exceeds 1 MiB");
    }
  } finally { await reader.cancel().catch(() => {}); reader.releaseLock(); }
}
